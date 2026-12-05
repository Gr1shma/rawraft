use std::collections::BTreeSet;

use crate::{
    Command, Config, ConfigError, Entry, Envelope, HardState, Index, Message, NodeId,
    PersistentState, Role, Term, VolatileState,
    message::{AppendEntriesArgs, AppendEntriesResults, RequestVoteArgs, RequestVoteResults},
    ready::Ready,
};

#[derive(Debug)]
pub struct Raft {
    config: Config,
    persistent: PersistentState,
    volatile: VolatileState,
    last_saved: HardState,
    rng: u64,
    election_timeout: u64,
    tick_elapsed: u64,
    outbox: Vec<Envelope>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NotLeader {
    pub leader_id: Option<NodeId>,
}

impl Raft {
    pub fn new(config: Config) -> Result<Self, ConfigError> {
        config.validate()?;
        let seed = config.seed;
        let mut raft = Raft {
            config,
            persistent: PersistentState::default(),
            volatile: VolatileState::default(),
            last_saved: HardState::default(),
            rng: seed,
            election_timeout: 0,
            tick_elapsed: 0,
            outbox: Vec::new(),
        };
        raft.election_timeout = raft.random_election_timeout();
        Ok(raft)
    }

    pub fn id(&self) -> NodeId {
        self.config.id
    }

    pub fn role(&self) -> &Role {
        &self.volatile.role
    }

    pub fn current_term(&self) -> Term {
        self.persistent.hard_state.current_term
    }

    pub fn leader_id(&self) -> Option<NodeId> {
        self.volatile.leader_id
    }

    fn next_u64(&mut self) -> u64 {
        self.rng = self.rng.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.rng;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn random_election_timeout(&mut self) -> u64 {
        let min = self.config.min_election_tick;
        let max = self.config.max_election_tick;
        let width = max - min + 1;
        min + self.next_u64() % width
    }

    pub fn tick(&mut self) {
        self.tick_elapsed += 1;
        match self.volatile.role {
            Role::Leader { .. } => {
                if self.tick_elapsed >= self.config.heartbeat_tick {
                    self.tick_elapsed = 0;
                    self.broadcast_heartbeat();
                }
            }
            Role::Follower | Role::Candidate { .. } => {
                if self.tick_elapsed >= self.election_timeout {
                    self.start_election();
                }
            }
        }
    }

    fn broadcast_heartbeat(&mut self) {
        if !matches!(self.volatile.role, Role::Leader { .. }) {
            return;
        }
        for peer in self.config.peers.clone() {
            self.send_append_entries(peer);
        }
    }

    fn send_append_entries(&mut self, peer: NodeId) {
        let Role::Leader { next_index, .. } = &self.volatile.role else {
            return;
        };
        let Some(&next) = next_index.get(&peer) else {
            return;
        };

        let prev_log_index = Index(next.0.saturating_sub(1));
        let prev_log_term = self
            .persistent
            .log
            .term_at(prev_log_index)
            .expect("next_index is at most last_log_index + 1");

        let entries = self.persistent.log.entries_from(next).to_vec();

        self.outbox.push(Envelope {
            from: self.config.id,
            to: peer,
            message: Message::AppendEntries(AppendEntriesArgs {
                term: self.persistent.hard_state.current_term,
                leader_id: self.config.id,
                prev_log_index,
                prev_log_term,
                entries,
                leader_commit: self.volatile.commit_index,
            }),
        });
    }

    fn start_election(&mut self) {
        self.persistent.hard_state.current_term = self.persistent.hard_state.current_term.next();
        self.persistent.hard_state.voted_for = Some(self.config.id);
        self.volatile.role = Role::Candidate {
            votes_received: BTreeSet::from([self.config.id]),
        };
        self.volatile.leader_id = None;
        self.tick_elapsed = 0;
        self.election_timeout = self.random_election_timeout();

        let args = RequestVoteArgs {
            term: self.persistent.hard_state.current_term,
            candidate_id: self.config.id,
            last_log_index: self.persistent.log.last_log_index(),
            last_log_term: self.persistent.log.last_log_term(),
        };

        for &peer in &self.config.peers {
            self.outbox.push(Envelope {
                from: self.config.id,
                to: peer,
                message: Message::RequestVote(args.clone()),
            });
        }
        if 1 >= self.majority() {
            self.become_leader();
        }
    }

    fn majority(&self) -> usize {
        let cluster_size = self.config.peers.len() + 1;
        cluster_size / 2 + 1
    }

    fn become_leader(&mut self) {
        let next = self.persistent.log.last_log_index().next();
        let next_index = self.config.peers.iter().map(|&p| (p, next)).collect();
        let match_index = self.config.peers.iter().map(|&p| (p, Index(0))).collect();
        self.volatile.role = Role::Leader {
            next_index,
            match_index,
        };
        self.persistent.log.append(Entry {
            term: self.current_term(),
            command: Command::Noop,
        });
        self.advance_commit_index();
        self.volatile.leader_id = Some(self.config.id);
        self.tick_elapsed = 0;
        self.broadcast_heartbeat();
    }

    pub fn step(&mut self, from: NodeId, message: Message) {
        if message.term() > self.persistent.hard_state.current_term {
            self.become_follower(message.term());
        }

        match message {
            Message::RequestVote(args) => self.handle_request_vote(from, args),
            Message::RequestVoteResults(results) => self.handle_vote_results(from, results),
            Message::AppendEntries(args) => self.handle_append_entries(from, args),
            Message::AppendEntriesResults(results) => self.handle_append_results(from, results),
        }
    }

    pub fn ready(&mut self) -> Ready {
        let hard_state = (self.persistent.hard_state != self.last_saved)
            .then(|| self.persistent.hard_state.clone());

        let log = &self.persistent.log;
        let entries_from = log.unstable_from();
        let entries = log.entries_from(entries_from).to_vec();

        let to_apply = self
            .volatile
            .commit_index
            .0
            .saturating_sub(self.volatile.last_applied.0) as usize;
        let committed_entries = log
            .entries_from(self.volatile.last_applied.next())
            .iter()
            .take(to_apply)
            .cloned()
            .collect();

        Ready {
            hard_state,
            entries_from,
            entries,
            messages: std::mem::take(&mut self.outbox),
            committed_entries,
        }
    }

    pub fn advance(&mut self, rd: &Ready) {
        if let Some(hs) = &rd.hard_state {
            self.last_saved = hs.clone();
        }
        if !rd.entries.is_empty() {
            debug_assert_eq!(rd.entries_from, self.persistent.log.unstable_from());
            let saved_to = Index(rd.entries_from.0 + rd.entries.len() as u64 - 1);
            self.persistent.log.mark_stable(saved_to);
        }
        let applied = self.volatile.last_applied.0 + rd.committed_entries.len() as u64;
        self.volatile.last_applied = Index(applied.min(self.volatile.commit_index.0));
    }

    fn become_follower(&mut self, term: Term) {
        if term > self.persistent.hard_state.current_term {
            self.persistent.hard_state.current_term = term;
            self.persistent.hard_state.voted_for = None;
        }
        if !matches!(self.volatile.role, Role::Follower) {
            self.tick_elapsed = 0;
            self.election_timeout = self.random_election_timeout();
        }
        self.volatile.role = Role::Follower;
        self.volatile.leader_id = None;
    }

    fn handle_request_vote(&mut self, from: NodeId, args: RequestVoteArgs) {
        if args.term < self.persistent.hard_state.current_term {
            self.reply_vote(from, false);
            return;
        }

        let can_vote = self.persistent.hard_state.voted_for.is_none()
            || self.persistent.hard_state.voted_for == Some(args.candidate_id);

        if can_vote && self.log_is_up_to_date(args.last_log_index, args.last_log_term) {
            self.persistent.hard_state.voted_for = Some(args.candidate_id);
            self.tick_elapsed = 0;
            self.reply_vote(from, true);
        } else {
            self.reply_vote(from, false);
        }
    }

    fn reply_vote(&mut self, to: NodeId, vote_granted: bool) {
        self.outbox.push(Envelope {
            from: self.config.id,
            to,
            message: Message::RequestVoteResults(RequestVoteResults {
                term: self.persistent.hard_state.current_term,
                vote_granted,
            }),
        });
    }

    fn log_is_up_to_date(&self, last_log_index: Index, last_log_term: Term) -> bool {
        let my_term = self.persistent.log.last_log_term();
        if last_log_term != my_term {
            return last_log_term > my_term;
        }
        last_log_index >= self.persistent.log.last_log_index()
    }

    fn handle_vote_results(&mut self, from: NodeId, results: RequestVoteResults) {
        if results.term != self.persistent.hard_state.current_term || !results.vote_granted {
            return;
        }
        let Role::Candidate { votes_received } = &mut self.volatile.role else {
            return;
        };
        votes_received.insert(from);
        let votes = votes_received.len();
        if votes >= self.majority() {
            self.become_leader();
        }
    }

    fn handle_append_entries(&mut self, from: NodeId, args: AppendEntriesArgs) {
        if args.term < self.persistent.hard_state.current_term {
            self.reply_append(from, false, Index(0));
            return;
        }
        debug_assert!(!matches!(self.volatile.role, Role::Leader { .. }));
        self.become_follower(self.persistent.hard_state.current_term);
        self.tick_elapsed = 0;
        self.volatile.leader_id = Some(args.leader_id);

        if self.persistent.log.term_at(args.prev_log_index) != Some(args.prev_log_term) {
            self.reply_append(from, false, Index(0));
            return;
        }

        let last_new = Index(args.prev_log_index.0 + args.entries.len() as u64);
        self.persistent
            .log
            .append_entries(args.prev_log_index, args.entries);

        if args.leader_commit > self.volatile.commit_index {
            self.volatile.commit_index = args.leader_commit.min(last_new);
        }

        self.reply_append(from, true, last_new);
    }

    fn reply_append(&mut self, to: NodeId, success: bool, match_index: Index) {
        self.outbox.push(Envelope {
            from: self.config.id,
            to,
            message: Message::AppendEntriesResults(AppendEntriesResults {
                term: self.persistent.hard_state.current_term,
                success,
                match_index,
            }),
        });
    }

    fn handle_append_results(&mut self, from: NodeId, results: AppendEntriesResults) {
        if results.term != self.current_term() {
            return;
        }

        let Role::Leader {
            next_index,
            match_index,
        } = &mut self.volatile.role
        else {
            return;
        };

        let (Some(next), Some(matched)) = (next_index.get_mut(&from), match_index.get_mut(&from))
        else {
            return;
        };

        let retry = if results.success {
            *matched = (*matched).max(results.match_index);
            *next = matched.next();
            false
        } else if *next > matched.next() {
            *next = Index(next.0 - 1);
            true
        } else {
            false
        };

        if retry {
            self.send_append_entries(from);
        }

        if results.success {
            self.advance_commit_index();
        }
    }

    fn advance_commit_index(&mut self) {
        let Role::Leader { match_index, .. } = &self.volatile.role else {
            return;
        };
        let mut numbers: Vec<Index> = match_index.values().copied().collect();
        numbers.push(self.persistent.log.last_log_index());
        numbers.sort_unstable_by(|a, b| b.cmp(a));

        let n = numbers[self.majority() - 1];
        if n > self.volatile.commit_index
            && self.persistent.log.term_at(n) == Some(self.current_term())
        {
            self.volatile.commit_index = n;
        }
    }

    pub fn propose(&mut self, data: Vec<u8>) -> Result<Index, NotLeader> {
        if !matches!(self.role(), Role::Leader { .. }) {
            return Err(NotLeader {
                leader_id: self.volatile.leader_id,
            });
        }

        let index = self.persistent.log.append(Entry {
            term: self.current_term(),
            command: Command::Data(data),
        });
        self.advance_commit_index();

        for peer in self.config.peers.clone() {
            self.send_append_entries(peer);
        }
        Ok(index)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Command, Entry, HardState};

    fn config(seed: u64) -> Config {
        Config {
            id: 1,
            peers: vec![2, 3],
            min_election_tick: 10,
            max_election_tick: 20,
            heartbeat_tick: 1,
            seed,
        }
    }

    fn five_node_config() -> Config {
        Config {
            peers: vec![2, 3, 4, 5],
            ..config(1)
        }
    }

    fn entry(term: u64) -> Entry {
        Entry {
            term: Term(term),
            command: Command::Data(vec![term as u8]),
        }
    }

    fn noop(term: u64) -> Entry {
        Entry {
            term: Term(term),
            command: Command::Noop,
        }
    }

    fn raft_with_log(terms: &[u64]) -> Raft {
        let mut r = Raft::new(config(1)).unwrap();
        for &t in terms {
            r.persistent.log.append(entry(t));
        }
        r
    }

    fn leader() -> Raft {
        let mut r = Raft::new(config(1)).unwrap();
        r.persistent.hard_state.current_term = Term(1);
        r.become_leader();
        r.outbox.clear();
        r
    }

    fn progress(r: &Raft, peer: NodeId) -> (Index, Index) {
        let Role::Leader {
            next_index,
            match_index,
        } = r.role()
        else {
            panic!("expected leader");
        };
        (next_index[&peer], match_index[&peer])
    }

    fn set_progress(r: &mut Raft, peer: NodeId, next: u64, matched: u64) {
        let Role::Leader {
            next_index,
            match_index,
        } = &mut r.volatile.role
        else {
            panic!("expected leader");
        };
        next_index.insert(peer, Index(next));
        match_index.insert(peer, Index(matched));
    }

    // Heartbeat sent by node 1 (the leader under test).
    fn leader_heartbeat_msg(
        term: u64,
        prev_index: u64,
        prev_term: u64,
        entries: Vec<Entry>,
    ) -> Message {
        Message::AppendEntries(AppendEntriesArgs {
            term: Term(term),
            leader_id: 1,
            prev_log_index: Index(prev_index),
            prev_log_term: Term(prev_term),
            entries,
            leader_commit: Index(0),
        })
    }

    // AppendEntries received from some other leader.
    fn append_from_msg(
        leader: NodeId,
        term: u64,
        prev_index: u64,
        prev_term: u64,
        entries: Vec<Entry>,
        leader_commit: u64,
    ) -> Message {
        Message::AppendEntries(AppendEntriesArgs {
            term: Term(term),
            leader_id: leader,
            prev_log_index: Index(prev_index),
            prev_log_term: Term(prev_term),
            entries,
            leader_commit: Index(leader_commit),
        })
    }

    fn append_results(term: u64, success: bool, match_index: u64) -> Message {
        Message::AppendEntriesResults(AppendEntriesResults {
            term: Term(term),
            success,
            match_index: Index(match_index),
        })
    }

    fn request_vote(term: u64, candidate: NodeId, last_index: u64, last_term: u64) -> Message {
        Message::RequestVote(RequestVoteArgs {
            term: Term(term),
            candidate_id: candidate,
            last_log_index: Index(last_index),
            last_log_term: Term(last_term),
        })
    }

    fn vote_results(term: u64, vote_granted: bool) -> Message {
        Message::RequestVoteResults(RequestVoteResults {
            term: Term(term),
            vote_granted,
        })
    }

    fn envelope(to: NodeId, message: Message) -> Envelope {
        Envelope {
            from: 1,
            to,
            message,
        }
    }

    // new

    #[test]
    fn new_rejects_invalid_config() {
        let bad = Config {
            min_election_tick: 0,
            ..config(1)
        };
        assert_eq!(Raft::new(bad).unwrap_err(), ConfigError::ZeroTick);
    }

    #[test]
    fn new_starts_as_follower_with_initial_state() {
        let r = Raft::new(config(1)).unwrap();
        assert_eq!(r.volatile.role, Role::Follower);
        assert_eq!(r.persistent.hard_state.current_term, Term(0));
        assert_eq!(r.persistent.hard_state.voted_for, None);
        assert_eq!(r.persistent.log.last_log_index(), Index(0));
        assert_eq!(r.volatile.commit_index, Index(0));
        assert_eq!(r.volatile.last_applied, Index(0));
        assert_eq!(r.tick_elapsed, 0);
        assert!(r.outbox.is_empty());
    }

    #[test]
    fn accessors_report_fresh_node_state() {
        let cfg = config(1);
        let r = Raft::new(cfg.clone()).unwrap();
        assert_eq!(r.id(), cfg.id);
        assert_eq!(r.role(), &Role::Follower);
        assert_eq!(r.current_term(), Term(0));
        assert_eq!(r.leader_id(), None);
    }

    #[test]
    fn accessors_reflect_candidate_state_after_start_election() {
        let mut r = Raft::new(config(1)).unwrap();
        r.start_election();
        assert!(matches!(r.role(), Role::Candidate { .. }));
        assert_eq!(r.current_term(), Term(1));
        assert_eq!(r.leader_id(), None);
    }

    // randomness

    #[test]
    fn first_timeout_is_in_range_for_many_seeds() {
        for seed in 0..200 {
            let r = Raft::new(config(seed)).unwrap();
            assert!((10..=20).contains(&r.election_timeout), "seed {seed}");
        }
    }

    #[test]
    fn timeouts_stay_in_range_over_many_draws() {
        let mut r = Raft::new(config(7)).unwrap();
        for _ in 0..1000 {
            assert!((10..=20).contains(&r.random_election_timeout()));
        }
    }

    #[test]
    fn same_seed_gives_same_timeouts() {
        let mut a = Raft::new(config(42)).unwrap();
        let mut b = Raft::new(config(42)).unwrap();
        for _ in 0..50 {
            assert_eq!(a.random_election_timeout(), b.random_election_timeout());
        }
    }

    #[test]
    fn different_seeds_give_different_timeouts() {
        let mut a = Raft::new(config(1)).unwrap();
        let mut b = Raft::new(config(2)).unwrap();
        let xs: Vec<u64> = (0..20).map(|_| a.random_election_timeout()).collect();
        let ys: Vec<u64> = (0..20).map(|_| b.random_election_timeout()).collect();
        assert_ne!(xs, ys);
    }

    #[test]
    fn splitmix64_matches_reference_for_seed_zero() {
        let mut r = Raft::new(config(0)).unwrap();
        r.rng = 0;
        assert_eq!(r.next_u64(), 0xE220_A839_7B1D_CDAF);
    }

    // start_election

    #[test]
    fn start_election_becomes_candidate_and_votes_for_self() {
        let mut r = Raft::new(config(1)).unwrap();
        r.tick_elapsed = 5;
        r.volatile.leader_id = Some(3);
        r.start_election();
        assert_eq!(r.persistent.hard_state.current_term, Term(1));
        assert_eq!(r.persistent.hard_state.voted_for, Some(1));
        assert_eq!(
            r.volatile.role,
            Role::Candidate {
                votes_received: BTreeSet::from([1])
            }
        );
        assert_eq!(r.volatile.leader_id, None);
        assert_eq!(r.tick_elapsed, 0);
    }

    #[test]
    fn start_election_sends_one_request_vote_per_peer() {
        let mut r = raft_with_log(&[1, 1, 2]);
        r.persistent.hard_state.current_term = Term(2);
        r.start_election();
        let args = RequestVoteArgs {
            term: Term(3),
            candidate_id: 1,
            last_log_index: Index(3),
            last_log_term: Term(2),
        };
        assert_eq!(
            r.outbox,
            vec![
                envelope(2, Message::RequestVote(args.clone())),
                envelope(3, Message::RequestVote(args)),
            ]
        );
    }

    #[test]
    fn second_start_election_makes_term_two() {
        let mut r = Raft::new(config(1)).unwrap();
        r.start_election();
        r.start_election();
        assert_eq!(r.persistent.hard_state.current_term, Term(2));
        assert_eq!(r.persistent.hard_state.voted_for, Some(1));
        assert_eq!(
            r.volatile.role,
            Role::Candidate {
                votes_received: BTreeSet::from([1])
            }
        );
    }

    #[test]
    fn single_node_becomes_leader_immediately() {
        let cfg = Config {
            peers: vec![],
            ..config(1)
        };
        let mut r = Raft::new(cfg).unwrap();
        r.start_election();
        assert!(matches!(r.volatile.role, Role::Leader { .. }));
        assert_eq!(r.volatile.leader_id, Some(1));
        assert_eq!(r.persistent.hard_state.current_term, Term(1));
        assert!(r.outbox.is_empty());
    }

    // tick

    #[test]
    fn follower_starts_election_after_exactly_election_timeout_ticks() {
        let mut r = Raft::new(config(1)).unwrap();
        for _ in 0..r.election_timeout - 1 {
            r.tick();
        }
        assert_eq!(r.volatile.role, Role::Follower);
        assert_eq!(r.persistent.hard_state.current_term, Term(0));
        assert!(r.outbox.is_empty());

        r.tick();
        assert!(matches!(r.volatile.role, Role::Candidate { .. }));
        assert_eq!(r.persistent.hard_state.current_term, Term(1));
        assert_eq!(r.outbox.len(), 2);
    }

    #[test]
    fn candidate_that_times_out_starts_a_new_election() {
        let mut r = Raft::new(config(1)).unwrap();
        r.start_election();
        for _ in 0..r.election_timeout {
            r.tick();
        }
        assert_eq!(r.persistent.hard_state.current_term, Term(2));
    }

    #[test]
    fn leader_sends_heartbeat_every_heartbeat_tick() {
        let cfg = Config {
            heartbeat_tick: 3,
            ..config(1)
        };
        let mut r = Raft::new(cfg).unwrap();
        r.become_leader();
        r.outbox.clear();

        r.tick();
        r.tick();
        assert!(r.outbox.is_empty());
        assert_eq!(r.tick_elapsed, 2);

        r.tick();
        assert_eq!(r.outbox.len(), 2);
        assert_eq!(r.tick_elapsed, 0);

        r.tick();
        r.tick();
        r.tick();
        assert_eq!(r.outbox.len(), 4);
    }

    // leader heartbeats

    #[test]
    fn become_leader_with_empty_log_sends_heartbeats() {
        let mut r = Raft::new(config(1)).unwrap();
        r.persistent.hard_state.current_term = Term(1);
        r.become_leader();
        let msg = leader_heartbeat_msg(1, 0, 0, vec![noop(1)]);
        assert_eq!(r.outbox, vec![envelope(2, msg.clone()), envelope(3, msg)]);
    }

    #[test]
    fn heartbeat_points_at_end_of_leader_log() {
        let mut r = raft_with_log(&[1, 1, 2]);
        r.persistent.hard_state.current_term = Term(2);
        r.become_leader();
        let msg = leader_heartbeat_msg(2, 3, 2, vec![noop(2)]);
        assert_eq!(r.outbox, vec![envelope(2, msg.clone()), envelope(3, msg)]);
    }

    #[test]
    fn lower_next_index_makes_the_same_message_carry_entries() {
        let mut r = raft_with_log(&[1, 1, 2]);
        r.persistent.hard_state.current_term = Term(2);
        r.become_leader();
        r.outbox.clear();

        let Role::Leader { next_index, .. } = &mut r.volatile.role else {
            panic!("expected leader");
        };
        next_index.insert(2, Index(2));

        r.broadcast_heartbeat();
        assert_eq!(
            r.outbox,
            vec![
                envelope(
                    2,
                    leader_heartbeat_msg(2, 1, 1, vec![entry(1), entry(2), noop(2)])
                ),
                envelope(3, leader_heartbeat_msg(2, 3, 2, vec![noop(2)])),
            ]
        );
    }

    #[test]
    fn become_leader_appends_noop_in_current_term() {
        let mut r = Raft::new(config(1)).unwrap();
        r.persistent.hard_state.current_term = Term(1);
        r.become_leader();
        assert_eq!(r.persistent.log.last_log_index(), Index(1));
        assert_eq!(r.persistent.log.entry_at(Index(1)), Some(&noop(1)));
    }

    #[test]
    fn become_leader_noop_is_sent_with_first_heartbeat() {
        let mut r = raft_with_log(&[1, 1, 2]);
        r.persistent.hard_state.current_term = Term(3);
        r.become_leader();
        let msg = leader_heartbeat_msg(3, 3, 2, vec![noop(3)]);
        assert_eq!(r.outbox, vec![envelope(2, msg.clone()), envelope(3, msg)]);
    }

    #[test]
    fn become_leader_next_index_is_set_before_the_noop() {
        let mut r = raft_with_log(&[1, 1, 2]);
        r.persistent.hard_state.current_term = Term(3);
        r.become_leader();
        let Role::Leader {
            next_index,
            match_index,
        } = r.role()
        else {
            panic!("expected leader");
        };
        assert_eq!(next_index.get(&2), Some(&Index(4)));
        assert_eq!(next_index.get(&3), Some(&Index(4)));
        assert_eq!(match_index.get(&2), Some(&Index(0)));
        assert_eq!(match_index.get(&3), Some(&Index(0)));
    }

    #[test]
    fn broadcast_heartbeat_does_nothing_unless_leader() {
        let mut r = Raft::new(config(1)).unwrap();
        r.broadcast_heartbeat();
        assert!(r.outbox.is_empty());

        r.start_election();
        r.outbox.clear();
        r.broadcast_heartbeat();
        assert!(r.outbox.is_empty());
    }

    // become_follower

    #[test]
    fn become_follower_same_term_keeps_vote() {
        let mut r = Raft::new(config(1)).unwrap();
        r.start_election();
        r.become_follower(Term(1));
        assert_eq!(r.volatile.role, Role::Follower);
        assert_eq!(r.persistent.hard_state.current_term, Term(1));
        assert_eq!(r.persistent.hard_state.voted_for, Some(1));
    }

    #[test]
    fn become_follower_higher_term_clears_vote() {
        let mut r = Raft::new(config(1)).unwrap();
        r.start_election();
        r.become_follower(Term(2));
        assert_eq!(r.volatile.role, Role::Follower);
        assert_eq!(r.persistent.hard_state.current_term, Term(2));
        assert_eq!(r.persistent.hard_state.voted_for, None);
    }

    #[test]
    fn leader_steps_down_and_resets_timer() {
        let mut r = Raft::new(config(1)).unwrap();
        r.persistent.hard_state.current_term = Term(1);
        r.become_leader();
        r.tick_elapsed = 3;
        r.become_follower(Term(2));
        assert_eq!(r.volatile.role, Role::Follower);
        assert_eq!(r.volatile.leader_id, None);
        assert_eq!(r.tick_elapsed, 0);
    }

    #[test]
    fn follower_seeing_higher_term_keeps_its_timer() {
        let mut r = Raft::new(config(1)).unwrap();
        r.persistent.hard_state.current_term = Term(1);
        r.persistent.hard_state.voted_for = Some(2);
        r.tick_elapsed = 4;
        r.become_follower(Term(3));
        assert_eq!(r.persistent.hard_state.current_term, Term(3));
        assert_eq!(r.persistent.hard_state.voted_for, None);
        assert_eq!(r.tick_elapsed, 4);
    }

    // RequestVote receiver

    #[test]
    fn grants_vote_to_candidate_with_equal_log() {
        let mut r = Raft::new(config(1)).unwrap();
        r.tick_elapsed = 5;
        r.step(2, request_vote(1, 2, 0, 0));
        assert_eq!(r.persistent.hard_state.current_term, Term(1));
        assert_eq!(r.persistent.hard_state.voted_for, Some(2));
        assert_eq!(r.tick_elapsed, 0);
        assert_eq!(r.outbox, vec![envelope(2, vote_results(1, true))]);
    }

    #[test]
    fn duplicate_request_from_same_candidate_is_granted_again() {
        let mut r = Raft::new(config(1)).unwrap();
        r.step(2, request_vote(1, 2, 0, 0));
        r.step(2, request_vote(1, 2, 0, 0));
        assert_eq!(r.persistent.hard_state.voted_for, Some(2));
        assert_eq!(
            r.outbox,
            vec![
                envelope(2, vote_results(1, true)),
                envelope(2, vote_results(1, true)),
            ]
        );
    }

    #[test]
    fn different_candidate_in_same_term_is_denied() {
        let mut r = Raft::new(config(1)).unwrap();
        r.step(2, request_vote(1, 2, 0, 0));
        r.step(3, request_vote(1, 3, 0, 0));
        assert_eq!(r.persistent.hard_state.voted_for, Some(2));
        assert_eq!(
            r.outbox,
            vec![
                envelope(2, vote_results(1, true)),
                envelope(3, vote_results(1, false)),
            ]
        );
    }

    #[test]
    fn stale_term_request_is_denied_without_resetting_timer() {
        let mut r = Raft::new(config(1)).unwrap();
        r.persistent.hard_state.current_term = Term(3);
        r.tick_elapsed = 5;
        r.step(2, request_vote(1, 2, 0, 0));
        assert_eq!(r.persistent.hard_state.voted_for, None);
        assert_eq!(r.tick_elapsed, 5);
        assert_eq!(r.outbox, vec![envelope(2, vote_results(3, false))]);
    }

    #[test]
    fn candidate_with_lower_last_term_is_denied() {
        let mut r = raft_with_log(&[1, 1, 2]);
        r.tick_elapsed = 5;
        r.step(2, request_vote(1, 2, 3, 1));
        assert_eq!(r.persistent.hard_state.voted_for, None);
        assert_eq!(r.tick_elapsed, 5);
        assert_eq!(r.outbox, vec![envelope(2, vote_results(1, false))]);
    }

    #[test]
    fn candidate_with_same_last_term_but_shorter_log_is_denied() {
        let mut r = raft_with_log(&[1, 1, 2]);
        r.step(2, request_vote(1, 2, 2, 2));
        assert_eq!(r.persistent.hard_state.voted_for, None);
        assert_eq!(r.outbox, vec![envelope(2, vote_results(1, false))]);
    }

    #[test]
    fn candidate_with_equal_log_is_granted() {
        let mut r = raft_with_log(&[1, 1, 2]);
        r.step(2, request_vote(1, 2, 3, 2));
        assert_eq!(r.outbox, vec![envelope(2, vote_results(1, true))]);
    }

    #[test]
    fn candidate_with_higher_last_term_wins_even_with_shorter_log() {
        let mut r = raft_with_log(&[1, 1, 2]);
        r.step(2, request_vote(1, 2, 1, 3));
        assert_eq!(r.persistent.hard_state.voted_for, Some(2));
        assert_eq!(r.outbox, vec![envelope(2, vote_results(1, true))]);
    }

    #[test]
    fn newer_term_lets_follower_vote_again() {
        let mut r = Raft::new(config(1)).unwrap();
        r.persistent.hard_state.current_term = Term(1);
        r.persistent.hard_state.voted_for = Some(2);
        r.step(3, request_vote(2, 3, 0, 0));
        assert_eq!(r.persistent.hard_state.current_term, Term(2));
        assert_eq!(r.persistent.hard_state.voted_for, Some(3));
        assert_eq!(r.outbox, vec![envelope(3, vote_results(2, true))]);
    }

    #[test]
    fn higher_term_message_makes_candidate_a_follower() {
        let mut r = Raft::new(config(1)).unwrap();
        r.start_election();
        r.outbox.clear();
        r.step(2, vote_results(5, false));
        assert_eq!(r.volatile.role, Role::Follower);
        assert_eq!(r.persistent.hard_state.current_term, Term(5));
        assert_eq!(r.persistent.hard_state.voted_for, None);
    }

    // vote counting

    #[test]
    fn three_node_candidate_wins_with_one_grant() {
        let mut r = Raft::new(config(1)).unwrap();
        r.start_election();
        r.outbox.clear();
        r.step(2, vote_results(1, true));
        assert!(matches!(r.volatile.role, Role::Leader { .. }));
        assert_eq!(r.volatile.leader_id, Some(1));
        let msg = leader_heartbeat_msg(1, 0, 0, vec![noop(1)]);
        assert_eq!(r.outbox, vec![envelope(2, msg.clone()), envelope(3, msg)]);
    }

    #[test]
    fn five_node_candidate_needs_two_distinct_grants() {
        let mut r = Raft::new(five_node_config()).unwrap();
        r.start_election();
        r.outbox.clear();

        r.step(2, vote_results(1, true));
        assert_eq!(
            r.volatile.role,
            Role::Candidate {
                votes_received: BTreeSet::from([1, 2])
            }
        );

        r.step(3, vote_results(1, true));
        assert!(matches!(r.volatile.role, Role::Leader { .. }));
    }

    #[test]
    fn duplicate_grant_from_same_peer_counts_once() {
        let mut r = Raft::new(five_node_config()).unwrap();
        r.start_election();
        r.step(2, vote_results(1, true));
        r.step(2, vote_results(1, true));
        assert_eq!(
            r.volatile.role,
            Role::Candidate {
                votes_received: BTreeSet::from([1, 2])
            }
        );
    }

    #[test]
    fn denied_vote_does_not_count() {
        let mut r = Raft::new(config(1)).unwrap();
        r.start_election();
        r.step(2, vote_results(1, false));
        assert_eq!(
            r.volatile.role,
            Role::Candidate {
                votes_received: BTreeSet::from([1])
            }
        );
    }

    #[test]
    fn grant_from_an_older_term_is_ignored() {
        let mut r = Raft::new(config(1)).unwrap();
        r.start_election();
        r.start_election();
        assert_eq!(r.persistent.hard_state.current_term, Term(2));
        r.step(2, vote_results(1, true));
        assert_eq!(
            r.volatile.role,
            Role::Candidate {
                votes_received: BTreeSet::from([1])
            }
        );
    }

    #[test]
    fn late_grant_after_winning_changes_nothing() {
        let mut r = Raft::new(config(1)).unwrap();
        r.start_election();
        r.step(2, vote_results(1, true));
        r.outbox.clear();
        r.step(3, vote_results(1, true));
        assert!(matches!(r.volatile.role, Role::Leader { .. }));
        assert!(r.outbox.is_empty());
    }

    // AppendEntries receiver

    #[test]
    fn stale_append_entries_is_rejected_without_resetting_timer() {
        let mut r = Raft::new(config(1)).unwrap();
        r.persistent.hard_state.current_term = Term(3);
        r.tick_elapsed = 5;
        r.volatile.leader_id = Some(3);
        r.step(2, append_from_msg(2, 1, 0, 0, vec![], 0));
        assert_eq!(r.tick_elapsed, 5);
        assert_eq!(r.volatile.leader_id, Some(3));
        assert_eq!(r.outbox, vec![envelope(2, append_results(3, false, 0))]);
    }

    #[test]
    fn heartbeat_on_empty_log_succeeds_and_resets_timer() {
        let mut r = Raft::new(config(1)).unwrap();
        r.tick_elapsed = 5;
        r.step(2, append_from_msg(2, 1, 0, 0, vec![], 0));
        assert_eq!(r.persistent.hard_state.current_term, Term(1));
        assert_eq!(r.volatile.leader_id, Some(2));
        assert_eq!(r.tick_elapsed, 0);
        assert_eq!(r.outbox, vec![envelope(2, append_results(1, true, 0))]);
    }

    #[test]
    fn appends_entries_to_empty_log() {
        let mut r = Raft::new(config(1)).unwrap();
        r.step(2, append_from_msg(2, 1, 0, 0, vec![entry(1), entry(1)], 0));
        assert_eq!(r.persistent.log.last_log_index(), Index(2));
        assert_eq!(r.outbox, vec![envelope(2, append_results(1, true, 2))]);
    }

    #[test]
    fn prev_log_term_mismatch_is_rejected_but_timer_resets() {
        let mut r = raft_with_log(&[1, 1]);
        r.tick_elapsed = 5;
        r.step(2, append_from_msg(2, 2, 2, 2, vec![entry(2)], 0));
        assert_eq!(r.persistent.log.last_log_index(), Index(2));
        assert_eq!(r.tick_elapsed, 0);
        assert_eq!(r.outbox, vec![envelope(2, append_results(2, false, 0))]);
    }

    #[test]
    fn prev_log_index_past_the_end_is_rejected() {
        let mut r = raft_with_log(&[1, 1]);
        r.step(2, append_from_msg(2, 1, 5, 1, vec![entry(1)], 0));
        assert_eq!(r.persistent.log.last_log_index(), Index(2));
        assert_eq!(r.outbox, vec![envelope(2, append_results(1, false, 0))]);
    }

    #[test]
    fn duplicate_append_entries_is_idempotent() {
        let mut r = Raft::new(config(1)).unwrap();
        let msg = append_from_msg(2, 1, 0, 0, vec![entry(1), entry(1)], 0);
        r.step(2, msg.clone());
        r.step(2, msg);
        assert_eq!(r.persistent.log.last_log_index(), Index(2));
        assert_eq!(
            r.outbox,
            vec![
                envelope(2, append_results(1, true, 2)),
                envelope(2, append_results(1, true, 2)),
            ]
        );
    }

    #[test]
    fn conflicting_entries_replace_the_tail() {
        let mut r = raft_with_log(&[1, 1, 1]);
        r.step(2, append_from_msg(2, 2, 1, 1, vec![entry(2), entry(2)], 0));
        assert_eq!(r.persistent.log.last_log_index(), Index(3));
        assert_eq!(r.persistent.log.term_at(Index(1)), Some(Term(1)));
        assert_eq!(r.persistent.log.term_at(Index(2)), Some(Term(2)));
        assert_eq!(r.persistent.log.term_at(Index(3)), Some(Term(2)));
        assert_eq!(r.outbox, vec![envelope(2, append_results(2, true, 3))]);
    }

    #[test]
    fn leader_commit_moves_commit_index_up_to_last_new_entry() {
        let mut r = Raft::new(config(1)).unwrap();
        r.step(
            2,
            append_from_msg(2, 1, 0, 0, vec![entry(1), entry(1), entry(1)], 2),
        );
        assert_eq!(r.volatile.commit_index, Index(2));
    }

    #[test]
    fn commit_index_is_capped_at_last_new_entry() {
        let mut r = Raft::new(config(1)).unwrap();
        r.step(
            2,
            append_from_msg(2, 1, 0, 0, vec![entry(1), entry(1), entry(1)], 9),
        );
        assert_eq!(r.volatile.commit_index, Index(3));
    }

    #[test]
    fn commit_index_never_goes_backwards() {
        let mut r = raft_with_log(&[1, 1, 1]);
        r.volatile.commit_index = Index(2);
        r.step(2, append_from_msg(2, 1, 3, 1, vec![], 1));
        assert_eq!(r.volatile.commit_index, Index(2));
    }

    #[test]
    fn candidate_steps_down_for_leader_of_same_term_and_keeps_its_vote() {
        let mut r = Raft::new(config(1)).unwrap();
        r.start_election();
        r.outbox.clear();
        r.step(2, append_from_msg(2, 1, 0, 0, vec![], 0));
        assert_eq!(r.volatile.role, Role::Follower);
        assert_eq!(r.persistent.hard_state.current_term, Term(1));
        assert_eq!(r.persistent.hard_state.voted_for, Some(1));
        assert_eq!(r.volatile.leader_id, Some(2));
        assert_eq!(r.outbox, vec![envelope(2, append_results(1, true, 0))]);
    }

    #[test]
    fn higher_term_append_entries_updates_term_and_clears_vote() {
        let mut r = Raft::new(config(1)).unwrap();
        r.persistent.hard_state.current_term = Term(1);
        r.persistent.hard_state.voted_for = Some(3);
        r.step(2, append_from_msg(2, 2, 0, 0, vec![], 0));
        assert_eq!(r.persistent.hard_state.current_term, Term(2));
        assert_eq!(r.persistent.hard_state.voted_for, None);
        assert_eq!(r.volatile.leader_id, Some(2));
    }

    #[test]
    fn leader_heartbeat_is_accepted_by_follower() {
        let mut leader = Raft::new(config(1)).unwrap();
        leader.persistent.hard_state.current_term = Term(1);
        leader.become_leader();
        let to_follower = leader
            .outbox
            .iter()
            .find(|e| e.to == 2)
            .unwrap()
            .message
            .clone();

        let follower_cfg = Config {
            id: 2,
            peers: vec![1, 3],
            ..config(1)
        };
        let mut follower = Raft::new(follower_cfg).unwrap();
        follower.step(1, to_follower);

        assert_eq!(follower.persistent.hard_state.current_term, Term(1));
        assert_eq!(follower.volatile.leader_id, Some(1));
        assert_eq!(
            follower.outbox,
            vec![Envelope {
                from: 2,
                to: 1,
                message: append_results(1, true, 1),
            }]
        );
        assert_eq!(follower.persistent.log.last_log_index(), Index(1));
    }

    // AppendEntries results

    #[test]
    fn success_sets_match_and_next_for_that_follower_only() {
        let mut r = leader();
        r.step(2, append_results(1, true, 1));
        assert_eq!(progress(&r, 2), (Index(2), Index(1)));
        assert_eq!(progress(&r, 3), (Index(1), Index(0)));
        assert!(r.outbox.is_empty());
    }

    #[test]
    fn duplicate_success_changes_nothing() {
        let mut r = leader();
        r.step(2, append_results(1, true, 1));
        r.step(2, append_results(1, true, 1));
        assert_eq!(progress(&r, 2), (Index(2), Index(1)));
    }

    #[test]
    fn older_success_never_lowers_match_index() {
        let mut r = leader();
        r.propose(vec![1]).unwrap();
        r.step(2, append_results(1, true, 2));
        r.step(2, append_results(1, true, 1));
        assert_eq!(progress(&r, 2), (Index(3), Index(2)));
    }

    #[test]
    fn failure_lowers_next_index_and_resends_from_there() {
        let mut r = leader();
        r.propose(vec![1]).unwrap();
        r.outbox.clear();
        set_progress(&mut r, 2, 3, 0);

        r.step(2, append_results(1, false, 0));

        assert_eq!(progress(&r, 2), (Index(2), Index(0)));
        let msg = leader_heartbeat_msg(1, 1, 1, vec![entry(1)]);
        assert_eq!(r.outbox, vec![envelope(2, msg)]);
    }

    #[test]
    fn repeated_failures_walk_back_to_the_start_and_stop() {
        let mut r = leader();
        r.propose(vec![1]).unwrap();
        set_progress(&mut r, 2, 3, 0);

        r.step(2, append_results(1, false, 0));
        r.step(2, append_results(1, false, 0));
        assert_eq!(progress(&r, 2).0, Index(1));

        r.outbox.clear();
        r.step(2, append_results(1, false, 0));
        assert_eq!(progress(&r, 2).0, Index(1));
        assert!(r.outbox.is_empty());
    }

    #[test]
    fn failure_never_lowers_next_below_match_plus_one() {
        let mut r = leader();
        set_progress(&mut r, 2, 2, 1);
        r.step(2, append_results(1, false, 0));
        assert_eq!(progress(&r, 2), (Index(2), Index(1)));
        assert!(r.outbox.is_empty());
    }

    #[test]
    fn reply_with_an_older_term_is_ignored() {
        let mut r = leader();
        r.persistent.hard_state.current_term = Term(2);
        r.step(2, append_results(1, true, 1));
        assert_eq!(progress(&r, 2), (Index(1), Index(0)));
    }

    #[test]
    fn reply_with_a_higher_term_makes_the_leader_step_down() {
        let mut r = leader();
        r.step(2, append_results(5, false, 0));
        assert_eq!(r.volatile.role, Role::Follower);
        assert_eq!(r.current_term(), Term(5));
    }

    #[test]
    fn reply_from_an_unknown_node_is_ignored() {
        let mut r = leader();
        r.step(9, append_results(1, true, 1));
        assert_eq!(progress(&r, 2), (Index(1), Index(0)));
        assert_eq!(progress(&r, 3), (Index(1), Index(0)));
    }

    #[test]
    fn non_leader_ignores_replies() {
        let mut r = Raft::new(config(1)).unwrap();
        r.persistent.hard_state.current_term = Term(1);
        r.step(2, append_results(1, true, 3));
        assert_eq!(r.volatile.role, Role::Follower);
        assert!(r.outbox.is_empty());
    }

    // ready() and advance()

    #[test]
    fn fresh_node_has_nothing_to_do() {
        let mut r = Raft::new(config(1)).unwrap();
        let rd = r.ready();
        assert_eq!(rd.hard_state, None);
        assert_eq!(rd.entries_from, Index(1));
        assert!(rd.entries.is_empty());
        assert!(rd.messages.is_empty());
        assert!(rd.committed_entries.is_empty());
    }

    #[test]
    fn election_produces_hard_state_and_vote_requests() {
        let mut r = Raft::new(config(1)).unwrap();
        r.start_election();
        let rd = r.ready();
        assert_eq!(
            rd.hard_state,
            Some(HardState {
                current_term: Term(1),
                voted_for: Some(1),
            })
        );
        assert_eq!(rd.messages.len(), 2);
    }

    #[test]
    fn ready_takes_the_outbox() {
        let mut r = Raft::new(config(1)).unwrap();
        r.start_election();
        r.ready();
        assert!(r.outbox.is_empty());
    }

    #[test]
    fn hard_state_repeats_until_advance_but_messages_do_not() {
        let mut r = Raft::new(config(1)).unwrap();
        r.start_election();
        let first = r.ready();
        let second = r.ready();
        assert_eq!(first.hard_state, second.hard_state);
        assert!(second.hard_state.is_some());
        assert_eq!(first.messages.len(), 2);
        assert!(second.messages.is_empty());
    }

    #[test]
    fn advance_clears_hard_state_until_it_changes_again() {
        let mut r = Raft::new(config(1)).unwrap();
        r.start_election();
        let rd = r.ready();
        r.advance(&rd);
        assert_eq!(r.ready().hard_state, None);

        r.start_election();
        assert_eq!(
            r.ready().hard_state,
            Some(HardState {
                current_term: Term(2),
                voted_for: Some(1),
            })
        );
    }

    #[test]
    fn advance_with_nothing_to_save_changes_nothing() {
        let mut r = Raft::new(config(1)).unwrap();
        let rd = r.ready();
        r.advance(&rd);
        assert_eq!(r.persistent.log.unstable_from(), Index(1));
    }

    #[test]
    fn advancing_the_same_ready_twice_does_not_apply_past_commit_index() {
        let mut r = Raft::new(config(1)).unwrap();
        r.step(2, append_from_msg(2, 1, 0, 0, vec![entry(1), entry(1)], 0));
        let rd = r.ready();
        r.advance(&rd);

        r.step(2, append_from_msg(2, 1, 2, 1, vec![], 2));
        let rd = r.ready();
        r.advance(&rd);
        r.advance(&rd);
        assert!(r.volatile.last_applied <= r.volatile.commit_index);
    }

    #[test]
    fn advance_never_moves_last_applied_past_commit_index() {
        let mut r = Raft::new(config(1)).unwrap();
        r.step(2, append_from_msg(2, 1, 0, 0, vec![entry(1), entry(1)], 0));
        let rd = r.ready();
        r.advance(&rd);

        r.step(2, append_from_msg(2, 1, 2, 1, vec![], 2));
        let rd = r.ready();
        for _ in 0..3 {
            r.advance(&rd);
            assert_eq!(r.volatile.last_applied, r.volatile.commit_index);
        }
    }

    #[test]
    fn granting_a_vote_is_reported_for_saving_before_the_reply() {
        let mut r = Raft::new(config(1)).unwrap();
        r.step(2, request_vote(1, 2, 0, 0));
        let rd = r.ready();
        assert_eq!(
            rd.hard_state,
            Some(HardState {
                current_term: Term(1),
                voted_for: Some(2),
            })
        );
        assert_eq!(rd.messages, vec![envelope(2, vote_results(1, true))]);
    }

    #[test]
    fn noop_is_reported_for_saving() {
        let mut r = Raft::new(config(1)).unwrap();
        r.persistent.hard_state.current_term = Term(1);
        r.become_leader();
        let rd = r.ready();
        assert_eq!(rd.entries_from, Index(1));
        assert_eq!(rd.entries, vec![noop(1)]);
    }

    // log entries

    #[test]
    fn received_entries_are_reported_once_then_cleared_by_advance() {
        let mut r = Raft::new(config(1)).unwrap();
        r.step(2, append_from_msg(2, 1, 0, 0, vec![entry(1), entry(1)], 0));

        let rd = r.ready();
        assert_eq!(rd.entries_from, Index(1));
        assert_eq!(rd.entries, vec![entry(1), entry(1)]);

        let again = r.ready();
        assert_eq!(again.entries, vec![entry(1), entry(1)]);

        r.advance(&rd);
        let next = r.ready();
        assert_eq!(next.entries_from, Index(3));
        assert!(next.entries.is_empty());
    }

    #[test]
    fn only_entries_added_after_advance_are_reported() {
        let mut r = Raft::new(config(1)).unwrap();
        r.step(2, append_from_msg(2, 1, 0, 0, vec![entry(1), entry(1)], 0));
        let rd = r.ready();
        r.advance(&rd);

        r.step(2, append_from_msg(2, 1, 2, 1, vec![entry(1)], 0));
        let rd = r.ready();
        assert_eq!(rd.entries_from, Index(3));
        assert_eq!(rd.entries, vec![entry(1)]);
    }

    #[test]
    fn conflict_reports_the_replacement_range_from_the_conflict_index() {
        let mut r = raft_with_log(&[1, 1, 1]);
        let rd = r.ready();
        r.advance(&rd);

        r.step(2, append_from_msg(2, 2, 1, 1, vec![entry(2), entry(2)], 0));
        let rd = r.ready();
        assert_eq!(rd.entries_from, Index(2));
        assert_eq!(rd.entries, vec![entry(2), entry(2)]);
    }

    #[test]
    fn duplicate_append_entries_reports_no_new_entries() {
        let mut r = Raft::new(config(1)).unwrap();
        let msg = append_from_msg(2, 1, 0, 0, vec![entry(1), entry(1)], 0);
        r.step(2, msg.clone());
        let rd = r.ready();
        r.advance(&rd);

        r.step(2, msg);
        let rd = r.ready();
        assert_eq!(rd.entries_from, Index(3));
        assert!(rd.entries.is_empty());
    }

    // committed entries

    #[test]
    fn committed_entries_are_the_ones_up_to_commit_index() {
        let mut r = Raft::new(config(1)).unwrap();
        r.step(
            2,
            append_from_msg(2, 2, 0, 0, vec![entry(1), entry(1), entry(2)], 2),
        );
        let rd = r.ready();
        assert_eq!(rd.committed_entries, vec![entry(1), entry(1)]);
    }

    #[test]
    fn committed_entries_repeat_until_advance() {
        let mut r = Raft::new(config(1)).unwrap();
        r.step(2, append_from_msg(2, 2, 0, 0, vec![entry(1), entry(2)], 2));
        let first = r.ready();
        let second = r.ready();
        assert_eq!(first.committed_entries, second.committed_entries);
        assert_eq!(first.committed_entries.len(), 2);
    }

    #[test]
    fn advance_moves_last_applied_and_only_new_commits_follow() {
        let mut r = Raft::new(config(1)).unwrap();
        r.step(
            2,
            append_from_msg(2, 2, 0, 0, vec![entry(1), entry(1), entry(2)], 2),
        );
        let rd = r.ready();
        r.advance(&rd);
        assert_eq!(r.volatile.last_applied, Index(2));
        assert!(r.ready().committed_entries.is_empty());

        r.step(2, append_from_msg(2, 2, 3, 2, vec![], 3));
        let rd = r.ready();
        assert_eq!(rd.committed_entries, vec![entry(2)]);
        r.advance(&rd);
        assert_eq!(r.volatile.last_applied, Index(3));
    }

    #[test]
    fn nothing_is_applied_when_nothing_is_committed() {
        let mut r = Raft::new(config(1)).unwrap();
        r.step(2, append_from_msg(2, 1, 0, 0, vec![entry(1)], 0));
        assert!(r.ready().committed_entries.is_empty());
    }

    #[test]
    fn applied_progress_is_separate_from_saved_progress() {
        let mut r = Raft::new(config(1)).unwrap();
        r.step(2, append_from_msg(2, 1, 0, 0, vec![entry(1), entry(1)], 1));
        let rd = r.ready();
        r.advance(&rd);
        assert_eq!(r.volatile.last_applied, Index(1));
        assert_eq!(r.persistent.log.unstable_from(), Index(3));
    }

    // propose

    #[test]
    fn follower_propose_is_rejected_with_leader_hint() {
        let mut r = Raft::new(config(1)).unwrap();
        r.volatile.leader_id = Some(2);
        assert_eq!(r.propose(vec![1]), Err(NotLeader { leader_id: Some(2) }));
        assert_eq!(r.persistent.log.last_log_index(), Index(0));
        assert!(r.outbox.is_empty());
    }

    #[test]
    fn candidate_propose_is_rejected() {
        let mut r = Raft::new(config(1)).unwrap();
        r.start_election();
        r.outbox.clear();
        assert_eq!(r.propose(vec![1]), Err(NotLeader { leader_id: None }));
        assert_eq!(r.persistent.log.last_log_index(), Index(0));
        assert!(r.outbox.is_empty());
    }

    #[test]
    fn leader_propose_appends_and_returns_increasing_indexes() {
        let mut r = Raft::new(config(1)).unwrap();
        r.persistent.hard_state.current_term = Term(1);
        r.become_leader();

        assert_eq!(r.propose(vec![7]), Ok(Index(2)));
        assert_eq!(r.propose(vec![8]), Ok(Index(3)));
        assert_eq!(
            r.persistent.log.entry_at(Index(2)),
            Some(&Entry {
                term: Term(1),
                command: Command::Data(vec![7]),
            })
        );
        assert_eq!(
            r.persistent.log.entry_at(Index(3)),
            Some(&Entry {
                term: Term(1),
                command: Command::Data(vec![8]),
            })
        );
    }

    #[test]
    fn leader_propose_sends_one_append_entries_per_peer() {
        let mut r = Raft::new(config(1)).unwrap();
        r.persistent.hard_state.current_term = Term(1);
        r.become_leader();
        r.outbox.clear();

        r.propose(vec![9]).unwrap();

        let e = Entry {
            term: Term(1),
            command: Command::Data(vec![9]),
        };
        let msg = leader_heartbeat_msg(1, 0, 0, vec![noop(1), e]);
        assert_eq!(r.outbox, vec![envelope(2, msg.clone()), envelope(3, msg)]);
    }

    #[test]
    fn second_propose_resends_every_entry_until_a_follower_acknowledges() {
        let mut r = Raft::new(config(1)).unwrap();
        r.persistent.hard_state.current_term = Term(1);
        r.become_leader();
        r.propose(vec![1]).unwrap();
        r.outbox.clear();

        r.propose(vec![2]).unwrap();

        let e1 = Entry {
            term: Term(1),
            command: Command::Data(vec![1]),
        };
        let e2 = Entry {
            term: Term(1),
            command: Command::Data(vec![2]),
        };
        let msg = leader_heartbeat_msg(1, 0, 0, vec![noop(1), e1, e2]);
        assert_eq!(r.outbox, vec![envelope(2, msg.clone()), envelope(3, msg)]);
    }

    // commit rule

    #[test]
    fn single_node_commits_its_noop_on_election() {
        let cfg = Config {
            peers: vec![],
            ..config(1)
        };
        let mut r = Raft::new(cfg).unwrap();
        r.start_election();
        assert_eq!(r.volatile.commit_index, Index(1));
    }

    #[test]
    fn single_node_commits_each_proposal_immediately() {
        let cfg = Config {
            peers: vec![],
            ..config(1)
        };
        let mut r = Raft::new(cfg).unwrap();
        r.start_election();
        assert_eq!(r.propose(vec![1]), Ok(Index(2)));
        assert_eq!(r.volatile.commit_index, Index(2));
        assert_eq!(r.propose(vec![2]), Ok(Index(3)));
        assert_eq!(r.volatile.commit_index, Index(3));
    }

    #[test]
    fn three_nodes_commit_only_after_a_follower_acknowledges() {
        let mut r = leader();
        assert_eq!(r.volatile.commit_index, Index(0));
        r.step(2, append_results(1, true, 1));
        assert_eq!(r.volatile.commit_index, Index(1));
    }

    #[test]
    fn commit_index_is_the_highest_index_a_majority_holds() {
        let mut r = leader();
        for i in 0..4 {
            r.propose(vec![i]).unwrap();
        }
        assert_eq!(r.persistent.log.last_log_index(), Index(5));
        assert_eq!(r.volatile.commit_index, Index(0));

        r.step(2, append_results(1, true, 3));
        assert_eq!(r.volatile.commit_index, Index(3));
    }

    #[test]
    fn five_nodes_need_two_followers_before_committing() {
        let mut r = Raft::new(five_node_config()).unwrap();
        r.persistent.hard_state.current_term = Term(1);
        r.become_leader();
        r.propose(vec![1]).unwrap();
        r.propose(vec![2]).unwrap();

        r.step(2, append_results(1, true, 3));
        assert_eq!(r.volatile.commit_index, Index(0));

        r.step(3, append_results(1, true, 3));
        assert_eq!(r.volatile.commit_index, Index(3));
    }

    #[test]
    fn old_term_entries_are_not_committed_by_counting_copies() {
        let mut r = raft_with_log(&[1, 1]);
        r.persistent.hard_state.current_term = Term(2);
        r.become_leader();
        assert_eq!(r.persistent.log.last_log_index(), Index(3));

        r.step(2, append_results(2, true, 2));
        assert_eq!(r.volatile.commit_index, Index(0));
    }

    #[test]
    fn committing_a_current_term_entry_commits_the_older_ones_too() {
        let mut r = raft_with_log(&[1, 1]);
        r.persistent.hard_state.current_term = Term(2);
        r.become_leader();

        r.step(2, append_results(2, true, 2));
        assert_eq!(r.volatile.commit_index, Index(0));

        r.step(2, append_results(2, true, 3));
        assert_eq!(r.volatile.commit_index, Index(3));
    }

    #[test]
    fn leader_commit_index_never_goes_backwards() {
        let mut r = leader();
        r.propose(vec![1]).unwrap();
        r.step(2, append_results(1, true, 2));
        assert_eq!(r.volatile.commit_index, Index(2));

        r.step(2, append_results(1, true, 1));
        r.step(3, append_results(1, true, 1));
        assert_eq!(r.volatile.commit_index, Index(2));
    }

    #[test]
    fn heartbeats_carry_the_new_commit_index_to_followers() {
        let mut r = leader();
        r.step(2, append_results(1, true, 1));
        r.outbox.clear();

        r.broadcast_heartbeat();

        assert_eq!(r.outbox.len(), 2);
        for e in &r.outbox {
            let Message::AppendEntries(args) = &e.message else {
                panic!("expected AppendEntries");
            };
            assert_eq!(args.leader_commit, Index(1));
        }
    }
}
