use std::collections::BTreeSet;

use crate::{
    Config, ConfigError, Envelope, Index, Message, NodeId, PersistentState, Role, Term,
    VolatileState,
    message::{AppendEntriesArgs, AppendEntriesResults, RequestVoteArgs, RequestVoteResults},
};

#[derive(Debug)]
pub struct Raft {
    config: Config,
    persistent: PersistentState,
    volatile: VolatileState,
    rng: u64,
    election_timeout: u64,
    tick_elapsed: u64,
    outbox: Vec<Envelope>,
}

impl Raft {
    pub fn new(config: Config) -> Result<Self, ConfigError> {
        config.validate()?;
        let seed = config.seed;
        let mut raft = Raft {
            config,
            persistent: PersistentState::default(),
            volatile: VolatileState::default(),
            rng: seed,
            election_timeout: 0,
            tick_elapsed: 0,
            outbox: Vec::new(),
        };
        raft.election_timeout = raft.random_election_timeout();
        Ok(raft)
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
                term: self.persistent.current_term,
                leader_id: self.config.id,
                prev_log_index,
                prev_log_term,
                entries,
                leader_commit: self.volatile.commit_index,
            }),
        });
    }

    fn start_election(&mut self) {
        self.persistent.current_term = self.persistent.current_term.next();
        self.persistent.voted_for = Some(self.config.id);
        self.volatile.role = Role::Candidate {
            votes_received: BTreeSet::from([self.config.id]),
        };
        self.volatile.leader_id = None;
        self.tick_elapsed = 0;
        self.election_timeout = self.random_election_timeout();

        let args = RequestVoteArgs {
            term: self.persistent.current_term,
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
        self.volatile.leader_id = Some(self.config.id);
        self.tick_elapsed = 0;
        self.broadcast_heartbeat();
    }

    pub fn step(&mut self, from: NodeId, message: Message) {
        if message.term() > self.persistent.current_term {
            self.become_follower(message.term());
        }

        match message {
            Message::RequestVote(args) => self.handle_request_vote(from, args),
            Message::RequestVoteResults(results) => self.handle_vote_response(from, results),
            Message::AppendEntries(args) => self.handle_append_entries(from, args),
            Message::AppendEntriesResults(_) => {}
        }
    }

    fn become_follower(&mut self, term: Term) {
        if term > self.persistent.current_term {
            self.persistent.current_term = term;
            self.persistent.voted_for = None;
        }
        if !matches!(self.volatile.role, Role::Follower) {
            self.tick_elapsed = 0;
            self.election_timeout = self.random_election_timeout();
        }
        self.volatile.role = Role::Follower;
        self.volatile.leader_id = None;
    }

    fn handle_request_vote(&mut self, from: NodeId, args: RequestVoteArgs) {
        if args.term < self.persistent.current_term {
            self.reply_vote(from, false);
            return;
        }

        let can_vote = self.persistent.voted_for.is_none()
            || self.persistent.voted_for == Some(args.candidate_id);

        if can_vote && self.log_is_up_to_date(args.last_log_index, args.last_log_term) {
            self.persistent.voted_for = Some(args.candidate_id);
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
                term: self.persistent.current_term,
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

    fn handle_vote_response(&mut self, from: NodeId, results: RequestVoteResults) {
        if results.term != self.persistent.current_term || !results.vote_granted {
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
        if args.term < self.persistent.current_term {
            self.reply_append(from, false, Index(0));
            return;
        }
        debug_assert!(!matches!(self.volatile.role, Role::Leader { .. }));
        self.become_follower(self.persistent.current_term);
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
            self.volatile.commit_index = args.leader_commit.min(last_new)
        }

        self.reply_append(from, true, last_new);
    }

    fn reply_append(&mut self, to: NodeId, success: bool, match_index: Index) {
        self.outbox.push(Envelope {
            from: self.config.id,
            to,
            message: Message::AppendEntriesResults(AppendEntriesResults {
                term: self.persistent.current_term,
                success,
                match_index,
            }),
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Command, Entry, Term};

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

    fn entry(term: u64) -> Entry {
        Entry {
            term: Term(term),
            command: Command::Data(vec![term as u8]),
        }
    }

    fn raft_with_log(terms: &[u64]) -> Raft {
        let mut r = Raft::new(config(1)).unwrap();
        for &t in terms {
            r.persistent.log.append(entry(t));
        }
        r
    }

    fn append_entries_msg(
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
        assert_eq!(r.persistent.current_term, Term(0));
        assert_eq!(r.persistent.voted_for, None);
        assert_eq!(r.persistent.log.last_log_index(), Index(0));
        assert_eq!(r.volatile.commit_index, Index(0));
        assert_eq!(r.volatile.last_applied, Index(0));
        assert_eq!(r.tick_elapsed, 0);
        assert!(r.outbox.is_empty());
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
        assert_eq!(r.persistent.current_term, Term(1));
        assert_eq!(r.persistent.voted_for, Some(1));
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
        r.persistent.current_term = Term(2);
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
        assert_eq!(r.persistent.current_term, Term(2));
        assert_eq!(r.persistent.voted_for, Some(1));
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
        assert_eq!(r.persistent.current_term, Term(1));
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
        assert_eq!(r.persistent.current_term, Term(0));
        assert!(r.outbox.is_empty());

        r.tick();
        assert!(matches!(r.volatile.role, Role::Candidate { .. }));
        assert_eq!(r.persistent.current_term, Term(1));
        assert_eq!(r.outbox.len(), 2);
    }

    #[test]
    fn candidate_that_times_out_starts_a_new_election() {
        let mut r = Raft::new(config(1)).unwrap();
        r.start_election();
        for _ in 0..r.election_timeout {
            r.tick();
        }
        assert_eq!(r.persistent.current_term, Term(2));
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
        r.persistent.current_term = Term(1);
        r.become_leader();
        let msg = append_entries_msg(1, 0, 0, vec![]);
        assert_eq!(r.outbox, vec![envelope(2, msg.clone()), envelope(3, msg)]);
    }

    #[test]
    fn heartbeat_points_at_end_of_leader_log() {
        let mut r = raft_with_log(&[1, 1, 2]);
        r.persistent.current_term = Term(2);
        r.become_leader();
        let msg = append_entries_msg(2, 3, 2, vec![]);
        assert_eq!(r.outbox, vec![envelope(2, msg.clone()), envelope(3, msg)]);
    }

    #[test]
    fn lower_next_index_makes_the_same_message_carry_entries() {
        let mut r = raft_with_log(&[1, 1, 2]);
        r.persistent.current_term = Term(2);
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
                envelope(2, append_entries_msg(2, 1, 1, vec![entry(1), entry(2)])),
                envelope(3, append_entries_msg(2, 3, 2, vec![])),
            ]
        );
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
}
