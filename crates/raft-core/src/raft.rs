use std::collections::{BTreeMap, BTreeSet};

use thiserror::Error;

use crate::{
    Command, Config, ConfigError, Entry, Envelope, HardState, Index, Log, Message, NodeId,
    PersistentState, Role, Term, VolatileState,
    message::{AppendEntriesArgs, AppendEntriesResults, RequestVoteArgs, RequestVoteResults},
    ready::Ready,
    state::Progress,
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

#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[error("not the leader (leader is {leader_id:?})")]
pub struct NotLeader {
    pub leader_id: Option<NodeId>,
}

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum RestoreError {
    #[error(transparent)]
    Config(#[from] ConfigError),
    #[error("entry {index:?} has a lower term than the entry before it")]
    TermsDecrease { index: Index },
    #[error("entry {index:?} has term {entry_term:?}, above the current term {current_term:?}")]
    EntryTermAboveCurrent {
        index: Index,
        entry_term: Term,
        current_term: Term,
    },
    #[error("voted for node {node_id}, which is not in this cluster")]
    UnknownVote { node_id: NodeId },
}

impl Raft {
    pub fn new(config: Config) -> Result<Self, ConfigError> {
        config.validate()?;
        Ok(Self::from_parts(config, HardState::default(), Log::new()))
    }

    fn from_parts(config: Config, hard_state: HardState, log: Log) -> Self {
        let seed = config.seed;
        let last_saved = hard_state.clone();

        let mut raft = Raft {
            config,
            persistent: PersistentState { hard_state, log },
            volatile: VolatileState::default(),
            last_saved,
            rng: seed,
            election_timeout: 0,
            tick_elapsed: 0,
            outbox: Vec::new(),
        };

        raft.election_timeout = raft.random_election_timeout();
        raft
    }

    pub fn restore(
        config: Config,
        hard_state: HardState,
        entries: Vec<Entry>,
    ) -> Result<Self, RestoreError> {
        config.validate()?;

        for (i, pair) in entries.windows(2).enumerate() {
            if pair[1].term < pair[0].term {
                return Err(RestoreError::TermsDecrease {
                    index: Index(i as u64 + 2),
                });
            }
        }

        if let Some(last) = entries.last()
            && last.term > hard_state.current_term
        {
            return Err(RestoreError::EntryTermAboveCurrent {
                index: Index(entries.len() as u64),
                entry_term: last.term,
                current_term: hard_state.current_term,
            });
        }

        if let Some(node_id) = hard_state.voted_for
            && node_id != config.id
            && !config.peers.contains(&node_id)
        {
            return Err(RestoreError::UnknownVote { node_id });
        }

        Ok(Self::from_parts(
            config,
            hard_state,
            Log::from_entries(entries),
        ))
    }

    pub fn id(&self) -> NodeId {
        self.config.id
    }

    pub fn commit_index(&self) -> Index {
        self.volatile.commit_index
    }

    pub fn log(&self) -> &Log {
        &self.persistent.log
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
                    self.broadcast_append_entries();
                }
            }
            Role::Follower | Role::Candidate { .. } => {
                if self.tick_elapsed >= self.election_timeout {
                    self.start_election();
                }
            }
        }
    }

    fn broadcast_append_entries(&mut self) {
        if !matches!(self.volatile.role, Role::Leader { .. }) {
            return;
        }
        for peer in self.config.peers.clone() {
            self.send_append_entries(peer);
        }
    }

    fn leader_progress_mut(&mut self) -> Option<&mut BTreeMap<NodeId, Progress>> {
        match &mut self.volatile.role {
            Role::Leader { progress } => Some(progress),
            Role::Follower | Role::Candidate { .. } => None,
        }
    }

    fn send_append_entries(&mut self, peer: NodeId) {
        let Role::Leader { progress } = &self.volatile.role else {
            return;
        };
        let next = progress
            .get(&peer)
            .expect("every peer has progress")
            .next_index;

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
        let last = self.persistent.log.last_log_index();
        let progress = self
            .config
            .peers
            .iter()
            .map(|&peer| (peer, Progress::new(last)))
            .collect();
        self.volatile.role = Role::Leader { progress };
        self.persistent.log.append(Entry {
            term: self.current_term(),
            command: Command::Noop,
        });
        self.advance_commit_index();
        self.volatile.leader_id = Some(self.config.id);
        self.tick_elapsed = 0;
        self.broadcast_append_entries();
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
        let committed_entries: Vec<Entry> = log
            .entries_from(self.volatile.last_applied.next())
            .iter()
            .take(to_apply)
            .cloned()
            .collect();
        let applied_to = Index(self.volatile.last_applied.0 + committed_entries.len() as u64);

        Ready {
            hard_state,
            entries_from,
            entries,
            messages: std::mem::take(&mut self.outbox),
            committed_entries,
            applied_to,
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
        debug_assert!(rd.applied_to <= self.volatile.commit_index);
        self.volatile.last_applied = self.volatile.last_applied.max(rd.applied_to);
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
        if matches!(self.volatile.role, Role::Leader { .. }) {
            // args.term == current_term: a leader cannot be superseded in its own term.
            return;
        }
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

        self.volatile.commit_index = self
            .volatile
            .commit_index
            .max(args.leader_commit.min(last_new));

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

        let last_log_index = self.persistent.log.last_log_index();
        let Some(progress) = self
            .leader_progress_mut()
            .and_then(|progress| progress.get_mut(&from))
        else {
            return;
        };

        if results.success {
            progress.acknowledge(results.match_index, last_log_index);
            self.advance_commit_index();
        } else if progress.reject() {
            self.send_append_entries(from);
        }
    }

    fn advance_commit_index(&mut self) {
        let Role::Leader { progress } = &self.volatile.role else {
            return;
        };
        let mut numbers: Vec<Index> = progress.values().map(|p| p.match_index).collect();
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
        self.broadcast_append_entries();
        Ok(index)
    }
}

#[cfg(test)]
mod tests;
