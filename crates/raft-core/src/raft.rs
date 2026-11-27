use std::collections::BTreeSet;

use crate::{
    Config, ConfigError, Envelope, Index, Message, NodeId, PersistentState, Role, VolatileState,
    message::{AppendEntriesArgs, RequestVoteArgs},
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
        self.broadcast_heartbeat()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Index, Role, Term};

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
}
