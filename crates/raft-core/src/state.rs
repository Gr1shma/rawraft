use std::collections::{BTreeMap, BTreeSet};

use crate::{Index, Log, NodeId, Term};

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub enum Role {
    #[default]
    Follower,
    Candidate {
        votes_received: BTreeSet<NodeId>,
    },
    Leader {
        progress: BTreeMap<NodeId, Progress>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Progress {
    pub next_index: Index,
    pub match_index: Index,
}

impl Progress {
    pub fn new(last_log_index: Index) -> Self {
        Progress {
            next_index: last_log_index.next(),
            match_index: Index(0),
        }
    }

    pub fn acknowledge(&mut self, reported: Index, last_log_index: Index) {
        self.match_index = self.match_index.max(reported.min(last_log_index));
        self.next_index = self.match_index.next();
    }

    pub fn reject(&mut self) -> bool {
        if self.next_index > self.match_index.next() {
            self.next_index = Index(self.next_index.0 - 1);
            true
        } else {
            false
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct HardState {
    pub current_term: Term,
    pub voted_for: Option<NodeId>,
}

#[derive(Debug, Default)]
pub struct PersistentState {
    pub hard_state: HardState,
    pub log: Log,
}

#[derive(Debug, Default)]
pub struct VolatileState {
    pub commit_index: Index,
    pub last_applied: Index,
    pub role: Role,
    pub leader_id: Option<NodeId>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn new_sets_next_to_last_plus_one_and_match_to_zero() {
        let p = Progress::new(Index(7));
        assert_eq!(p.next_index, Index(8));
        assert_eq!(p.match_index, Index(0));
    }

    #[test]
    fn acknowledge_never_lowers_match_index() {
        let mut p = Progress::new(Index(10));
        p.acknowledge(Index(6), Index(10));
        assert_eq!(p.match_index, Index(6));
        p.acknowledge(Index(4), Index(10));
        assert_eq!(p.match_index, Index(6));
    }

    #[test]
    fn acknowledge_clamps_a_reported_index_above_last_log_index() {
        let mut p = Progress::new(Index(3));
        p.acknowledge(Index(99), Index(3));
        assert_eq!(p.match_index, Index(3));
        assert_eq!(p.next_index, Index(4));
    }

    #[test]
    fn reject_steps_next_index_back_when_next_is_above_match_plus_one() {
        let mut p = Progress {
            next_index: Index(5),
            match_index: Index(2),
        };
        assert!(p.reject());
        assert_eq!(p.next_index, Index(4));
        assert_eq!(p.match_index, Index(2));
    }

    #[test]
    fn reject_does_nothing_when_next_is_match_plus_one() {
        let mut p = Progress {
            next_index: Index(3),
            match_index: Index(2),
        };
        assert!(!p.reject());
        assert_eq!(p.next_index, Index(3));
        assert_eq!(p.match_index, Index(2));
    }
}
