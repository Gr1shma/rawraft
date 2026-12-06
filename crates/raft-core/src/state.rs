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
    fn acknowledge_keeps_the_highest_clamped_match_index() {
        // (name, last_log_index, reports applied in order, want match, want next)
        type Case<'a> = (&'a str, u64, &'a [(u64, u64)], u64, u64);
        let cases: &[Case] = &[
            ("in order", 10, &[(6, 10)], 6, 7),
            (
                "out of order never lowers match",
                10,
                &[(6, 10), (4, 10)],
                6,
                7,
            ),
            (
                "reported above last_log_index is clamped",
                3,
                &[(99, 3)],
                3,
                4,
            ),
        ];

        for &(name, last, reports, want_match, want_next) in cases {
            let mut p = Progress::new(Index(last));
            for &(reported, last_log_index) in reports {
                p.acknowledge(Index(reported), Index(last_log_index));
            }
            assert_eq!(p.match_index, Index(want_match), "case {name}: match");
            assert_eq!(p.next_index, Index(want_next), "case {name}: next");
        }
    }

    #[test]
    fn reject_steps_next_index_back_only_above_match_plus_one() {
        // (name, next_index, match_index, want stepped, want next)
        let cases: &[(&str, u64, u64, bool, u64)] = &[
            ("next is above match + 1", 5, 2, true, 4),
            ("next is match + 1", 3, 2, false, 3),
        ];

        for &(name, next, matched, want_rejected, want_next) in cases {
            let mut p = Progress {
                next_index: Index(next),
                match_index: Index(matched),
            };
            assert_eq!(p.reject(), want_rejected, "case {name}: reject");
            assert_eq!(p.next_index, Index(want_next), "case {name}: next");
            assert_eq!(p.match_index, Index(matched), "case {name}: match");
        }
    }
}
