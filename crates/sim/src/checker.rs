use std::collections::BTreeMap;

use raft_core::{NodeId, Term};

#[derive(Debug, Default)]
pub struct ElectionSafety {
    leaders: BTreeMap<Term, NodeId>,
}

#[derive(Debug, PartialEq, Eq)]
pub struct Violation {
    pub term: Term,
    pub first: NodeId,
    pub second: NodeId,
}

impl ElectionSafety {
    pub fn observe(&mut self, term: Term, leader: NodeId) -> Result<(), Violation> {
        let first = *self.leaders.entry(term).or_insert(leader);
        if first == leader {
            Ok(())
        } else {
            Err(Violation {
                term,
                first,
                second: leader,
            })
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn same_leader_reported_twice_is_ok() {
        let mut c = ElectionSafety::default();
        assert_eq!(c.observe(Term(1), 1), Ok(()));
        assert_eq!(c.observe(Term(1), 1), Ok(()));
    }

    #[test]
    fn two_leaders_in_one_term_is_a_violation() {
        let mut c = ElectionSafety::default();
        c.observe(Term(1), 1).unwrap();
        assert_eq!(
            c.observe(Term(1), 2),
            Err(Violation {
                term: Term(1),
                first: 1,
                second: 2
            })
        );
    }

    #[test]
    fn different_leaders_in_different_terms_are_ok() {
        let mut c = ElectionSafety::default();
        assert_eq!(c.observe(Term(1), 1), Ok(()));
        assert_eq!(c.observe(Term(2), 2), Ok(()));
    }

    #[test]
    fn first_report_for_a_term_is_accepted() {
        let mut c = ElectionSafety::default();
        assert_eq!(c.observe(Term(5), 3), Ok(()));
    }

    #[test]
    fn violation_does_not_overwrite_the_first_leader() {
        let mut c = ElectionSafety::default();
        c.observe(Term(1), 1).unwrap();
        let _ = c.observe(Term(1), 2);
        assert_eq!(
            c.observe(Term(1), 3),
            Err(Violation {
                term: Term(1),
                first: 1,
                second: 3
            })
        );
    }
}
