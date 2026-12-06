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
    fn consistent_reports_are_ok() {
        // (name, observations in order)
        let cases: &[(&str, &[(u64, NodeId)])] = &[
            ("the same leader reported twice", &[(1, 1), (1, 1)]),
            ("different leaders in different terms", &[(1, 1), (2, 2)]),
            ("the first report for a term", &[(5, 3)]),
        ];

        for &(name, observations) in cases {
            let mut c = ElectionSafety::default();
            for &(term, leader) in observations {
                assert_eq!(c.observe(Term(term), leader), Ok(()), "case {name}");
            }
        }
    }

    #[test]
    fn a_second_leader_in_a_term_is_a_violation_against_the_first() {
        let mut c = ElectionSafety::default();
        c.observe(Term(1), 1).unwrap();
        assert_eq!(
            c.observe(Term(1), 2),
            Err(Violation {
                term: Term(1),
                first: 1,
                second: 2
            }),
            "second leader"
        );

        // The violation does not overwrite the first leader.
        let _ = c.observe(Term(1), 2);
        assert_eq!(
            c.observe(Term(1), 3),
            Err(Violation {
                term: Term(1),
                first: 1,
                second: 3
            }),
            "first leader is kept"
        );
    }
}
