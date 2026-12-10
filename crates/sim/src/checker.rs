use std::collections::BTreeMap;

use raft_core::{Entry, Index, Log, NodeId, Term};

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

#[derive(Debug, PartialEq, Eq)]
pub struct ApplyViolation {
    pub node: NodeId,
    pub position: usize,
    pub found: Entry,
    pub expected: Entry,
}

pub fn check_applied(applied: &BTreeMap<NodeId, Vec<Entry>>) -> Result<(), ApplyViolation> {
    let Some(longest) = applied.values().max_by_key(|seq| seq.len()) else {
        return Ok(());
    };
    for (&node, seq) in applied {
        for (position, entry) in seq.iter().enumerate() {
            if entry != &longest[position] {
                return Err(ApplyViolation {
                    node,
                    position,
                    found: entry.clone(),
                    expected: longest[position].clone(),
                });
            }
        }
    }
    Ok(())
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

#[derive(Debug, Default)]
pub struct LogSafety {
    committed: BTreeMap<Index, Entry>,
    last_commit: BTreeMap<NodeId, Index>,
}

#[derive(Debug, PartialEq, Eq)]
pub enum LogViolation {
    LogMatching {
        a: NodeId,
        b: NodeId,
        index: Index,
    },
    CommittedChanged {
        node: NodeId,
        index: Index,
        recorded: Entry,
        found: Entry,
    },
    CommitWentBack {
        node: NodeId,
        was: Index,
        now: Index,
    },
    CommitBeyondLog {
        node: NodeId,
        commit: Index,
        last: Index,
    },
}

impl LogSafety {
    pub fn observe(&mut self, nodes: &[(NodeId, Index, &Log)]) -> Result<(), LogViolation> {
        Self::check_log_matching(nodes)?;
        self.check_commit_safety(nodes)
    }

    fn check_log_matching(nodes: &[(NodeId, Index, &Log)]) -> Result<(), LogViolation> {
        for (x, &(a_id, _, a)) in nodes.iter().enumerate() {
            for &(b_id, _, b) in &nodes[x + 1..] {
                let shared = a.last_log_index().0.min(b.last_log_index().0);
                let common = (1..=shared)
                    .rev()
                    .find(|&i| a.term_at(Index(i)) == b.term_at(Index(i)));
                if let Some(common) = common {
                    for j in 1..=common {
                        if a.entry_at(Index(j)) != b.entry_at(Index(j)) {
                            return Err(LogViolation::LogMatching {
                                a: a_id,
                                b: b_id,
                                index: Index(j),
                            });
                        }
                    }
                }
            }
        }
        Ok(())
    }

    fn check_commit_safety(&mut self, nodes: &[(NodeId, Index, &Log)]) -> Result<(), LogViolation> {
        for &(id, commit, log) in nodes {
            let last = log.last_log_index();
            if commit > last {
                return Err(LogViolation::CommitBeyondLog {
                    node: id,
                    commit,
                    last,
                });
            }
            if let Some(&was) = self.last_commit.get(&id)
                && commit < was
            {
                return Err(LogViolation::CommitWentBack {
                    node: id,
                    was,
                    now: commit,
                });
            }
            self.last_commit.insert(id, commit);

            for i in 1..=commit.0 {
                let index = Index(i);
                let entry = log.entry_at(index).expect("commit is within the log");
                if let Some(recorded) = self.committed.get(&index) {
                    if recorded != entry {
                        return Err(LogViolation::CommittedChanged {
                            node: id,
                            index,
                            recorded: recorded.clone(),
                            found: entry.clone(),
                        });
                    }
                } else {
                    self.committed.insert(index, entry.clone());
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use raft_core::Command;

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

    fn entry(term: u64, byte: u8) -> Entry {
        Entry {
            term: Term(term),
            command: Command::Data(vec![byte]),
        }
    }

    fn log(entries: &[(u64, u8)]) -> Log {
        let mut log = Log::new();
        for &(term, byte) in entries {
            log.append(entry(term, byte));
        }
        log
    }

    #[test]
    fn consistent_logs_and_commits_are_ok() {
        // (name, node a entries, node b entries, commit index reported by both)
        type Case<'a> = (&'a str, &'a [(u64, u8)], &'a [(u64, u8)], u64);
        let cases: &[Case] = &[
            (
                "identical logs",
                &[(1, 1), (1, 1), (2, 2)],
                &[(1, 1), (1, 1), (2, 2)],
                3,
            ),
            ("identical empty logs", &[], &[], 0),
            (
                "legal divergence with different terms after the shared entry",
                &[(1, 1), (1, 1), (2, 2)],
                &[(1, 1), (3, 3), (3, 3)],
                1,
            ),
        ];

        for &(name, a_entries, b_entries, commit) in cases {
            let a = log(a_entries);
            let b = log(b_entries);
            let mut safety = LogSafety::default();
            assert_eq!(
                safety.observe(&[(1, Index(commit), &a), (2, Index(commit), &b)]),
                Ok(()),
                "case {name}"
            );
        }
    }

    #[test]
    fn log_matching_violations_are_reported() {
        // (name, node a entries, node b entries, want index)
        type Case<'a> = (&'a str, &'a [(u64, u8)], &'a [(u64, u8)], u64);
        let cases: &[Case] = &[
            (
                "term 2 sits at index 3 in both but index 2 differs",
                &[(1, 1), (1, 1), (2, 2)],
                &[(1, 1), (2, 2), (2, 2)],
                2,
            ),
            (
                "the same index and term but different command bytes",
                &[(1, 1), (1, 2)],
                &[(1, 1), (1, 3)],
                2,
            ),
        ];

        for &(name, a_entries, b_entries, want_index) in cases {
            let a = log(a_entries);
            let b = log(b_entries);
            let mut safety = LogSafety::default();
            assert_eq!(
                safety.observe(&[(1, Index(0), &a), (2, Index(0), &b)]),
                Err(LogViolation::LogMatching {
                    a: 1,
                    b: 2,
                    index: Index(want_index),
                }),
                "case {name}"
            );
        }
    }

    #[test]
    fn a_committed_entry_that_later_changes_is_a_violation() {
        // (name, node that later reports a different entry)
        let cases: &[(&str, NodeId)] = &[("the same node", 1), ("another node", 2)];

        for &(name, node) in cases {
            let first = log(&[(1, 1), (1, 2)]);
            let mut safety = LogSafety::default();
            assert_eq!(
                safety.observe(&[(1, Index(2), &first)]),
                Ok(()),
                "case {name}: first observation"
            );

            let changed = log(&[(1, 1), (1, 9)]);
            assert_eq!(
                safety.observe(&[(node, Index(2), &changed)]),
                Err(LogViolation::CommittedChanged {
                    node,
                    index: Index(2),
                    recorded: entry(1, 2),
                    found: entry(1, 9),
                }),
                "case {name}: the committed entry changed"
            );
        }
    }

    #[test]
    fn a_commit_index_that_goes_down_is_a_violation() {
        let entries = log(&[(1, 1), (1, 2)]);
        let mut safety = LogSafety::default();
        assert_eq!(
            safety.observe(&[(1, Index(2), &entries)]),
            Ok(()),
            "first observation"
        );
        assert_eq!(
            safety.observe(&[(1, Index(1), &entries)]),
            Err(LogViolation::CommitWentBack {
                node: 1,
                was: Index(2),
                now: Index(1),
            }),
            "commit went back"
        );
    }

    #[test]
    fn a_commit_index_beyond_the_log_is_a_violation() {
        let entries = log(&[(1, 1)]);
        let mut safety = LogSafety::default();
        assert_eq!(
            safety.observe(&[(1, Index(5), &entries)]),
            Err(LogViolation::CommitBeyondLog {
                node: 1,
                commit: Index(5),
                last: Index(1),
            }),
            "commit beyond the log"
        );
    }

    #[test]
    fn new_commits_are_learned_across_observations() {
        let entries = log(&[(1, 1), (1, 1)]);
        let mut safety = LogSafety::default();
        assert_eq!(
            safety.observe(&[(1, Index(1), &entries)]),
            Ok(()),
            "first commit"
        );
        assert_eq!(
            safety.observe(&[(1, Index(2), &entries)]),
            Ok(()),
            "commit advanced"
        );
    }

    fn seqs(nodes: &[(NodeId, Vec<Entry>)]) -> BTreeMap<NodeId, Vec<Entry>> {
        nodes.iter().cloned().collect()
    }

    #[test]
    fn consistent_applied_sequences_are_accepted() {
        let (a, b, c) = (entry(1, 1), entry(1, 2), entry(2, 3));
        let cases = [
            ("no nodes", seqs(&[])),
            ("all empty", seqs(&[(1, vec![]), (2, vec![])])),
            (
                "identical",
                seqs(&[
                    (1, vec![a.clone(), b.clone()]),
                    (2, vec![a.clone(), b.clone()]),
                ]),
            ),
            (
                "shorter prefix and an empty node",
                seqs(&[
                    (1, vec![a.clone(), b.clone(), c.clone()]),
                    (2, vec![a.clone()]),
                    (3, vec![]),
                ]),
            ),
        ];
        for (name, applied) in cases {
            assert_eq!(check_applied(&applied), Ok(()), "case {name}");
        }
    }

    #[test]
    fn a_different_entry_at_the_same_position_is_a_violation() {
        let (a, b, c) = (entry(1, 1), entry(1, 2), entry(2, 3));
        let applied = seqs(&[
            (1, vec![a.clone(), b.clone(), c.clone()]),
            (2, vec![a, c.clone()]),
        ]);
        assert_eq!(
            check_applied(&applied),
            Err(ApplyViolation {
                node: 2,
                position: 1,
                found: c,
                expected: b
            })
        );
    }

    #[test]
    fn a_duplicated_entry_is_a_violation() {
        let (a, b, c) = (entry(1, 1), entry(1, 2), entry(2, 3));
        let applied = seqs(&[
            (1, vec![a.clone(), b.clone(), c]),
            (2, vec![a.clone(), a.clone()]),
        ]);
        assert_eq!(
            check_applied(&applied),
            Err(ApplyViolation {
                node: 2,
                position: 1,
                found: a,
                expected: b
            })
        );
    }

    #[test]
    fn equal_length_sequences_that_differ_are_a_violation() {
        let applied = seqs(&[(1, vec![entry(1, 1)]), (2, vec![entry(1, 2)])]);
        assert!(check_applied(&applied).is_err());
    }
}
