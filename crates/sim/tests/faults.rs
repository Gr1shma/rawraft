mod common;

use common::{round, run, until_leader};
use raft_core::NodeId;
use sim::{Faults, cluster::Cluster};

fn delay_only() -> Faults {
    Faults {
        min_delay: 0,
        max_delay: 5,
        ..Faults::default()
    }
}

fn lossy() -> Faults {
    Faults {
        drop_percent: 20,
        ..Faults::default()
    }
}

fn duplicating() -> Faults {
    Faults {
        duplicate_percent: 30,
        ..Faults::default()
    }
}

fn everything() -> Faults {
    Faults {
        min_delay: 0,
        max_delay: 5,
        drop_percent: 15,
        duplicate_percent: 15,
    }
}

#[test]
fn elections_survive_each_fault_mode() {
    struct Case {
        name: &'static str,
        size: usize,
        seeds: u64,
        rounds: usize,
        faults: Faults,
        wait_for_leader: bool,
        want_dropped: bool,
        want_duplicated: bool,
    }

    let cases: &[Case] = &[
        Case {
            name: "delay",
            size: 3,
            seeds: 50,
            rounds: 100,
            faults: delay_only(),
            wait_for_leader: true,
            want_dropped: false,
            want_duplicated: false,
        },
        Case {
            name: "message loss",
            size: 3,
            seeds: 50,
            rounds: 100,
            faults: lossy(),
            wait_for_leader: true,
            want_dropped: true,
            want_duplicated: false,
        },
        Case {
            name: "duplicate messages",
            size: 3,
            seeds: 50,
            rounds: 100,
            faults: duplicating(),
            wait_for_leader: true,
            want_dropped: false,
            want_duplicated: true,
        },
        Case {
            name: "all faults, five nodes",
            size: 5,
            seeds: 100,
            rounds: 300,
            faults: everything(),
            wait_for_leader: false,
            want_dropped: true,
            want_duplicated: true,
        },
    ];

    for case in cases {
        for seed in 0..case.seeds {
            let mut cluster = Cluster::with_faults(case.size, seed, case.faults.clone());
            if case.wait_for_leader {
                until_leader(&mut cluster, seed);
            }
            run(&mut cluster, seed, case.rounds);

            let stats = cluster.stats();
            if case.want_dropped {
                assert!(
                    stats.dropped > 0,
                    "case {}: seed {seed} dropped nothing",
                    case.name
                );
            }
            if case.want_duplicated {
                assert!(
                    stats.duplicated > 0,
                    "case {}: seed {seed} duplicated nothing",
                    case.name
                );
            }
        }
    }
}

#[test]
fn partitioned_leader_is_replaced_and_cluster_recovers() {
    for seed in 0..50 {
        let mut cluster = Cluster::new(3, seed);
        let (old_leader, old_term) = until_leader(&mut cluster, seed);
        let others: Vec<NodeId> = [1, 2, 3]
            .into_iter()
            .filter(|&id| id != old_leader)
            .collect();

        cluster.partition(&[old_leader], &others);
        run(&mut cluster, seed, 100);

        assert!(cluster.stats().blocked > 0, "seed {seed}");
        let replaced = cluster
            .leaders()
            .iter()
            .any(|&(id, term)| others.contains(&id) && term > old_term);
        assert!(
            replaced,
            "seed {seed}: majority side never elected a new leader"
        );

        cluster.heal();
        run(&mut cluster, seed, 100);

        let leaders = cluster.leaders();
        assert_eq!(leaders.len(), 1, "seed {seed}: {leaders:?}");
        assert_ne!(leaders[0].0, old_leader, "seed {seed}");
    }
}

#[test]
fn seeds_determine_the_fault_patterns() {
    // The same seed with faults gives identical runs.
    let mut a = Cluster::with_faults(3, 42, everything());
    let mut b = Cluster::with_faults(3, 42, everything());
    for i in 0..200 {
        round(&mut a, 42);
        round(&mut b, 42);
        assert_eq!(a.leaders(), b.leaders(), "same seed, round {i}: leaders");
        assert_eq!(a.stats(), b.stats(), "same seed, round {i}: stats");
    }

    // Different seeds give different fault patterns.
    let all: Vec<_> = (0..20)
        .map(|seed| {
            let mut cluster = Cluster::with_faults(3, seed, everything());
            run(&mut cluster, seed, 100);
            cluster.stats().clone()
        })
        .collect();
    assert!(all.iter().any(|s| s != &all[0]), "different seeds diverge");
}

#[test]
fn message_accounting_holds_in_a_cluster() {
    for seed in 0..30 {
        let mut cluster = Cluster::with_faults(3, seed, everything());
        run(&mut cluster, seed, 200);

        let stats = cluster.stats();
        assert!(stats.dropped > 0, "seed {seed}");
        assert_eq!(
            stats.sent + stats.duplicated,
            stats.delivered + stats.dropped + stats.blocked + cluster.pending_len() as u64,
            "seed {seed}"
        );
    }
}
