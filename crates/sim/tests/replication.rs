mod common;

use common::{everything, round, run, until_leader};
use raft_core::{Command, Index, NodeId};
use sim::cluster::Cluster;

#[test]
fn perfect_network_all_nodes_end_with_the_same_log() {
    for seed in 0..30 {
        let mut cluster = Cluster::new(3, seed);
        until_leader(&mut cluster, seed);

        for k in 0..10u8 {
            assert!(
                cluster.propose_to_leader(vec![k]).is_some(),
                "seed {seed}: proposal {k} found no leader"
            );
            run(&mut cluster, seed, 3);
        }
        run(&mut cluster, seed, 100);

        let ids = cluster.ids();
        let reference = cluster.node(ids[0]).log().entries_from(Index(1)).to_vec();
        assert_eq!(
            reference.len(),
            11,
            "seed {seed}: expected the noop plus 10 proposals"
        );
        for &id in &ids {
            let log = cluster.node(id).log();
            assert_eq!(
                log.entries_from(Index(1)),
                reference.as_slice(),
                "seed {seed}: node {id} log differs"
            );
            assert_eq!(
                cluster.node(id).commit_index(),
                log.last_log_index(),
                "seed {seed}: node {id} commit index does not cover its log"
            );
            assert_eq!(
                cluster.applied(id),
                log.entries_from(Index(1)),
                "seed {seed}: node {id} applied sequence differs from its log"
            );
        }
    }
}

#[test]
fn proposals_under_faults_never_violate_safety() {
    for size in [3, 5] {
        for seed in 0..100 {
            let mut cluster = Cluster::with_faults(size, seed, everything());
            let mut payload = 0u8;
            for round_index in 0..400 {
                if round_index % 5 == 0 {
                    let _ = cluster.propose_to_leader(vec![payload]);
                    payload = payload.wrapping_add(1);
                }
                round(&mut cluster, seed);
            }

            assert!(
                cluster.stats().dropped > 0,
                "size {size}, seed {seed}: nothing was dropped"
            );
            assert!(
                cluster
                    .ids()
                    .iter()
                    .any(|&id| cluster.applied(id).len() > 1),
                "seed {seed}: nothing was applied, so the applied-sequence check proved nothing"
            );

            let highest = cluster
                .ids()
                .into_iter()
                .map(|id| cluster.node(id).commit_index().0)
                .max()
                .unwrap_or(0);
            assert!(
                highest > 1,
                "size {size}, seed {seed}: highest commit index was {highest}"
            );
        }
    }
}

#[test]
fn old_leaders_uncommitted_entries_are_replaced_after_a_partition() {
    for seed in 0..50 {
        let mut cluster = Cluster::new(3, seed);
        let (old_leader, old_term) = until_leader(&mut cluster, seed);
        let others: Vec<NodeId> = cluster
            .ids()
            .into_iter()
            .filter(|&id| id != old_leader)
            .collect();

        run(&mut cluster, seed, 20);
        let committed = cluster.node(old_leader).commit_index();

        cluster.partition(&[old_leader], &others);
        for k in 0..3u8 {
            assert!(
                cluster.propose(old_leader, vec![200 + k]).is_ok(),
                "seed {seed}: the old leader rejected proposal {k}"
            );
        }
        run(&mut cluster, seed, 100);

        assert!(
            cluster.stats().blocked > 0,
            "seed {seed}: nothing was blocked"
        );
        let replaced = cluster
            .leaders()
            .iter()
            .any(|&(id, term)| others.contains(&id) && term > old_term);
        assert!(
            replaced,
            "seed {seed}: the majority side never elected a new leader"
        );
        assert_eq!(
            cluster.node(old_leader).commit_index(),
            committed,
            "seed {seed}: the old leader's commit index advanced while partitioned"
        );

        cluster.heal();
        run(&mut cluster, seed, 150);

        let ids = cluster.ids();
        let reference = cluster.node(ids[0]).log().entries_from(Index(1)).to_vec();
        let commit = cluster.node(ids[0]).commit_index();
        let uncommitted = [vec![200u8], vec![201], vec![202]];
        for &id in &ids {
            let node = cluster.node(id);
            assert_eq!(
                node.log().entries_from(Index(1)),
                reference.as_slice(),
                "seed {seed}: node {id} log differs after healing"
            );
            assert_eq!(
                node.commit_index(),
                commit,
                "seed {seed}: node {id} commit index differs after healing"
            );
            for entry in node.log().entries_from(Index(1)) {
                if let Command::Data(data) = &entry.command {
                    assert!(
                        !uncommitted.contains(data),
                        "seed {seed}: node {id} still contains uncommitted payload {data:?}"
                    );
                }
            }
        }
    }
}
