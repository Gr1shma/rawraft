mod common;

use common::{everything, run, until_leader};
use kv_engine::{Command as KvCommand, Engine, MemEngine, Response};
use raft_core::{Command as LogCommand, Entry, NodeId};
use sim::{Cluster, Rng};

fn engine_from(entries: &[Entry]) -> MemEngine {
    let mut engine = MemEngine::default();
    for entry in entries {
        match &entry.command {
            LogCommand::Noop => {}
            LogCommand::Data(bytes) => {
                let command = KvCommand::from_bytes(bytes).expect("a committed entry must decode");
                engine.apply(command);
            }
        }
    }
    engine
}

fn all_engines(cluster: &Cluster) -> Vec<(NodeId, MemEngine)> {
    cluster
        .ids()
        .into_iter()
        .map(|id| (id, engine_from(cluster.applied(id))))
        .collect()
}

fn set(key: &[u8], value: u8) -> KvCommand {
    KvCommand::Set {
        key: key.to_vec(),
        value: vec![value],
    }
}

fn get(engine: &mut MemEngine, key: &[u8]) -> Response {
    engine.apply(KvCommand::Get { key: key.to_vec() })
}

fn workload(rng: &mut Rng, n: u8) -> KvCommand {
    let key = vec![b'a' + rng.below(3) as u8];
    match rng.below(3) {
        0 => KvCommand::Set {
            key,
            value: vec![n],
        },
        1 => KvCommand::Delete { key },
        _ => KvCommand::Get { key },
    }
}

#[test]
fn perfect_network_all_nodes_reach_the_expected_kv_state() {
    for seed in 0..30 {
        let mut cluster = Cluster::new(3, seed);
        until_leader(&mut cluster, seed);
        let mut rng = Rng::new(seed);
        let mut expected = MemEngine::default();

        for n in 0..30u8 {
            let command = workload(&mut rng, n);
            let bytes = command.to_bytes();
            assert!(
                cluster.propose_to_leader(bytes).is_some(),
                "seed {seed}: proposal {n} found no leader"
            );
            expected.apply(command);
            run(&mut cluster, seed, 3);
        }
        run(&mut cluster, seed, 100);

        for (id, engine) in all_engines(&cluster) {
            assert_eq!(
                cluster.applied(id).len(),
                31,
                "seed {seed}: node {id} did not apply the no-op plus 30 commands"
            );
            assert_eq!(
                engine, expected,
                "seed {seed}: node {id} differs from applying the proposals in order"
            );
        }
    }
}

#[test]
fn engines_agree_with_the_longest_node_under_faults() {
    for size in [3, 5] {
        for seed in 0..50 {
            let mut cluster = Cluster::with_faults(size, seed, everything());
            let mut rng = Rng::new(seed);

            for round in 0..400u32 {
                run(&mut cluster, seed, 1);
                if round % 5 == 0 {
                    let command = workload(&mut rng, round as u8);
                    let _ = cluster.propose_to_leader(command.to_bytes());
                }
            }

            let ids = cluster.ids();
            let longest = ids
                .iter()
                .map(|&id| cluster.applied(id))
                .max_by_key(|applied| applied.len())
                .expect("cluster has nodes");
            assert!(longest.len() > 1, "seed {seed}: nothing was applied");

            for &id in &ids {
                let applied = cluster.applied(id);
                assert_eq!(
                    engine_from(applied),
                    engine_from(&longest[..applied.len()]),
                    "seed {seed}, size {size}: node {id} is not the longest node's state at the same point"
                );
            }
        }
    }
}

#[test]
fn a_deposed_leaders_uncommitted_writes_never_reach_any_engine() {
    for seed in 0..50 {
        let mut cluster = Cluster::new(3, seed);
        let (old_leader, old_term) = until_leader(&mut cluster, seed);
        let others: Vec<NodeId> = cluster
            .ids()
            .into_iter()
            .filter(|&id| id != old_leader)
            .collect();

        cluster
            .propose(old_leader, set(b"a", 1).to_bytes())
            .expect("the leader accepts a proposal");
        run(&mut cluster, seed, 20);

        cluster.partition(&[old_leader], &others);
        for v in 0..3u8 {
            let _ = cluster.propose(old_leader, set(b"z", v).to_bytes());
        }
        run(&mut cluster, seed, 100);

        assert!(
            cluster.stats().blocked > 0,
            "seed {seed}: no partition effect"
        );
        assert!(
            cluster
                .leaders()
                .iter()
                .any(|&(id, term)| others.contains(&id) && term > old_term),
            "seed {seed}: the majority side never elected a new leader"
        );

        cluster
            .propose_to_leader(set(b"b", 2).to_bytes())
            .expect("the new leader accepts a proposal");
        run(&mut cluster, seed, 20);
        cluster.heal();
        run(&mut cluster, seed, 150);

        let engines = all_engines(&cluster);
        let first = &engines[0].1;
        for (id, engine) in &engines {
            assert_eq!(engine, first, "seed {seed}: node {id} state differs");
        }
        let mut engine = engines[0].1.clone_state();
        assert_eq!(
            get(&mut engine, b"a"),
            Response::Value(Some(vec![1])),
            "seed {seed}"
        );
        assert_eq!(
            get(&mut engine, b"b"),
            Response::Value(Some(vec![2])),
            "seed {seed}"
        );
        assert_eq!(get(&mut engine, b"z"), Response::Value(None), "seed {seed}");
    }
}
