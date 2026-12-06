mod common;

use common::{MAX_ROUNDS, round};
use raft_core::{NodeId, Term};
use sim::cluster::Cluster;

// Like common::until_leader, but requires the cluster to settle on exactly one leader.
fn elect(cluster: &mut Cluster, seed: u64) -> (NodeId, Term) {
    for _ in 0..MAX_ROUNDS {
        round(cluster, seed);
        if cluster.leaders().len() == 1 {
            return cluster.leaders()[0];
        }
    }
    panic!("no leader after {MAX_ROUNDS} rounds, seed {seed}");
}

#[test]
fn three_nodes_elect_exactly_one_leader() {
    for seed in 0..50 {
        let mut cluster = Cluster::new(3, seed);
        let leader = elect(&mut cluster, seed);
        for _ in 0..100 {
            round(&mut cluster, seed);
            assert_eq!(cluster.leaders(), vec![leader], "seed {seed}");
        }
    }
}

#[test]
fn five_nodes_elect_exactly_one_leader() {
    for seed in 0..20 {
        let mut cluster = Cluster::new(5, seed);
        let leader = elect(&mut cluster, seed);
        for _ in 0..100 {
            round(&mut cluster, seed);
            assert_eq!(cluster.leaders(), vec![leader], "seed {seed}");
        }
    }
}

#[test]
fn four_nodes_elect_exactly_one_leader() {
    for seed in 0..20 {
        let mut cluster = Cluster::new(4, seed);
        let leader = elect(&mut cluster, seed);
        for _ in 0..100 {
            round(&mut cluster, seed);
            assert_eq!(cluster.leaders(), vec![leader], "seed {seed}");
        }
    }
}

#[test]
fn single_node_elects_itself() {
    for seed in 0..20 {
        let mut cluster = Cluster::new(1, seed);
        let leader = elect(&mut cluster, seed);
        assert_eq!(leader, (1, Term(1)), "seed {seed}");
    }
}

#[test]
fn same_seed_gives_same_leader_and_term() {
    let mut a = Cluster::new(3, 42);
    let mut b = Cluster::new(3, 42);
    for i in 0..100 {
        round(&mut a, 42);
        round(&mut b, 42);
        assert_eq!(a.leaders(), b.leaders(), "round {i}");
    }
    assert_eq!(a.leaders().len(), 1);
}

#[test]
fn different_seeds_do_not_all_elect_the_same_leader() {
    let mut leaders = std::collections::BTreeSet::new();
    for seed in 0..50 {
        let mut cluster = Cluster::new(3, seed);
        leaders.insert(elect(&mut cluster, seed));
    }
    assert!(leaders.len() > 1);
}
