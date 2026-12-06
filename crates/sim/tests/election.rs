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
fn every_size_elects_exactly_one_stable_leader() {
    // (cluster size, number of seeds)
    let cases: &[(usize, u64)] = &[(1, 20), (3, 50), (4, 20), (5, 20)];

    for &(size, seeds) in cases {
        for seed in 0..seeds {
            let mut cluster = Cluster::new(size, seed);
            let leader = elect(&mut cluster, seed);
            if size == 1 {
                assert_eq!(leader, (1, Term(1)), "size {size}, seed {seed}");
            }
            for _ in 0..100 {
                round(&mut cluster, seed);
                assert_eq!(cluster.leaders(), vec![leader], "size {size}, seed {seed}");
            }
        }
    }
}

#[test]
fn seeds_determine_the_election() {
    // The same seed gives the same leader and term at every round.
    let mut a = Cluster::new(3, 42);
    let mut b = Cluster::new(3, 42);
    for i in 0..100 {
        round(&mut a, 42);
        round(&mut b, 42);
        assert_eq!(a.leaders(), b.leaders(), "same seed, round {i}");
    }
    assert_eq!(a.leaders().len(), 1, "same seed settles on one leader");

    // Different seeds do not all elect the same leader.
    let mut leaders = std::collections::BTreeSet::new();
    for seed in 0..50 {
        let mut cluster = Cluster::new(3, seed);
        leaders.insert(elect(&mut cluster, seed));
    }
    assert!(leaders.len() > 1, "different seeds diverge");
}
