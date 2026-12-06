#![allow(dead_code)]

use raft_core::{NodeId, Term};
use sim::{Faults, cluster::Cluster};

pub const MAX_ROUNDS: usize = 500;
pub const MAX_DELIVERIES: usize = 10_000;

pub fn delay_only() -> Faults {
    Faults {
        min_delay: 0,
        max_delay: 5,
        ..Faults::default()
    }
}

pub fn lossy() -> Faults {
    Faults {
        drop_percent: 20,
        ..Faults::default()
    }
}

pub fn duplicating() -> Faults {
    Faults {
        duplicate_percent: 30,
        ..Faults::default()
    }
}

pub fn everything() -> Faults {
    Faults {
        min_delay: 0,
        max_delay: 5,
        drop_percent: 15,
        duplicate_percent: 15,
    }
}

pub fn run(cluster: &mut Cluster, seed: u64, n: usize) {
    for _ in 0..n {
        cluster.tick_all();
        let mut count = 0;
        while cluster.deliver_next() {
            count += 1;
            if count > MAX_DELIVERIES {
                panic!("message storm, seed {seed}");
            }
        }
    }
}

pub fn round(cluster: &mut Cluster, seed: u64) {
    run(cluster, seed, 1);
}

pub fn until_leader(cluster: &mut Cluster, seed: u64) -> (NodeId, Term) {
    for _ in 0..MAX_ROUNDS {
        round(cluster, seed);
        if let Some(&leader) = cluster.leaders().first() {
            return leader;
        }
    }
    panic!("no leader after {MAX_ROUNDS} rounds, seed {seed}");
}
