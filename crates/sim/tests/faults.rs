use raft_core::{NodeId, Term};
use sim::{Faults, cluster::Cluster};

const MAX_ROUNDS: usize = 500;
const MAX_DELIVERIES: usize = 10_000;

fn run(cluster: &mut Cluster, seed: u64, n: usize) {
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

fn round(cluster: &mut Cluster, seed: u64) {
    run(cluster, seed, 1);
}

fn until_leader(cluster: &mut Cluster, seed: u64) -> (NodeId, Term) {
    for _ in 0..MAX_ROUNDS {
        round(cluster, seed);
        if let Some(&leader) = cluster.leaders().first() {
            return leader;
        }
    }
    panic!("no leader after {MAX_ROUNDS} rounds, seed {seed}");
}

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
fn elections_survive_delay() {
    for seed in 0..50 {
        let mut cluster = Cluster::with_faults(3, seed, delay_only());
        until_leader(&mut cluster, seed);
        run(&mut cluster, seed, 100);
    }
}

#[test]
fn elections_survive_message_loss() {
    for seed in 0..50 {
        let mut cluster = Cluster::with_faults(3, seed, lossy());
        until_leader(&mut cluster, seed);
        run(&mut cluster, seed, 100);
        assert!(cluster.stats().dropped > 0, "seed {seed}");
    }
}

#[test]
fn elections_survive_duplicate_messages() {
    for seed in 0..50 {
        let mut cluster = Cluster::with_faults(3, seed, duplicating());
        until_leader(&mut cluster, seed);
        run(&mut cluster, seed, 100);
        assert!(cluster.stats().duplicated > 0, "seed {seed}");
    }
}

#[test]
fn five_nodes_survive_all_faults_together() {
    for seed in 0..100 {
        let mut cluster = Cluster::with_faults(5, seed, everything());
        run(&mut cluster, seed, 300);
        let stats = cluster.stats();
        assert!(stats.dropped > 0 && stats.duplicated > 0, "seed {seed}");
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
fn same_seed_with_faults_gives_identical_runs() {
    let mut a = Cluster::with_faults(3, 42, everything());
    let mut b = Cluster::with_faults(3, 42, everything());
    for i in 0..200 {
        round(&mut a, 42);
        round(&mut b, 42);
        assert_eq!(a.leaders(), b.leaders(), "round {i}");
        assert_eq!(a.stats(), b.stats(), "round {i}");
    }
}

#[test]
fn different_seeds_give_different_fault_patterns() {
    let all: Vec<_> = (0..20)
        .map(|seed| {
            let mut cluster = Cluster::with_faults(3, seed, everything());
            run(&mut cluster, seed, 100);
            cluster.stats().clone()
        })
        .collect();
    assert!(all.iter().any(|s| s != &all[0]));
}
