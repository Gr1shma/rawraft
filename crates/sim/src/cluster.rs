use std::{collections::BTreeMap, mem::take};

use raft_core::{Config, NodeId, Raft, Role, Term};

use crate::{ElectionSafety, Faults, Network, Stats, rng::Rng};

#[derive(Debug)]
pub struct Cluster {
    nodes: BTreeMap<NodeId, Raft>,
    network: Network,
    checker: ElectionSafety,
    seed: u64,
}

impl Cluster {
    pub fn new(size: usize, seed: u64) -> Self {
        Self::with_faults(size, seed, Faults::default())
    }

    pub fn with_faults(size: usize, seed: u64, faults: Faults) -> Self {
        assert!(size > 0, "cluster needs at least one node");
        let mut rng = Rng::new(seed);
        let ids: Vec<NodeId> = (1..=size as u64).collect();
        let nodes = ids
            .iter()
            .map(|&id| {
                let config = Config {
                    id,
                    peers: ids.iter().copied().filter(|&peer| peer != id).collect(),
                    min_election_tick: 10,
                    max_election_tick: 20,
                    heartbeat_tick: 3,
                    seed: rng.next_u64(),
                };
                let raft = Raft::new(config).expect("the simulator only builds valid configs");
                (id, raft)
            })
            .collect();

        Self {
            nodes,
            network: Network::new(rng, faults),
            checker: ElectionSafety::default(),
            seed,
        }
    }

    pub fn leaders(&self) -> Vec<(NodeId, Term)> {
        self.nodes
            .iter()
            .filter(|(_, node)| matches!(node.role(), Role::Leader { .. }))
            .map(|(&id, node)| (id, node.current_term()))
            .collect()
    }

    fn check_safety(&mut self) {
        for (id, term) in self.leaders() {
            if let Err(violation) = self.checker.observe(term, id) {
                panic!(
                    "election safety violated, seed {seed}: {violation:?}",
                    seed = self.seed
                );
            }
        }
    }

    fn flush(&mut self, id: NodeId) {
        let node = self.nodes.get_mut(&id).expect("flush: unknown node");
        let mut rd = node.ready();
        for envelope in take(&mut rd.messages) {
            self.network.send(envelope);
        }
        node.advance(&rd);
    }

    pub fn tick_all(&mut self) {
        self.network.tick();
        let ids: Vec<NodeId> = self.nodes.keys().copied().collect();
        for id in ids {
            self.nodes.get_mut(&id).expect("tick: unknown node").tick();
            self.flush(id);
        }
        self.check_safety();
    }

    pub fn deliver_next(&mut self) -> bool {
        let Some(envelope) = self.network.next_due() else {
            return false;
        };
        let to = envelope.to;
        self.nodes
            .get_mut(&to)
            .expect("deliver: unknown node")
            .step(envelope.from, envelope.message);
        self.flush(to);
        self.check_safety();
        true
    }

    pub fn partition(&mut self, a: &[NodeId], b: &[NodeId]) {
        self.network.partition(a, b);
    }

    pub fn heal(&mut self) {
        self.network.heal();
    }

    pub fn stats(&self) -> &Stats {
        self.network.stats()
    }

    pub fn pending_len(&self) -> usize {
        self.network.pending_len()
    }
}
