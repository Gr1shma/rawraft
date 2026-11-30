use std::collections::{BTreeMap, VecDeque};

use raft_core::{Config, Envelope, NodeId, Raft, Role, Term};

use crate::{ElectionSafety, rng::Rng};

#[derive(Debug)]
pub struct Cluster {
    nodes: BTreeMap<NodeId, Raft>,
    in_flight: VecDeque<Envelope>,
    checker: ElectionSafety,
    seed: u64,
}

impl Cluster {
    pub fn new(size: usize, seed: u64) -> Self {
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
            in_flight: VecDeque::new(),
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
        self.in_flight.extend(std::mem::take(&mut rd.messages));
        node.advance(&rd);
    }

    pub fn tick_all(&mut self) {
        let ids: Vec<NodeId> = self.nodes.keys().copied().collect();
        for id in ids {
            self.nodes.get_mut(&id).expect("tick: unknown node").tick();
            self.flush(id);
        }
        self.check_safety();
    }

    pub fn deliver_next(&mut self) -> bool {
        let Some(envelope) = self.in_flight.pop_front() else {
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
}
