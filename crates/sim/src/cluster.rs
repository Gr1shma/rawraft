use std::{collections::BTreeMap, mem::take};

use raft_core::{Config, Entry, Index, Log, NodeId, NotLeader, Raft, Role, Term};

use crate::{ElectionSafety, Faults, LogSafety, Network, Stats, check_applied, rng::Rng};

#[derive(Debug)]
pub struct Cluster {
    nodes: BTreeMap<NodeId, Raft>,
    applied: BTreeMap<NodeId, Vec<Entry>>,
    network: Network,
    checker: ElectionSafety,
    log_checker: LogSafety,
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
            log_checker: LogSafety::default(),
            seed,
            applied: ids.iter().map(|&id| (id, Vec::new())).collect(),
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

        let views: Vec<(NodeId, Index, &Log)> = self
            .nodes
            .iter()
            .map(|(&id, node)| (id, node.commit_index(), node.log()))
            .collect();
        if let Err(violation) = self.log_checker.observe(&views) {
            panic!(
                "log safety violated, seed {seed}: {violation:?}",
                seed = self.seed
            );
        }

        if let Err(violation) = check_applied(&self.applied) {
            panic!(
                "state machine safety violated, seed {seed}: {violation:?}",
                seed = self.seed
            );
        }
    }

    pub fn propose(&mut self, id: NodeId, data: Vec<u8>) -> Result<Index, NotLeader> {
        let result = self
            .nodes
            .get_mut(&id)
            .expect("propose: unknown node")
            .propose(data);
        self.flush(id);
        self.check_safety();
        result
    }

    pub fn propose_to_leader(&mut self, data: Vec<u8>) -> Option<(NodeId, Index)> {
        let mut best: Option<(NodeId, Term)> = None;
        for (id, term) in self.leaders() {
            let better = match best {
                None => true,
                Some((best_id, best_term)) => {
                    term > best_term || (term == best_term && id < best_id)
                }
            };
            if better {
                best = Some((id, term));
            }
        }
        let (id, _) = best?;
        let index = self.propose(id, data).ok()?;
        Some((id, index))
    }

    pub fn node(&self, id: NodeId) -> &Raft {
        self.nodes.get(&id).expect("node: unknown node")
    }

    pub fn ids(&self) -> Vec<NodeId> {
        self.nodes.keys().copied().collect()
    }

    fn flush(&mut self, id: NodeId) {
        let node = self.nodes.get_mut(&id).expect("flush: unknown node");
        let mut rd = node.ready();
        self.applied
            .get_mut(&id)
            .expect("flush: no applied list for node")
            .extend_from_slice(&rd.committed_entries);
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

    pub fn applied(&self, id: NodeId) -> &[Entry] {
        &self.applied[&id]
    }
}
