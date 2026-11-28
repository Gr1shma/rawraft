use std::collections::{BTreeMap, BTreeSet};

use crate::{Index, Log, NodeId, Term};

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub enum Role {
    #[default]
    Follower,
    Candidate {
        votes_received: BTreeSet<NodeId>,
    },
    Leader {
        next_index: BTreeMap<NodeId, Index>,
        match_index: BTreeMap<NodeId, Index>,
    },
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct HardState {
    pub current_term: Term,
    pub voted_for: Option<NodeId>,
}

#[derive(Debug, Default)]
pub struct PersistentState {
    pub hard_state: HardState,
    pub log: Log,
}

#[derive(Debug, Default)]
pub struct VolatileState {
    pub commit_index: Index,
    pub last_applied: Index,
    pub role: Role,
    pub leader_id: Option<NodeId>,
}
