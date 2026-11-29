use crate::{Entry, Envelope, HardState, Index};

#[derive(Debug, Default)]
pub struct Ready {
    pub hard_state: Option<HardState>,
    pub entries_from: Index,
    pub entries: Vec<Entry>,
    pub messages: Vec<Envelope>,
    pub committed_entries: Vec<Entry>,
}
