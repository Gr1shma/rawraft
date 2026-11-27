use crate::{Entry, Index, NodeId, Term};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Message {
    RequestVote(RequestVoteArgs),
    RequestVoteResults(RequestVoteResults),
    AppendEntries(AppendEntriesArgs),
    AppendEntriesResults(AppendEntriesResults),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Envelope {
    pub from: NodeId,
    pub to: NodeId,
    pub message: Message,
}

impl Message {
    pub fn term(&self) -> Term {
        match self {
            Message::RequestVote(m) => m.term,
            Message::RequestVoteResults(m) => m.term,
            Message::AppendEntries(m) => m.term,
            Message::AppendEntriesResults(m) => m.term,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RequestVoteArgs {
    pub term: Term,
    pub candidate_id: NodeId,
    pub last_log_index: Index,
    pub last_log_term: Term,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RequestVoteResults {
    pub term: Term,
    pub vote_granted: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AppendEntriesArgs {
    pub term: Term,
    pub leader_id: NodeId,
    pub prev_log_index: Index,
    pub prev_log_term: Term,
    pub entries: Vec<Entry>,
    pub leader_commit: Index,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AppendEntriesResults {
    pub term: Term,
    pub success: bool,
    pub match_index: Index,
}
