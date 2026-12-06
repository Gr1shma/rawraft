use crate::{Entry, Index, Term};

#[derive(Debug)]
pub struct Log {
    entries: Vec<Entry>,
    unstable_from: Index,
}

impl Default for Log {
    fn default() -> Self {
        Log::new()
    }
}

impl Log {
    pub fn new() -> Self {
        Log {
            entries: Vec::new(),
            unstable_from: Index(1),
        }
    }

    pub fn unstable_from(&self) -> Index {
        self.unstable_from
    }

    pub fn mark_stable(&mut self, up_to: Index) {
        self.unstable_from = self
            .unstable_from
            .max(up_to.min(self.last_log_index()).next());
    }

    pub fn last_log_index(&self) -> Index {
        Index(self.entries.len() as u64)
    }

    pub fn last_log_term(&self) -> Term {
        self.entries.last().map_or(Term(0), |e| e.term)
    }

    pub fn entry_at(&self, index: Index) -> Option<&Entry> {
        if index.0 == 0 {
            return None;
        }
        self.entries.get((index.0 - 1) as usize)
    }

    pub fn term_at(&self, index: Index) -> Option<Term> {
        if index.0 == 0 {
            return Some(Term(0));
        }
        self.entry_at(index).map(|e| e.term)
    }

    pub fn entries_from(&self, index: Index) -> &[Entry] {
        let start = (index.0.saturating_sub(1) as usize).min(self.entries.len());
        &self.entries[start..]
    }

    pub fn append(&mut self, entry: Entry) -> Index {
        self.entries.push(entry);
        let index = self.last_log_index();
        self.unstable_from = self.unstable_from.min(index);
        index
    }

    pub fn append_entries(&mut self, prev_log_index: Index, entries: Vec<Entry>) {
        debug_assert!(prev_log_index <= self.last_log_index());

        let mut i = prev_log_index.next();
        let mut k = 0;
        while k < entries.len() && self.term_at(i) == Some(entries[k].term) {
            i = i.next();
            k += 1;
        }
        if k == entries.len() {
            return;
        }
        self.truncate_from(i);
        self.entries.extend(entries.into_iter().skip(k));
    }

    pub fn truncate_from(&mut self, index: Index) {
        debug_assert!(index.0 > 0, "Index(0) is not a real entry");
        self.unstable_from = self.unstable_from.min(index);
        let keep = index.0.saturating_sub(1) as usize;
        self.entries.truncate(keep);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Command;

    fn entry(term: u64) -> Entry {
        Entry {
            term: Term(term),
            command: Command::Data(vec![term as u8]),
        }
    }

    fn log_with(terms: &[u64]) -> Log {
        let mut log = Log::new();
        for &t in terms {
            log.append(entry(t));
        }
        log
    }

    fn terms(log: &Log) -> Vec<u64> {
        log.entries.iter().map(|e| e.term.0).collect()
    }

    #[test]
    fn empty_log_values() {
        let log = Log::new();
        assert_eq!(log.last_log_index(), Index(0));
        assert_eq!(log.last_log_term(), Term(0));
    }

    #[test]
    fn append_returns_increasing_indexes() {
        let mut log = Log::new();
        assert_eq!(log.append(entry(1)), Index(1));
        assert_eq!(log.append(entry(1)), Index(2));
        assert_eq!(log.append(entry(2)), Index(3));
        assert_eq!(log.last_log_index(), Index(3));
        assert_eq!(log.last_log_term(), Term(2));
    }

    #[test]
    fn entry_at_is_one_based() {
        let log = log_with(&[1, 2]);
        assert_eq!(log.entry_at(Index(0)), None);
        assert_eq!(log.entry_at(Index(1)), Some(&entry(1)));
        assert_eq!(log.entry_at(Index(2)), Some(&entry(2)));
        assert_eq!(log.entry_at(Index(3)), None);
    }

    #[test]
    fn term_at_zero_matches_and_past_end_is_none() {
        let log = log_with(&[1, 2]);
        assert_eq!(log.term_at(Index(0)), Some(Term(0)));
        assert_eq!(log.term_at(Index(2)), Some(Term(2)));
        assert_eq!(log.term_at(Index(3)), None);
    }

    #[test]
    fn entries_from_returns_suffix() {
        let log = log_with(&[1, 1, 2]);
        assert_eq!(log.entries_from(Index(2)), &[entry(1), entry(2)]);
        assert_eq!(log.entries_from(Index(1)).len(), 3);
        assert!(log.entries_from(Index(4)).is_empty());
        assert!(log.entries_from(Index(9)).is_empty());
    }

    #[test]
    fn truncate_in_the_middle() {
        let mut log = log_with(&[1, 1, 2, 2]);
        log.truncate_from(Index(3));
        assert_eq!(terms(&log), vec![1, 1]);
    }

    #[test]
    fn truncate_past_end_changes_nothing() {
        let mut log = log_with(&[1, 1]);
        log.truncate_from(Index(3));
        assert_eq!(terms(&log), vec![1, 1]);
    }

    #[test]
    fn truncate_from_first_empties_log() {
        let mut log = log_with(&[1, 1]);
        log.truncate_from(Index(1));
        assert_eq!(log.last_log_index(), Index(0));
    }

    #[test]
    fn append_entries_to_empty_log() {
        let mut log = Log::new();
        log.append_entries(Index(0), vec![entry(1), entry(1)]);
        assert_eq!(terms(&log), vec![1, 1]);
    }

    #[test]
    fn append_entries_heartbeat_changes_nothing() {
        let mut log = log_with(&[1, 1]);
        log.append_entries(Index(2), vec![]);
        assert_eq!(terms(&log), vec![1, 1]);
    }

    #[test]
    fn append_entries_extends_past_existing() {
        let mut log = log_with(&[1, 1]);
        log.append_entries(Index(1), vec![entry(1), entry(1), entry(1)]);
        assert_eq!(terms(&log), vec![1, 1, 1, 1]);
    }

    #[test]
    fn append_entries_duplicate_does_not_truncate() {
        let mut log = log_with(&[1, 1, 1]);
        // Delayed duplicate covering only part of the log.
        log.append_entries(Index(0), vec![entry(1), entry(1)]);
        assert_eq!(terms(&log), vec![1, 1, 1]);
    }

    #[test]
    fn append_entries_conflict_replaces_tail() {
        let mut log = log_with(&[1, 1, 1]);
        log.append_entries(Index(1), vec![entry(2), entry(2)]);
        assert_eq!(terms(&log), vec![1, 2, 2]);
    }

    #[test]
    fn append_entries_conflict_shortens_longer_log() {
        let mut log = log_with(&[1, 1, 1, 1]);
        log.append_entries(Index(1), vec![entry(2)]);
        assert_eq!(terms(&log), vec![1, 2]);
    }

    // unstable_from

    #[test]
    fn new_log_is_unstable_from_index_one() {
        assert_eq!(Log::new().unstable_from(), Index(1));
    }

    #[test]
    fn append_on_unsaved_log_keeps_unstable_from_at_one() {
        let log = log_with(&[1, 1, 2]);
        assert_eq!(log.unstable_from(), Index(1));
    }

    #[test]
    fn mark_stable_moves_unstable_from_past_saved_entries() {
        let mut log = log_with(&[1, 1, 2]);
        log.mark_stable(Index(3));
        assert_eq!(log.unstable_from(), Index(4));
    }

    #[test]
    fn mark_stable_past_the_end_is_clamped() {
        let mut log = log_with(&[1, 1, 2]);
        log.mark_stable(Index(9));
        assert_eq!(log.unstable_from(), Index(4));
        assert!(log.unstable_from() <= log.last_log_index().next());
    }

    #[test]
    fn mark_stable_never_moves_unstable_from_backwards() {
        let mut log = log_with(&[1, 1, 1, 1]);
        log.mark_stable(Index(4));
        assert_eq!(log.unstable_from(), Index(5));
        log.mark_stable(Index(1));
        assert_eq!(log.unstable_from(), Index(5));
    }

    #[test]
    fn append_after_mark_stable_leaves_unstable_from_at_first_new_entry() {
        let mut log = log_with(&[1, 1]);
        log.mark_stable(Index(2));
        assert_eq!(log.append(entry(2)), Index(3));
        assert_eq!(log.unstable_from(), Index(3));
        assert_eq!(log.entries_from(log.unstable_from()), &[entry(2)]);
    }

    #[test]
    fn truncating_saved_entries_lowers_unstable_from() {
        let mut log = log_with(&[1, 1, 1, 1]);
        log.mark_stable(Index(4));
        log.truncate_from(Index(3));
        assert_eq!(log.unstable_from(), Index(3));
    }

    #[test]
    fn truncate_past_end_does_not_lower_unstable_from() {
        let mut log = log_with(&[1, 1]);
        log.mark_stable(Index(2));
        log.truncate_from(Index(3));
        assert_eq!(log.unstable_from(), Index(3));
    }

    #[test]
    fn append_entries_extending_the_log_marks_only_new_entries_unstable() {
        let mut log = log_with(&[1, 1]);
        log.mark_stable(Index(2));
        log.append_entries(Index(2), vec![entry(1), entry(1)]);
        assert_eq!(log.unstable_from(), Index(3));
        assert_eq!(log.entries_from(log.unstable_from()), &[entry(1), entry(1)]);
    }

    #[test]
    fn append_entries_duplicate_leaves_unstable_from_alone() {
        let mut log = log_with(&[1, 1, 1]);
        log.mark_stable(Index(3));
        log.append_entries(Index(0), vec![entry(1), entry(1)]);
        assert_eq!(log.unstable_from(), Index(4));
    }

    #[test]
    fn append_entries_conflict_lowers_unstable_from_to_the_conflict() {
        let mut log = log_with(&[1, 1, 1]);
        log.mark_stable(Index(3));
        log.append_entries(Index(1), vec![entry(2), entry(2)]);
        assert_eq!(terms(&log), vec![1, 2, 2]);
        assert_eq!(log.unstable_from(), Index(2));
        assert_eq!(log.entries_from(log.unstable_from()), &[entry(2), entry(2)]);
    }
}
