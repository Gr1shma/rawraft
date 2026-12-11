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

    pub fn from_entries(entries: Vec<Entry>) -> Self {
        let unstable_from = Index(entries.len() as u64 + 1);
        Log {
            entries,
            unstable_from,
        }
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
        entry_terms(&log.entries)
    }

    fn entry_terms(entries: &[Entry]) -> Vec<u64> {
        entries.iter().map(|e| e.term.0).collect()
    }

    #[test]
    fn empty_log_has_zero_index_and_term_and_append_increases_them() {
        let mut log = Log::new();
        assert_eq!(log.last_log_index(), Index(0), "empty log index");
        assert_eq!(log.last_log_term(), Term(0), "empty log term");

        assert_eq!(log.append(entry(1)), Index(1), "first append");
        assert_eq!(log.append(entry(1)), Index(2), "second append");
        assert_eq!(log.append(entry(2)), Index(3), "third append");
        assert_eq!(log.last_log_index(), Index(3), "index after appends");
        assert_eq!(log.last_log_term(), Term(2), "term after appends");
    }

    #[test]
    fn entry_and_term_lookup_is_one_based() {
        let log = log_with(&[1, 2]);
        assert_eq!(log.entry_at(Index(0)), None, "entry_at zero");
        assert_eq!(log.entry_at(Index(1)), Some(&entry(1)), "entry_at first");
        assert_eq!(log.entry_at(Index(2)), Some(&entry(2)), "entry_at second");
        assert_eq!(log.entry_at(Index(3)), None, "entry_at past the end");

        assert_eq!(log.term_at(Index(0)), Some(Term(0)), "term_at zero");
        assert_eq!(log.term_at(Index(2)), Some(Term(2)), "term_at second");
        assert_eq!(log.term_at(Index(3)), None, "term_at past the end");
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
    fn truncate_from_keeps_only_the_entries_before_the_index() {
        // (name, initial terms, truncate at, want terms)
        let cases: &[(&str, &[u64], u64, &[u64])] = &[
            ("in the middle", &[1, 1, 2, 2], 3, &[1, 1]),
            ("past the end changes nothing", &[1, 1], 3, &[1, 1]),
            ("at the first index empties the log", &[1, 1], 1, &[]),
        ];

        for &(name, initial, at, want) in cases {
            let mut log = log_with(initial);
            log.truncate_from(Index(at));
            assert_eq!(terms(&log), want, "case {name}");
            assert_eq!(
                log.last_log_index(),
                Index(want.len() as u64),
                "case {name}: index"
            );
        }
    }

    #[test]
    fn append_entries_rewrites_only_the_conflicting_tail() {
        // (name, initial terms, prev_log_index, appended terms, want terms)
        type Case<'a> = (&'a str, &'a [u64], u64, &'a [u64], &'a [u64]);
        let cases: &[Case] = &[
            ("to an empty log", &[], 0, &[1, 1], &[1, 1]),
            ("heartbeat changes nothing", &[1, 1], 2, &[], &[1, 1]),
            (
                "extends past the existing log",
                &[1, 1],
                1,
                &[1, 1, 1],
                &[1, 1, 1, 1],
            ),
            (
                "delayed duplicate does not truncate",
                &[1, 1, 1],
                0,
                &[1, 1],
                &[1, 1, 1],
            ),
            (
                "conflict replaces the tail",
                &[1, 1, 1],
                1,
                &[2, 2],
                &[1, 2, 2],
            ),
            (
                "conflict shortens a longer log",
                &[1, 1, 1, 1],
                1,
                &[2],
                &[1, 2],
            ),
        ];

        for &(name, initial, prev, appended, want) in cases {
            let mut log = log_with(initial);
            log.append_entries(Index(prev), appended.iter().map(|&t| entry(t)).collect());
            assert_eq!(terms(&log), want, "case {name}");
            assert_eq!(
                log.last_log_term(),
                want.last().map_or(Term(0), |&t| Term(t)),
                "case {name}: last term"
            );
        }
    }

    // unstable_from

    #[test]
    fn unsaved_entries_are_unstable_from_index_one() {
        assert_eq!(Log::new().unstable_from(), Index(1), "new log");
        assert_eq!(
            log_with(&[1, 1, 2]).unstable_from(),
            Index(1),
            "appended log"
        );
    }

    #[test]
    fn mark_stable_moves_unstable_from_past_saved_entries() {
        // (name, mark stable up to, want unstable_from)
        let cases: &[(&str, u64, u64)] =
            &[("within the log", 3, 4), ("past the end is clamped", 9, 4)];

        for &(name, up_to, want) in cases {
            let mut log = log_with(&[1, 1, 2]);
            log.mark_stable(Index(up_to));
            assert_eq!(log.unstable_from(), Index(want), "case {name}");
            assert!(
                log.unstable_from() <= log.last_log_index().next(),
                "case {name}: never past the end"
            );
        }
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
    fn truncating_lowers_unstable_from_to_the_truncation() {
        // (name, initial terms, mark stable up to, truncate at, want unstable_from)
        let cases: &[(&str, &[u64], u64, u64, u64)] = &[
            ("truncating saved entries", &[1, 1, 1, 1], 4, 3, 3),
            ("truncating past the end changes nothing", &[1, 1], 2, 3, 3),
        ];

        for &(name, initial, up_to, at, want) in cases {
            let mut log = log_with(initial);
            log.mark_stable(Index(up_to));
            log.truncate_from(Index(at));
            assert_eq!(log.unstable_from(), Index(want), "case {name}");
        }
    }

    #[test]
    fn append_entries_leaves_unstable_from_at_the_first_unsaved_entry() {
        // (name, initial terms, mark stable up to, prev_log_index, appended terms,
        //  want unstable_from, want terms, want entries from unstable_from)
        type Case<'a> = (
            &'a str,
            &'a [u64],
            u64,
            u64,
            &'a [u64],
            u64,
            &'a [u64],
            &'a [u64],
        );
        let cases: &[Case] = &[
            (
                "extending marks only new entries unstable",
                &[1, 1],
                2,
                2,
                &[1, 1],
                3,
                &[1, 1, 1, 1],
                &[1, 1],
            ),
            (
                "delayed duplicate leaves it alone",
                &[1, 1, 1],
                3,
                0,
                &[1, 1],
                4,
                &[1, 1, 1],
                &[],
            ),
            (
                "conflict lowers it to the conflict",
                &[1, 1, 1],
                3,
                1,
                &[2, 2],
                2,
                &[1, 2, 2],
                &[2, 2],
            ),
        ];

        for &(name, initial, up_to, prev, appended, want_unstable, want_terms, want_pending) in
            cases
        {
            let mut log = log_with(initial);
            log.mark_stable(Index(up_to));
            log.append_entries(Index(prev), appended.iter().map(|&t| entry(t)).collect());

            assert_eq!(log.unstable_from(), Index(want_unstable), "case {name}");
            assert_eq!(terms(&log), want_terms, "case {name}: terms");
            assert_eq!(
                entry_terms(log.entries_from(log.unstable_from())),
                want_pending,
                "case {name}: unsaved entries"
            );
        }
    }

    #[test]
    fn from_entries_marks_every_entry_as_saved() {
        // (name, terms, want last index, want unstable_from)
        let cases: &[(&str, &[u64], u64, u64)] =
            &[("empty", &[], 0, 1), ("three entries", &[1, 1, 2], 3, 4)];

        for &(name, ts, want_last, want_unstable) in cases {
            let log = Log::from_entries(ts.iter().map(|&t| entry(t)).collect());
            assert_eq!(log.last_log_index(), Index(want_last), "case {name}: last");
            assert_eq!(
                log.unstable_from(),
                Index(want_unstable),
                "case {name}: unstable_from"
            );
            assert!(
                log.entries_from(log.unstable_from()).is_empty(),
                "case {name}: nothing to save"
            );
        }
    }
}
