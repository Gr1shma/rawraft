use super::*;
use crate::{Command, Entry, HardState};

fn config(seed: u64) -> Config {
    Config {
        id: 1,
        peers: vec![2, 3],
        min_election_tick: 10,
        max_election_tick: 20,
        heartbeat_tick: 1,
        seed,
    }
}

fn five_node_config() -> Config {
    Config {
        peers: vec![2, 3, 4, 5],
        ..config(1)
    }
}

fn four_node_config() -> Config {
    Config {
        peers: vec![2, 3, 4],
        ..config(1)
    }
}

fn entry(term: u64) -> Entry {
    Entry {
        term: Term(term),
        command: Command::Data(vec![term as u8]),
    }
}

fn noop(term: u64) -> Entry {
    Entry {
        term: Term(term),
        command: Command::Noop,
    }
}

fn raft_with_log(terms: &[u64]) -> Raft {
    let mut r = Raft::new(config(1)).unwrap();
    for &t in terms {
        r.persistent.log.append(entry(t));
    }
    r
}

fn leader() -> Raft {
    let mut r = Raft::new(config(1)).unwrap();
    r.persistent.hard_state.current_term = Term(1);
    r.become_leader();
    r.outbox.clear();
    r
}

fn progress(r: &Raft, peer: NodeId) -> (Index, Index) {
    let Role::Leader { progress } = r.role() else {
        panic!("expected leader");
    };
    let p = &progress[&peer];
    (p.next_index, p.match_index)
}

fn set_progress(r: &mut Raft, peer: NodeId, next: u64, matched: u64) {
    let Role::Leader { progress } = &mut r.volatile.role else {
        panic!("expected leader");
    };
    progress.insert(
        peer,
        Progress {
            next_index: Index(next),
            match_index: Index(matched),
        },
    );
}

fn log_terms(r: &Raft) -> Vec<u64> {
    r.persistent
        .log
        .entries_from(Index(1))
        .iter()
        .map(|e| e.term.0)
        .collect()
}

// Heartbeat sent by node 1 (the leader under test).
fn leader_heartbeat_msg(
    term: u64,
    prev_index: u64,
    prev_term: u64,
    entries: Vec<Entry>,
) -> Message {
    Message::AppendEntries(AppendEntriesArgs {
        term: Term(term),
        leader_id: 1,
        prev_log_index: Index(prev_index),
        prev_log_term: Term(prev_term),
        entries,
        leader_commit: Index(0),
    })
}

// AppendEntries received from some other leader.
fn append_from_msg(
    leader: NodeId,
    term: u64,
    prev_index: u64,
    prev_term: u64,
    entries: Vec<Entry>,
    leader_commit: u64,
) -> Message {
    Message::AppendEntries(AppendEntriesArgs {
        term: Term(term),
        leader_id: leader,
        prev_log_index: Index(prev_index),
        prev_log_term: Term(prev_term),
        entries,
        leader_commit: Index(leader_commit),
    })
}

fn append_results(term: u64, success: bool, match_index: u64) -> Message {
    Message::AppendEntriesResults(AppendEntriesResults {
        term: Term(term),
        success,
        match_index: Index(match_index),
    })
}

fn request_vote(term: u64, candidate: NodeId, last_index: u64, last_term: u64) -> Message {
    Message::RequestVote(RequestVoteArgs {
        term: Term(term),
        candidate_id: candidate,
        last_log_index: Index(last_index),
        last_log_term: Term(last_term),
    })
}

fn vote_results(term: u64, vote_granted: bool) -> Message {
    Message::RequestVoteResults(RequestVoteResults {
        term: Term(term),
        vote_granted,
    })
}

fn envelope(to: NodeId, message: Message) -> Envelope {
    Envelope {
        from: 1,
        to,
        message,
    }
}

// new

#[test]
fn new_builds_a_fresh_follower_and_rejects_invalid_config() {
    let bad = Config {
        min_election_tick: 0,
        ..config(1)
    };
    assert_eq!(
        Raft::new(bad).unwrap_err(),
        ConfigError::ZeroTick,
        "invalid config is rejected"
    );

    let r = Raft::new(config(1)).unwrap();
    assert_eq!(r.volatile.role, Role::Follower, "starts as a follower");
    assert_eq!(r.persistent.hard_state.current_term, Term(0), "term");
    assert_eq!(r.persistent.hard_state.voted_for, None, "vote");
    assert_eq!(r.persistent.log.last_log_index(), Index(0), "log index");
    assert_eq!(r.volatile.commit_index, Index(0), "commit index");
    assert_eq!(r.volatile.last_applied, Index(0), "last applied");
    assert_eq!(r.tick_elapsed, 0, "tick elapsed");
    assert!(r.outbox.is_empty(), "outbox");
}

#[test]
fn accessors_report_role_and_leader_through_a_transition() {
    let cfg = config(1);
    let mut r = Raft::new(cfg.clone()).unwrap();
    assert_eq!(r.id(), cfg.id, "fresh: id");
    assert_eq!(r.role(), &Role::Follower, "fresh: role");
    assert_eq!(r.current_term(), Term(0), "fresh: term");
    assert_eq!(r.leader_id(), None, "fresh: leader");

    r.start_election();
    assert!(
        matches!(r.role(), Role::Candidate { .. }),
        "candidate: role"
    );
    assert_eq!(r.current_term(), Term(1), "candidate: term");
    assert_eq!(r.leader_id(), None, "candidate: leader");

    r.persistent.hard_state.current_term = Term(1);
    r.become_leader();
    assert_eq!(r.leader_id(), Some(1), "leader reports its own id");
}

#[test]
fn accessors_report_commit_index_and_log() {
    let fresh = Raft::new(config(1)).unwrap();
    assert_eq!(fresh.commit_index(), Index(0), "fresh: commit index");
    assert_eq!(fresh.log().last_log_index(), Index(0), "fresh: empty log");

    let single = Config {
        peers: vec![],
        ..config(1)
    };
    let mut r = Raft::new(single).unwrap();
    r.start_election();
    assert_eq!(r.commit_index(), Index(1), "elected: commit index");
    assert_eq!(r.log().last_log_index(), Index(1), "elected: log index");
}

// restore

fn saved(term: u64, voted_for: Option<NodeId>) -> HardState {
    HardState {
        current_term: Term(term),
        voted_for,
    }
}

fn entries(terms: &[u64]) -> Vec<Entry> {
    terms.iter().map(|&t| entry(t)).collect()
}

#[test]
fn restore_rebuilds_durable_state_and_resets_volatile_state() {
    let mut r = Raft::restore(config(7), saved(2, Some(2)), entries(&[1, 1, 2])).unwrap();

    assert_eq!(r.current_term(), Term(2), "term");
    assert_eq!(r.persistent.hard_state.voted_for, Some(2), "vote");
    assert_eq!(r.log().last_log_index(), Index(3), "log length");
    assert_eq!(r.commit_index(), Index(0), "commit index");
    assert_eq!(r.volatile.last_applied, Index(0), "last applied");
    assert_eq!(r.role(), &Role::Follower, "role");
    assert_eq!(r.leader_id(), None, "leader id");
    assert_eq!(r.tick_elapsed, 0, "tick elapsed");
    assert!(r.outbox.is_empty(), "outbox");

    let rd = r.ready();
    assert_eq!(rd.hard_state, None, "nothing new to save");
    assert_eq!(rd.entries_from, Index(4), "entries from");
    assert!(rd.entries.is_empty(), "no entries to re-save");
    assert!(rd.messages.is_empty(), "no messages");
    assert!(rd.committed_entries.is_empty(), "nothing to apply");
}

#[test]
fn restore_draws_its_first_timeout_from_the_config_seed() {
    for seed in [1, 2, 3, 99] {
        let fresh = Raft::new(config(seed)).unwrap();
        let restored = Raft::restore(config(seed), saved(0, None), vec![]).unwrap();
        assert_eq!(
            restored.election_timeout, fresh.election_timeout,
            "seed {seed}: first timeout"
        );
        assert!(
            (10..=20).contains(&restored.election_timeout),
            "seed {seed}: in range"
        );
    }
}

#[test]
fn a_restored_node_saves_only_what_changes_after_the_restore() {
    let mut r = Raft::restore(config(1), saved(2, None), entries(&[1, 2])).unwrap();
    r.start_election();

    let rd = r.ready();
    assert_eq!(rd.hard_state, Some(saved(3, Some(1))), "new term and vote");
    assert_eq!(
        rd.entries_from,
        Index(3),
        "restored entries are not resaved"
    );
    assert!(rd.entries.is_empty(), "no entries to save");
    assert_eq!(rd.messages.len(), 2, "request votes");
}

#[test]
fn restore_rejects_corrupt_or_invalid_input() {
    let self_in_peers = Config {
        peers: vec![1],
        ..config(1)
    };

    // (name, config, hard state, entry terms, want error)
    let cases: Vec<(&str, Config, HardState, &[u64], RestoreError)> = vec![
        (
            "invalid config",
            self_in_peers,
            saved(1, None),
            &[],
            RestoreError::Config(ConfigError::SelfInPeers),
        ),
        (
            "terms decrease",
            config(1),
            saved(3, None),
            &[1, 2, 1],
            RestoreError::TermsDecrease { index: Index(3) },
        ),
        (
            "last entry above current term",
            config(1),
            saved(1, None),
            &[1, 2],
            RestoreError::EntryTermAboveCurrent {
                index: Index(2),
                entry_term: Term(2),
                current_term: Term(1),
            },
        ),
        (
            "vote for a stranger",
            config(1),
            saved(1, Some(9)),
            &[1],
            RestoreError::UnknownVote { node_id: 9 },
        ),
    ];

    for (name, cfg, hard_state, terms, want) in cases {
        let err = Raft::restore(cfg, hard_state, entries(terms)).unwrap_err();
        assert_eq!(err, want, "case {name}");
    }
}

#[test]
fn restore_accepts_the_edges_of_valid_input() {
    // (name, hard state, entry terms)
    let cases: &[(&str, HardState, &[u64])] = &[
        ("empty state", saved(0, None), &[]),
        ("equal terms", saved(2, None), &[2, 2, 2]),
        ("last term equals current term", saved(2, Some(1)), &[1, 2]),
        ("vote for self", saved(1, Some(1)), &[1]),
        ("vote for a peer", saved(1, Some(3)), &[1]),
    ];

    for (name, hard_state, terms) in cases {
        let r = Raft::restore(config(1), hard_state.clone(), entries(terms));
        assert!(r.is_ok(), "case {name}: {:?}", r.err());
    }
}

// randomness

#[test]
fn election_timeouts_stay_in_range_and_reach_both_ends() {
    for seed in 0..200 {
        let r = Raft::new(config(seed)).unwrap();
        assert!(
            (10..=20).contains(&r.election_timeout),
            "seed {seed}: first timeout"
        );
    }

    let mut r = Raft::new(config(7)).unwrap();
    let mut seen = BTreeSet::new();
    for _ in 0..2000 {
        let timeout = r.random_election_timeout();
        assert!(
            (10..=20).contains(&timeout),
            "timeout out of range: {timeout}"
        );
        seen.insert(timeout);
    }
    assert!(seen.contains(&10), "never drew the minimum");
    assert!(seen.contains(&20), "never drew the maximum");
}

#[test]
fn seeds_decide_the_timeout_sequence() {
    let mut a = Raft::new(config(42)).unwrap();
    let mut b = Raft::new(config(42)).unwrap();
    for draw in 0..50 {
        assert_eq!(
            a.random_election_timeout(),
            b.random_election_timeout(),
            "same seed, draw {draw}"
        );
    }

    let mut c = Raft::new(config(1)).unwrap();
    let mut d = Raft::new(config(2)).unwrap();
    let xs: Vec<u64> = (0..20).map(|_| c.random_election_timeout()).collect();
    let ys: Vec<u64> = (0..20).map(|_| d.random_election_timeout()).collect();
    assert_ne!(xs, ys, "different seeds diverge");
}

#[test]
fn splitmix64_matches_reference_for_seed_zero() {
    let mut r = Raft::new(config(0)).unwrap();
    r.rng = 0;
    assert_eq!(r.next_u64(), 0xE220_A839_7B1D_CDAF);
}

// start_election

#[test]
fn start_election_becomes_candidate_and_votes_for_self_each_term() {
    let mut r = Raft::new(config(1)).unwrap();
    r.tick_elapsed = 5;
    r.volatile.leader_id = Some(3);
    r.start_election();
    assert_eq!(r.persistent.hard_state.current_term, Term(1), "term");
    assert_eq!(r.persistent.hard_state.voted_for, Some(1), "vote");
    assert_eq!(
        r.volatile.role,
        Role::Candidate {
            votes_received: BTreeSet::from([1])
        },
        "role"
    );
    assert_eq!(r.volatile.leader_id, None, "leader hint cleared");
    assert_eq!(r.tick_elapsed, 0, "timer reset");

    r.start_election();
    assert_eq!(
        r.persistent.hard_state.current_term,
        Term(2),
        "term after a second election"
    );
    assert_eq!(
        r.persistent.hard_state.voted_for,
        Some(1),
        "vote after a second election"
    );
    assert_eq!(
        r.volatile.role,
        Role::Candidate {
            votes_received: BTreeSet::from([1])
        },
        "role after a second election"
    );
}

#[test]
fn start_election_sends_one_request_vote_per_peer() {
    let mut r = raft_with_log(&[1, 1, 2]);
    r.persistent.hard_state.current_term = Term(2);
    r.start_election();
    let args = RequestVoteArgs {
        term: Term(3),
        candidate_id: 1,
        last_log_index: Index(3),
        last_log_term: Term(2),
    };
    assert_eq!(
        r.outbox,
        vec![
            envelope(2, Message::RequestVote(args.clone())),
            envelope(3, Message::RequestVote(args)),
        ]
    );
}

#[test]
fn single_node_becomes_leader_immediately() {
    let cfg = Config {
        peers: vec![],
        ..config(1)
    };
    let mut r = Raft::new(cfg).unwrap();
    r.start_election();
    assert!(matches!(r.volatile.role, Role::Leader { .. }));
    assert_eq!(r.volatile.leader_id, Some(1));
    assert_eq!(r.persistent.hard_state.current_term, Term(1));
    assert!(r.outbox.is_empty());
}

// tick

#[test]
fn follower_and_candidate_start_a_new_election_when_their_timer_expires() {
    let mut r = Raft::new(config(1)).unwrap();
    for _ in 0..r.election_timeout - 1 {
        r.tick();
    }
    assert_eq!(
        r.volatile.role,
        Role::Follower,
        "still a follower before the timeout"
    );
    assert_eq!(
        r.persistent.hard_state.current_term,
        Term(0),
        "term before the timeout"
    );
    assert!(r.outbox.is_empty(), "no messages before the timeout");

    r.tick();
    assert!(
        matches!(r.volatile.role, Role::Candidate { .. }),
        "candidate on the timeout"
    );
    assert_eq!(
        r.persistent.hard_state.current_term,
        Term(1),
        "term after the timeout"
    );
    assert_eq!(r.outbox.len(), 2, "one request vote per peer");

    for _ in 0..r.election_timeout {
        r.tick();
    }
    assert_eq!(
        r.persistent.hard_state.current_term,
        Term(2),
        "a candidate that times out starts a new election"
    );
}

#[test]
fn leader_sends_heartbeat_every_heartbeat_tick() {
    let cfg = Config {
        heartbeat_tick: 3,
        ..config(1)
    };
    let mut r = Raft::new(cfg).unwrap();
    r.become_leader();
    r.outbox.clear();

    r.tick();
    r.tick();
    assert!(r.outbox.is_empty());
    assert_eq!(r.tick_elapsed, 2);

    r.tick();
    assert_eq!(r.outbox.len(), 2);
    assert_eq!(r.tick_elapsed, 0);

    r.tick();
    r.tick();
    r.tick();
    assert_eq!(r.outbox.len(), 4);
}

// leader heartbeats

#[test]
fn become_leader_heartbeat_points_at_the_end_of_its_log_with_the_new_noop() {
    // (name, initial log terms, term)
    type Case<'a> = (&'a str, &'a [u64], u64);
    let cases: &[Case] = &[
        ("empty log", &[], 1),
        ("existing log, same term", &[1, 1, 2], 2),
        ("existing log, newer term", &[1, 1, 2], 3),
    ];

    for &(name, terms, term) in cases {
        let mut r = raft_with_log(terms);
        r.persistent.hard_state.current_term = Term(term);
        r.become_leader();

        let last = terms.len() as u64;
        let last_term = terms.last().copied().unwrap_or(0);
        let msg = leader_heartbeat_msg(term, last, last_term, vec![noop(term)]);
        assert_eq!(
            r.outbox,
            vec![envelope(2, msg.clone()), envelope(3, msg)],
            "case {name}"
        );
    }
}

#[test]
fn lower_next_index_makes_the_same_message_carry_entries() {
    let mut r = raft_with_log(&[1, 1, 2]);
    r.persistent.hard_state.current_term = Term(2);
    r.become_leader();
    r.outbox.clear();

    let Role::Leader { progress } = &mut r.volatile.role else {
        panic!("expected leader");
    };
    progress.insert(
        2,
        Progress {
            next_index: Index(2),
            match_index: Index(0),
        },
    );

    r.broadcast_append_entries();
    assert_eq!(
        r.outbox,
        vec![
            envelope(
                2,
                leader_heartbeat_msg(2, 1, 1, vec![entry(1), entry(2), noop(2)])
            ),
            envelope(3, leader_heartbeat_msg(2, 3, 2, vec![noop(2)])),
        ]
    );
}

#[test]
fn become_leader_appends_noop_in_current_term_and_sets_progress_before_it() {
    let mut r = Raft::new(config(1)).unwrap();
    r.persistent.hard_state.current_term = Term(1);
    r.become_leader();
    assert_eq!(r.persistent.log.last_log_index(), Index(1), "noop appended");
    assert_eq!(
        r.persistent.log.entry_at(Index(1)),
        Some(&noop(1)),
        "noop entry"
    );

    let mut r = raft_with_log(&[1, 1, 2]);
    r.persistent.hard_state.current_term = Term(3);
    r.become_leader();
    let Role::Leader { progress } = r.role() else {
        panic!("expected leader");
    };
    assert_eq!(progress.get(&2), Some(&Progress::new(Index(3))), "peer 2");
    assert_eq!(progress.get(&3), Some(&Progress::new(Index(3))), "peer 3");
}

#[test]
fn broadcast_heartbeat_does_nothing_unless_leader() {
    let mut r = Raft::new(config(1)).unwrap();
    r.broadcast_append_entries();
    assert!(r.outbox.is_empty());

    r.start_election();
    r.outbox.clear();
    r.broadcast_append_entries();
    assert!(r.outbox.is_empty());
}

// become_follower

#[test]
fn become_follower_keeps_the_vote_in_the_same_term_and_clears_it_in_a_higher_one() {
    // (name, new term, want term, want vote)
    let cases: &[(&str, u64, u64, Option<NodeId>)] = &[
        ("same term keeps the vote", 1, 1, Some(1)),
        ("higher term clears the vote", 2, 2, None),
    ];

    for &(name, term, want_term, want_vote) in cases {
        let mut r = Raft::new(config(1)).unwrap();
        r.start_election();
        r.become_follower(Term(term));
        assert_eq!(r.volatile.role, Role::Follower, "case {name}: role");
        assert_eq!(
            r.persistent.hard_state.current_term,
            Term(want_term),
            "case {name}: term"
        );
        assert_eq!(
            r.persistent.hard_state.voted_for, want_vote,
            "case {name}: vote"
        );
    }
}

#[test]
fn become_follower_resets_the_timer_only_when_leaving_another_role() {
    let mut r = Raft::new(config(1)).unwrap();
    r.persistent.hard_state.current_term = Term(1);
    r.become_leader();
    r.tick_elapsed = 3;
    r.become_follower(Term(2));
    assert_eq!(r.volatile.role, Role::Follower, "leader steps down");
    assert_eq!(r.volatile.leader_id, None, "leader hint cleared");
    assert_eq!(r.tick_elapsed, 0, "leader's timer restarts");

    let mut r = Raft::new(config(1)).unwrap();
    r.persistent.hard_state.current_term = Term(1);
    r.persistent.hard_state.voted_for = Some(2);
    r.tick_elapsed = 4;
    r.become_follower(Term(3));
    assert_eq!(
        r.persistent.hard_state.current_term,
        Term(3),
        "adopts the higher term"
    );
    assert_eq!(r.persistent.hard_state.voted_for, None, "clears its vote");
    assert_eq!(r.tick_elapsed, 4, "follower keeps its timer");
}

// RequestVote receiver

#[test]
fn granting_a_vote_covers_duplicates_denials_and_newer_terms() {
    let mut r = Raft::new(config(1)).unwrap();
    r.tick_elapsed = 5;

    // A candidate with an equal log is granted the vote.
    r.step(2, request_vote(1, 2, 0, 0));
    assert_eq!(r.persistent.hard_state.current_term, Term(1), "grant: term");
    assert_eq!(r.persistent.hard_state.voted_for, Some(2), "grant: vote");
    assert_eq!(r.tick_elapsed, 0, "grant: timer reset");
    assert_eq!(
        r.outbox,
        vec![envelope(2, vote_results(1, true))],
        "grant: reply"
    );

    // The same candidate asking again is granted again.
    r.step(2, request_vote(1, 2, 0, 0));
    assert_eq!(
        r.persistent.hard_state.voted_for,
        Some(2),
        "duplicate: vote"
    );
    assert_eq!(
        r.outbox,
        vec![
            envelope(2, vote_results(1, true)),
            envelope(2, vote_results(1, true)),
        ],
        "duplicate: reply"
    );

    // A different candidate in the same term is denied.
    r.step(3, request_vote(1, 3, 0, 0));
    assert_eq!(
        r.persistent.hard_state.voted_for,
        Some(2),
        "denied: vote unchanged"
    );
    assert_eq!(
        r.outbox,
        vec![
            envelope(2, vote_results(1, true)),
            envelope(2, vote_results(1, true)),
            envelope(3, vote_results(1, false)),
        ],
        "denied: reply"
    );

    // A newer term lets the follower vote again.
    r.step(3, request_vote(2, 3, 0, 0));
    assert_eq!(
        r.persistent.hard_state.current_term,
        Term(2),
        "newer term: term"
    );
    assert_eq!(
        r.persistent.hard_state.voted_for,
        Some(3),
        "newer term: vote"
    );
    assert_eq!(
        r.outbox.last(),
        Some(&envelope(3, vote_results(2, true))),
        "newer term: reply"
    );
}

#[test]
fn stale_term_request_is_denied_without_resetting_timer() {
    let mut r = Raft::new(config(1)).unwrap();
    r.persistent.hard_state.current_term = Term(3);
    r.tick_elapsed = 5;
    r.step(2, request_vote(1, 2, 0, 0));
    assert_eq!(r.persistent.hard_state.voted_for, None);
    assert_eq!(r.tick_elapsed, 5);
    assert_eq!(r.outbox, vec![envelope(2, vote_results(3, false))]);
}

#[test]
fn log_up_to_date_rule_decides_the_vote() {
    // The voter's log is [1, 1, 2]: last index 3, last term 2.
    // (name, candidate last index, candidate last term, want granted)
    let cases: &[(&str, u64, u64, bool)] = &[
        ("lower last term is denied", 3, 1, false),
        ("same last term but a shorter log is denied", 2, 2, false),
        ("equal log is granted", 3, 2, true),
        ("higher last term wins even with a shorter log", 1, 3, true),
    ];

    for &(name, last_index, last_term, want_granted) in cases {
        let mut r = raft_with_log(&[1, 1, 2]);
        r.tick_elapsed = 5;
        r.step(2, request_vote(1, 2, last_index, last_term));

        if want_granted {
            assert_eq!(
                r.persistent.hard_state.voted_for,
                Some(2),
                "case {name}: vote"
            );
            assert_eq!(r.tick_elapsed, 0, "case {name}: timer reset");
        } else {
            assert_eq!(r.persistent.hard_state.voted_for, None, "case {name}: vote");
            assert_eq!(r.tick_elapsed, 5, "case {name}: timer kept");
        }
        assert_eq!(
            r.outbox,
            vec![envelope(2, vote_results(1, want_granted))],
            "case {name}: reply"
        );
    }
}

#[test]
fn higher_term_message_makes_candidate_a_follower() {
    let mut r = Raft::new(config(1)).unwrap();
    r.start_election();
    r.outbox.clear();
    r.step(2, vote_results(5, false));
    assert_eq!(r.volatile.role, Role::Follower);
    assert_eq!(r.persistent.hard_state.current_term, Term(5));
    assert_eq!(r.persistent.hard_state.voted_for, None);
}

// vote counting

#[test]
fn a_candidate_wins_once_it_holds_a_majority() {
    // (name, config, grants needed for a majority)
    type Case = (&'static str, Config, usize);
    let cases: &[Case] = &[
        ("three nodes need one grant", config(1), 1),
        ("four nodes need two grants", four_node_config(), 2),
        ("five nodes need two grants", five_node_config(), 2),
    ];

    for (name, cfg, needed) in cases {
        let mut r = Raft::new(cfg.clone()).unwrap();
        r.start_election();
        r.outbox.clear();

        let peers = r.config.peers.clone();
        let mut expected: BTreeSet<NodeId> = BTreeSet::from([1]);
        for (i, &peer) in peers.iter().enumerate() {
            r.step(peer, vote_results(1, true));
            expected.insert(peer);

            if i + 1 < *needed {
                assert_eq!(
                    r.volatile.role,
                    Role::Candidate {
                        votes_received: expected.clone()
                    },
                    "case {name}: still a candidate after {} grant(s)",
                    i + 1
                );
            } else {
                assert!(
                    matches!(r.volatile.role, Role::Leader { .. }),
                    "case {name}: leader after {} grant(s)",
                    i + 1
                );
                assert_eq!(r.volatile.leader_id, Some(1), "case {name}: leader id");

                let msg = leader_heartbeat_msg(1, 0, 0, vec![noop(1)]);
                let want: Vec<Envelope> = peers.iter().map(|&p| envelope(p, msg.clone())).collect();
                assert_eq!(r.outbox, want, "case {name}: heartbeats after winning");
            }
        }
    }
}

#[test]
fn non_counting_grants_leave_the_candidate_short() {
    // (name, config, elections before the grants, grants, want votes)
    type Case<'a> = (&'a str, Config, u64, &'a [(NodeId, bool)], &'a [NodeId]);
    let cases: &[Case] = &[
        (
            "duplicate grant from the same peer counts once",
            five_node_config(),
            0,
            &[(2, true), (2, true)],
            &[1, 2],
        ),
        (
            "a denied vote does not count",
            config(1),
            0,
            &[(2, false)],
            &[1],
        ),
        (
            "a grant from an older term is ignored",
            config(1),
            1,
            &[(2, true)],
            &[1],
        ),
    ];

    for (name, cfg, extra_elections, grants, want) in cases {
        let mut r = Raft::new(cfg.clone()).unwrap();
        for _ in 0..=*extra_elections {
            r.start_election();
        }
        for &(peer, granted) in grants.iter() {
            r.step(peer, vote_results(1, granted));
        }
        assert_eq!(
            r.volatile.role,
            Role::Candidate {
                votes_received: want.iter().copied().collect()
            },
            "case {name}"
        );
    }
}

#[test]
fn late_grant_after_winning_changes_nothing() {
    let mut r = Raft::new(config(1)).unwrap();
    r.start_election();
    r.step(2, vote_results(1, true));
    r.outbox.clear();
    r.step(3, vote_results(1, true));
    assert!(matches!(r.volatile.role, Role::Leader { .. }));
    assert!(r.outbox.is_empty());
}

// AppendEntries receiver

#[test]
fn a_valid_append_entries_is_stored_and_acknowledged() {
    struct Case {
        name: &'static str,
        initial: &'static [u64],
        tick_elapsed: u64,
        term: u64,
        prev_index: u64,
        prev_term: u64,
        appended: &'static [u64],
        leader_commit: u64,
        want_terms: &'static [u64],
        want_reply_match: u64,
    }

    let cases: &[Case] = &[
        Case {
            name: "heartbeat on an empty log",
            initial: &[],
            tick_elapsed: 5,
            term: 1,
            prev_index: 0,
            prev_term: 0,
            appended: &[],
            leader_commit: 0,
            want_terms: &[],
            want_reply_match: 0,
        },
        Case {
            name: "entries onto an empty log",
            initial: &[],
            tick_elapsed: 0,
            term: 1,
            prev_index: 0,
            prev_term: 0,
            appended: &[1, 1],
            leader_commit: 0,
            want_terms: &[1, 1],
            want_reply_match: 2,
        },
        Case {
            name: "conflicting entries replace the tail",
            initial: &[1, 1, 1],
            tick_elapsed: 0,
            term: 2,
            prev_index: 1,
            prev_term: 1,
            appended: &[2, 2],
            leader_commit: 0,
            want_terms: &[1, 2, 2],
            want_reply_match: 3,
        },
    ];

    for case in cases {
        let mut r = raft_with_log(case.initial);
        r.tick_elapsed = case.tick_elapsed;
        r.step(
            2,
            append_from_msg(
                2,
                case.term,
                case.prev_index,
                case.prev_term,
                case.appended.iter().map(|&t| entry(t)).collect(),
                case.leader_commit,
            ),
        );

        assert_eq!(log_terms(&r), case.want_terms, "case {}: log", case.name);
        assert_eq!(
            r.persistent.log.last_log_index(),
            Index(case.want_terms.len() as u64),
            "case {}: last log index",
            case.name
        );
        assert_eq!(
            r.persistent.hard_state.current_term,
            Term(case.term),
            "case {}: term",
            case.name
        );
        assert_eq!(
            r.volatile.leader_id,
            Some(2),
            "case {}: leader id",
            case.name
        );
        assert_eq!(r.tick_elapsed, 0, "case {}: timer reset", case.name);
        assert_eq!(
            r.outbox,
            vec![envelope(
                2,
                append_results(case.term, true, case.want_reply_match)
            )],
            "case {}: reply",
            case.name
        );
    }
}

#[test]
fn an_append_entries_that_does_not_match_the_log_is_rejected() {
    struct Case {
        name: &'static str,
        initial: &'static [u64],
        current_term: u64,
        tick_elapsed: u64,
        leader_id: Option<NodeId>,
        term: u64,
        prev_index: u64,
        prev_term: u64,
        appended: &'static [u64],
        want_tick_elapsed: u64,
        want_leader_id: Option<NodeId>,
        want_reply_term: u64,
    }

    let cases: &[Case] = &[
        Case {
            name: "a stale term is rejected and the timer is kept",
            initial: &[],
            current_term: 3,
            tick_elapsed: 5,
            leader_id: Some(3),
            term: 1,
            prev_index: 0,
            prev_term: 0,
            appended: &[],
            want_tick_elapsed: 5,
            want_leader_id: Some(3),
            want_reply_term: 3,
        },
        Case {
            name: "a prev_log_term mismatch is rejected but the timer resets",
            initial: &[1, 1],
            current_term: 0,
            tick_elapsed: 5,
            leader_id: None,
            term: 2,
            prev_index: 2,
            prev_term: 2,
            appended: &[2],
            want_tick_elapsed: 0,
            want_leader_id: Some(2),
            want_reply_term: 2,
        },
        Case {
            name: "a prev_log_index past the end is rejected",
            initial: &[1, 1],
            current_term: 0,
            tick_elapsed: 0,
            leader_id: None,
            term: 1,
            prev_index: 5,
            prev_term: 1,
            appended: &[1],
            want_tick_elapsed: 0,
            want_leader_id: Some(2),
            want_reply_term: 1,
        },
    ];

    for case in cases {
        let mut r = raft_with_log(case.initial);
        r.persistent.hard_state.current_term = Term(case.current_term);
        r.tick_elapsed = case.tick_elapsed;
        r.volatile.leader_id = case.leader_id;
        r.step(
            2,
            append_from_msg(
                2,
                case.term,
                case.prev_index,
                case.prev_term,
                case.appended.iter().map(|&t| entry(t)).collect(),
                0,
            ),
        );

        assert_eq!(
            log_terms(&r),
            case.initial,
            "case {}: log unchanged",
            case.name
        );
        assert_eq!(
            r.tick_elapsed, case.want_tick_elapsed,
            "case {}: tick elapsed",
            case.name
        );
        assert_eq!(
            r.volatile.leader_id, case.want_leader_id,
            "case {}: leader id",
            case.name
        );
        assert_eq!(
            r.outbox,
            vec![envelope(2, append_results(case.want_reply_term, false, 0))],
            "case {}: reply",
            case.name
        );
    }
}

#[test]
fn duplicate_append_entries_is_idempotent() {
    let mut r = Raft::new(config(1)).unwrap();
    let msg = append_from_msg(2, 1, 0, 0, vec![entry(1), entry(1)], 0);
    r.step(2, msg.clone());
    r.step(2, msg);
    assert_eq!(r.persistent.log.last_log_index(), Index(2));
    assert_eq!(
        r.outbox,
        vec![
            envelope(2, append_results(1, true, 2)),
            envelope(2, append_results(1, true, 2)),
        ]
    );
}

#[test]
fn a_leader_commit_advances_the_follower_commit_index_only_forwards() {
    // (name, initial log terms, initial commit, message term, prev_log_index,
    //  prev_log_term, appended terms, leader_commit, want commit)
    type Case<'a> = (&'a str, &'a [u64], u64, u64, u64, u64, &'a [u64], u64, u64);
    let cases: &[Case] = &[
        (
            "up to the last new entry",
            &[],
            0,
            1,
            0,
            0,
            &[1, 1, 1],
            2,
            2,
        ),
        (
            "capped at the last new entry",
            &[],
            0,
            1,
            0,
            0,
            &[1, 1, 1],
            9,
            3,
        ),
        ("never goes backwards", &[1, 1, 1], 2, 1, 3, 1, &[], 1, 2),
        (
            "a delayed heartbeat with an equal leader commit",
            &[1, 1, 1],
            3,
            1,
            1,
            1,
            &[],
            3,
            3,
        ),
        (
            "a delayed older append",
            &[1, 1, 1],
            3,
            1,
            0,
            0,
            &[1, 1],
            4,
            3,
        ),
    ];

    for &(name, initial, commit, term, prev_index, prev_term, appended, leader_commit, want) in
        cases
    {
        let mut r = raft_with_log(initial);
        r.volatile.commit_index = Index(commit);
        r.step(
            2,
            append_from_msg(
                2,
                term,
                prev_index,
                prev_term,
                appended.iter().map(|&t| entry(t)).collect(),
                leader_commit,
            ),
        );

        assert_eq!(
            r.volatile.commit_index,
            Index(want),
            "case {name}: commit index"
        );
    }
}

#[test]
fn candidate_steps_down_for_leader_of_same_term_and_keeps_its_vote() {
    let mut r = Raft::new(config(1)).unwrap();
    r.start_election();
    r.outbox.clear();
    r.step(2, append_from_msg(2, 1, 0, 0, vec![], 0));
    assert_eq!(r.volatile.role, Role::Follower);
    assert_eq!(r.persistent.hard_state.current_term, Term(1));
    assert_eq!(r.persistent.hard_state.voted_for, Some(1));
    assert_eq!(r.volatile.leader_id, Some(2));
    assert_eq!(r.outbox, vec![envelope(2, append_results(1, true, 0))]);
}

#[test]
fn leader_ignores_append_entries_from_its_own_term() {
    let mut r = leader();
    let last_log_index = r.persistent.log.last_log_index();

    r.step(2, append_from_msg(2, 1, 1, 1, vec![entry(1)], 0));

    assert!(matches!(r.role(), Role::Leader { .. }));
    assert_eq!(r.persistent.log.last_log_index(), last_log_index);
    assert!(r.outbox.is_empty());
}

#[test]
fn higher_term_append_entries_updates_term_and_clears_vote() {
    let mut r = Raft::new(config(1)).unwrap();
    r.persistent.hard_state.current_term = Term(1);
    r.persistent.hard_state.voted_for = Some(3);
    r.step(2, append_from_msg(2, 2, 0, 0, vec![], 0));
    assert_eq!(r.persistent.hard_state.current_term, Term(2));
    assert_eq!(r.persistent.hard_state.voted_for, None);
    assert_eq!(r.volatile.leader_id, Some(2));
}

#[test]
fn leader_heartbeat_is_accepted_by_follower() {
    let mut leader = Raft::new(config(1)).unwrap();
    leader.persistent.hard_state.current_term = Term(1);
    leader.become_leader();
    let to_follower = leader
        .outbox
        .iter()
        .find(|e| e.to == 2)
        .unwrap()
        .message
        .clone();

    let follower_cfg = Config {
        id: 2,
        peers: vec![1, 3],
        ..config(1)
    };
    let mut follower = Raft::new(follower_cfg).unwrap();
    follower.step(1, to_follower);

    assert_eq!(follower.persistent.hard_state.current_term, Term(1));
    assert_eq!(follower.volatile.leader_id, Some(1));
    assert_eq!(
        follower.outbox,
        vec![Envelope {
            from: 2,
            to: 1,
            message: append_results(1, true, 1),
        }]
    );
    assert_eq!(follower.persistent.log.last_log_index(), Index(1));
}

// AppendEntries results

#[test]
fn success_acknowledgements_track_the_highest_match_index() {
    // (name, proposals made before the replies, acknowledged match indexes,
    //  want (next_index, match_index) for the replying peer)
    type Case<'a> = (&'a str, usize, &'a [u64], (u64, u64));
    let cases: &[Case] = &[
        (
            "one success sets match and next for that follower only",
            0,
            &[1],
            (2, 1),
        ),
        ("a duplicate success changes nothing", 0, &[1, 1], (2, 1)),
        (
            "an older success never lowers the match index",
            1,
            &[2, 1],
            (3, 2),
        ),
    ];

    for &(name, proposals, matches, want) in cases {
        let mut r = leader();
        for i in 0..proposals {
            r.propose(vec![i as u8]).unwrap();
        }
        r.outbox.clear();
        for &matched in matches {
            r.step(2, append_results(1, true, matched));
        }

        assert_eq!(
            progress(&r, 2),
            (Index(want.0), Index(want.1)),
            "case {name}: replying peer"
        );
        assert_eq!(
            progress(&r, 3),
            (Index(1), Index(0)),
            "case {name}: other peer untouched"
        );
        assert!(r.outbox.is_empty(), "case {name}: no messages");
    }
}

#[test]
fn a_failed_acknowledgement_steps_next_index_back_and_resends() {
    let mut r = leader();
    r.propose(vec![1]).unwrap();
    set_progress(&mut r, 2, 3, 0);
    r.outbox.clear();

    r.step(2, append_results(1, false, 0));
    assert_eq!(progress(&r, 2), (Index(2), Index(0)), "one failure");
    let msg = leader_heartbeat_msg(1, 1, 1, vec![entry(1)]);
    assert_eq!(r.outbox, vec![envelope(2, msg)], "one failure: resend");

    r.step(2, append_results(1, false, 0));
    assert_eq!(progress(&r, 2).0, Index(1), "two failures");
    r.outbox.clear();
    r.step(2, append_results(1, false, 0));
    assert_eq!(progress(&r, 2).0, Index(1), "three failures");
    assert!(r.outbox.is_empty(), "three failures: nothing to resend");

    // next_index already at match + 1 cannot be stepped back any further.
    let mut r = leader();
    set_progress(&mut r, 2, 2, 1);
    r.step(2, append_results(1, false, 0));
    assert_eq!(progress(&r, 2), (Index(2), Index(1)), "at match + 1");
    assert!(r.outbox.is_empty(), "at match + 1: nothing to resend");
}

#[test]
fn replies_with_an_older_term_or_from_an_unknown_node_are_ignored() {
    // An older term is ignored.
    let mut r = leader();
    r.persistent.hard_state.current_term = Term(2);
    r.step(2, append_results(1, true, 1));
    assert_eq!(progress(&r, 2), (Index(1), Index(0)), "older term: peer 2");
    assert_eq!(progress(&r, 3), (Index(1), Index(0)), "older term: peer 3");

    // A reply from a node that is not a peer is ignored.
    let mut r = leader();
    r.step(9, append_results(1, true, 1));
    assert_eq!(
        progress(&r, 2),
        (Index(1), Index(0)),
        "unknown node: peer 2"
    );
    assert_eq!(
        progress(&r, 3),
        (Index(1), Index(0)),
        "unknown node: peer 3"
    );

    // A non-leader ignores replies.
    let mut r = Raft::new(config(1)).unwrap();
    r.persistent.hard_state.current_term = Term(1);
    r.step(2, append_results(1, true, 3));
    assert_eq!(
        r.volatile.role,
        Role::Follower,
        "non-leader stays a follower"
    );
    assert!(r.outbox.is_empty(), "non-leader sends nothing");
}

#[test]
fn reply_with_a_higher_term_makes_the_leader_step_down() {
    let mut r = leader();
    r.step(2, append_results(5, false, 0));
    assert_eq!(r.volatile.role, Role::Follower);
    assert_eq!(r.current_term(), Term(5));
}

#[test]
fn reply_claiming_a_huge_match_index_is_clamped_to_the_leaders_log() {
    let mut r = leader();
    r.step(2, append_results(1, true, 1_000_000_000));
    assert_eq!(progress(&r, 2).1, r.persistent.log.last_log_index());

    r.broadcast_append_entries();
}

// ready() and advance()

#[test]
fn ready_reports_state_once_and_clears_the_outbox() {
    // A fresh node has nothing to report.
    let mut r = Raft::new(config(1)).unwrap();
    let rd = r.ready();
    assert_eq!(rd.hard_state, None, "fresh: hard state");
    assert_eq!(rd.entries_from, Index(1), "fresh: entries from");
    assert!(rd.entries.is_empty(), "fresh: entries");
    assert!(rd.messages.is_empty(), "fresh: messages");
    assert!(rd.committed_entries.is_empty(), "fresh: committed entries");

    // An election produces the hard state and the vote requests.
    r.start_election();
    let first = r.ready();
    assert_eq!(
        first.hard_state,
        Some(HardState {
            current_term: Term(1),
            voted_for: Some(1),
        }),
        "election: hard state"
    );
    assert_eq!(first.messages.len(), 2, "election: request votes");

    // Hard state repeats until advance, but messages are only taken once.
    let second = r.ready();
    assert_eq!(first.hard_state, second.hard_state, "hard state repeats");
    assert!(second.hard_state.is_some(), "hard state repeats: some");
    assert!(second.messages.is_empty(), "messages are not repeated");
    assert!(r.outbox.is_empty(), "ready takes the outbox");
}

#[test]
fn advance_clears_hard_state_and_saves_nothing_without_entries() {
    let mut r = Raft::new(config(1)).unwrap();
    let rd = r.ready();
    r.advance(&rd);
    assert_eq!(
        r.persistent.log.unstable_from(),
        Index(1),
        "nothing to save"
    );

    r.start_election();
    let rd = r.ready();
    r.advance(&rd);
    assert_eq!(r.ready().hard_state, None, "cleared after advancing");

    r.start_election();
    assert_eq!(
        r.ready().hard_state,
        Some(HardState {
            current_term: Term(2),
            voted_for: Some(1),
        }),
        "reported again once it changes"
    );
}

#[test]
fn last_applied_follows_the_commit_index_forwards_only() {
    // Advancing never moves last_applied past the commit index.
    let mut r = Raft::new(config(1)).unwrap();
    r.step(2, append_from_msg(2, 1, 0, 0, vec![entry(1), entry(1)], 0));
    let rd = r.ready();
    r.advance(&rd);

    r.step(2, append_from_msg(2, 1, 2, 1, vec![], 2));
    let rd = r.ready();
    for i in 0..3 {
        r.advance(&rd);
        assert_eq!(
            r.volatile.last_applied, r.volatile.commit_index,
            "repeat {i}: last applied is capped by the commit index"
        );
    }

    // A stale Ready never moves last_applied backwards.
    let mut r = Raft::new(config(1)).unwrap();
    r.step(
        2,
        append_from_msg(2, 1, 0, 0, vec![entry(1), entry(1), entry(1)], 2),
    );
    let applied = r.ready();
    r.advance(&applied);
    assert_eq!(
        r.volatile.last_applied,
        Index(2),
        "applied to the commit index"
    );

    let first = r.ready();
    assert_eq!(first.applied_to, Index(2), "first ready");
    r.advance(&first);

    r.step(2, append_from_msg(2, 1, 3, 1, vec![], 3));
    let second = r.ready();
    assert_eq!(second.applied_to, Index(3), "second ready");
    r.advance(&second);
    assert_eq!(
        r.volatile.last_applied,
        Index(3),
        "after the second advance"
    );

    r.advance(&first);
    assert_eq!(
        r.volatile.last_applied,
        Index(3),
        "stale advance is ignored"
    );
}

#[test]
fn changes_are_reported_for_saving_before_the_reply() {
    // Granting a vote is reported for saving before the reply is sent.
    let mut r = Raft::new(config(1)).unwrap();
    r.step(2, request_vote(1, 2, 0, 0));
    let rd = r.ready();
    assert_eq!(
        rd.hard_state,
        Some(HardState {
            current_term: Term(1),
            voted_for: Some(2),
        }),
        "vote: hard state"
    );
    assert_eq!(
        rd.messages,
        vec![envelope(2, vote_results(1, true))],
        "vote: reply"
    );

    // The new leader's noop is reported for saving.
    let mut r = Raft::new(config(1)).unwrap();
    r.persistent.hard_state.current_term = Term(1);
    r.become_leader();
    let rd = r.ready();
    assert_eq!(rd.entries_from, Index(1), "noop: entries from");
    assert_eq!(rd.entries, vec![noop(1)], "noop: entries");
}

// log entries

#[test]
fn entry_reporting_is_scoped_to_what_has_not_been_advanced() {
    let mut r = Raft::new(config(1)).unwrap();
    let msg = append_from_msg(2, 1, 0, 0, vec![entry(1), entry(1)], 0);
    r.step(2, msg.clone());

    // Everything is reported, and reported again until advance.
    let rd = r.ready();
    assert_eq!(rd.entries_from, Index(1), "first: entries from");
    assert_eq!(rd.entries, vec![entry(1), entry(1)], "first: entries");
    let again = r.ready();
    assert_eq!(
        again.entries,
        vec![entry(1), entry(1)],
        "before advance: repeats"
    );

    r.advance(&rd);
    let next = r.ready();
    assert_eq!(next.entries_from, Index(3), "after advance: entries from");
    assert!(next.entries.is_empty(), "after advance: nothing pending");

    // Only entries added after the advance are reported.
    r.step(2, append_from_msg(2, 1, 2, 1, vec![entry(1)], 0));
    let rd = r.ready();
    assert_eq!(rd.entries_from, Index(3), "new entry: entries from");
    assert_eq!(rd.entries, vec![entry(1)], "new entry: entries");
    r.advance(&rd);

    // A duplicate of an already stored message reports no new entries.
    r.step(2, msg);
    let rd = r.ready();
    assert_eq!(rd.entries_from, Index(4), "duplicate: entries from");
    assert!(rd.entries.is_empty(), "duplicate: no new entries");
}

#[test]
fn conflict_reports_the_replacement_range_from_the_conflict_index() {
    let mut r = raft_with_log(&[1, 1, 1]);
    let rd = r.ready();
    r.advance(&rd);

    r.step(2, append_from_msg(2, 2, 1, 1, vec![entry(2), entry(2)], 0));
    let rd = r.ready();
    assert_eq!(rd.entries_from, Index(2));
    assert_eq!(rd.entries, vec![entry(2), entry(2)]);
}

// committed entries

#[test]
fn committed_entries_are_reported_until_advance() {
    // Nothing is applied when nothing is committed.
    let mut r = Raft::new(config(1)).unwrap();
    r.step(2, append_from_msg(2, 1, 0, 0, vec![entry(1)], 0));
    assert!(r.ready().committed_entries.is_empty(), "nothing committed");

    // Committed entries are the ones up to the commit index, repeated until advance.
    let mut r = Raft::new(config(1)).unwrap();
    r.step(
        2,
        append_from_msg(2, 2, 0, 0, vec![entry(1), entry(1), entry(2)], 2),
    );
    let first = r.ready();
    assert_eq!(
        first.committed_entries,
        vec![entry(1), entry(1)],
        "up to the commit index"
    );
    let second = r.ready();
    assert_eq!(
        second.committed_entries, first.committed_entries,
        "repeats until advance"
    );

    r.advance(&first);
    assert_eq!(
        r.volatile.last_applied,
        Index(2),
        "advance moves last applied"
    );
    assert!(
        r.ready().committed_entries.is_empty(),
        "nothing left to apply"
    );

    // Only newly committed entries follow.
    r.step(2, append_from_msg(2, 2, 3, 2, vec![], 3));
    let rd = r.ready();
    assert_eq!(rd.committed_entries, vec![entry(2)], "only the new commit");
    r.advance(&rd);
    assert_eq!(r.volatile.last_applied, Index(3), "last applied follows");
}

#[test]
fn applied_progress_is_separate_from_saved_progress() {
    let mut r = Raft::new(config(1)).unwrap();
    r.step(2, append_from_msg(2, 1, 0, 0, vec![entry(1), entry(1)], 1));
    let rd = r.ready();
    r.advance(&rd);
    assert_eq!(r.volatile.last_applied, Index(1));
    assert_eq!(r.persistent.log.unstable_from(), Index(3));
}

// propose

#[test]
fn propose_is_rejected_with_the_leader_hint_when_not_the_leader() {
    // (name, become a candidate first, want leader hint)
    let cases: &[(&str, bool, Option<NodeId>)] = &[
        ("a follower knows the leader", false, Some(2)),
        ("a candidate has no leader", true, None),
    ];

    for &(name, elect_first, want_leader) in cases {
        let mut r = Raft::new(config(1)).unwrap();
        if elect_first {
            r.start_election();
        } else {
            r.volatile.leader_id = Some(2);
        }
        r.outbox.clear();

        let err = r.propose(vec![1]).unwrap_err();
        assert_eq!(err.leader_id, want_leader, "case {name}: leader hint");
        assert_eq!(
            r.persistent.log.last_log_index(),
            Index(0),
            "case {name}: log"
        );
        assert!(r.outbox.is_empty(), "case {name}: outbox");

        // The error message names the leader hint.
        match want_leader {
            Some(id) => assert!(
                err.to_string().contains(&id.to_string()),
                "case {name}: message"
            ),
            None => assert!(err.to_string().contains("None"), "case {name}: message"),
        }
    }
}

#[test]
fn leader_propose_appends_and_resends_every_entry_per_peer() {
    let mut r = Raft::new(config(1)).unwrap();
    r.persistent.hard_state.current_term = Term(1);
    r.become_leader();
    r.outbox.clear();

    // The first proposal lands after the noop and is sent to every peer.
    assert_eq!(r.propose(vec![7]), Ok(Index(2)), "first proposal index");
    assert_eq!(
        r.persistent.log.entry_at(Index(2)),
        Some(&Entry {
            term: Term(1),
            command: Command::Data(vec![7]),
        }),
        "first proposal entry"
    );
    let e7 = Entry {
        term: Term(1),
        command: Command::Data(vec![7]),
    };
    let msg = leader_heartbeat_msg(1, 0, 0, vec![noop(1), e7]);
    assert_eq!(
        r.outbox,
        vec![envelope(2, msg.clone()), envelope(3, msg)],
        "first proposal messages"
    );

    // The second proposal resends every entry until a follower acknowledges.
    r.outbox.clear();
    assert_eq!(r.propose(vec![8]), Ok(Index(3)), "second proposal index");
    assert_eq!(
        r.persistent.log.entry_at(Index(3)),
        Some(&Entry {
            term: Term(1),
            command: Command::Data(vec![8]),
        }),
        "second proposal entry"
    );
    let e7 = Entry {
        term: Term(1),
        command: Command::Data(vec![7]),
    };
    let e8 = Entry {
        term: Term(1),
        command: Command::Data(vec![8]),
    };
    let msg = leader_heartbeat_msg(1, 0, 0, vec![noop(1), e7, e8]);
    assert_eq!(
        r.outbox,
        vec![envelope(2, msg.clone()), envelope(3, msg)],
        "second proposal messages"
    );
}

// commit rule

#[test]
fn a_single_node_commits_immediately() {
    let cfg = Config {
        peers: vec![],
        ..config(1)
    };
    let mut r = Raft::new(cfg).unwrap();
    r.start_election();
    assert_eq!(
        r.volatile.commit_index,
        Index(1),
        "noop committed on election"
    );
    assert_eq!(r.propose(vec![1]), Ok(Index(2)));
    assert_eq!(
        r.volatile.commit_index,
        Index(2),
        "first proposal committed"
    );
    assert_eq!(r.propose(vec![2]), Ok(Index(3)));
    assert_eq!(
        r.volatile.commit_index,
        Index(3),
        "second proposal committed"
    );
}

#[test]
fn commit_index_is_the_highest_index_a_majority_holds() {
    struct Case<'a> {
        name: &'a str,
        config: Config,
        proposals: &'a [u8],
        acknowledgements: &'a [(NodeId, u64)],
        want_commit: &'a [u64],
    }

    let cases: &[Case] = &[
        Case {
            name: "three nodes commit only after a follower acknowledges",
            config: config(1),
            proposals: &[],
            acknowledgements: &[(2, 1)],
            want_commit: &[1],
        },
        Case {
            name: "the commit index is the highest index a majority holds",
            config: config(1),
            proposals: &[0, 1, 2, 3],
            acknowledgements: &[(2, 3)],
            want_commit: &[3],
        },
        Case {
            name: "five nodes need two followers before committing",
            config: five_node_config(),
            proposals: &[1, 2],
            acknowledgements: &[(2, 3), (3, 3)],
            want_commit: &[0, 3],
        },
        Case {
            name: "four nodes need two follower acks to commit",
            config: four_node_config(),
            proposals: &[],
            acknowledgements: &[(2, 1), (3, 1)],
            want_commit: &[0, 1],
        },
    ];

    for case in cases {
        let mut r = Raft::new(case.config.clone()).unwrap();
        r.persistent.hard_state.current_term = Term(1);
        r.become_leader();
        assert_eq!(
            r.volatile.commit_index,
            Index(0),
            "case {}: nothing committed yet",
            case.name
        );

        for &data in case.proposals {
            r.propose(vec![data]).unwrap();
        }

        for (i, &(peer, matched)) in case.acknowledgements.iter().enumerate() {
            r.step(peer, append_results(1, true, matched));
            assert_eq!(
                r.volatile.commit_index,
                Index(case.want_commit[i]),
                "case {}: commit after acknowledgement {i}",
                case.name
            );
        }
    }
}

#[test]
fn old_term_entries_are_not_committed_until_a_current_term_entry_commits() {
    let mut r = raft_with_log(&[1, 1]);
    r.persistent.hard_state.current_term = Term(2);
    r.become_leader();
    assert_eq!(r.persistent.log.last_log_index(), Index(3), "noop appended");

    // Counting copies of an old-term entry does not commit it.
    r.step(2, append_results(2, true, 2));
    assert_eq!(
        r.volatile.commit_index,
        Index(0),
        "old term entries are not committed"
    );

    // Committing a current-term entry commits the older ones too.
    r.step(2, append_results(2, true, 3));
    assert_eq!(
        r.volatile.commit_index,
        Index(3),
        "older entries commit with it"
    );
}

#[test]
fn leader_commit_index_never_goes_backwards() {
    let mut r = leader();
    r.propose(vec![1]).unwrap();
    r.step(2, append_results(1, true, 2));
    assert_eq!(r.volatile.commit_index, Index(2));

    r.step(2, append_results(1, true, 1));
    r.step(3, append_results(1, true, 1));
    assert_eq!(r.volatile.commit_index, Index(2));
}

#[test]
fn heartbeats_carry_the_new_commit_index_to_followers() {
    let mut r = leader();
    r.step(2, append_results(1, true, 1));
    r.outbox.clear();

    r.broadcast_append_entries();

    assert_eq!(r.outbox.len(), 2);
    for e in &r.outbox {
        let Message::AppendEntries(args) = &e.message else {
            panic!("expected AppendEntries");
        };
        assert_eq!(args.leader_commit, Index(1));
    }
}
