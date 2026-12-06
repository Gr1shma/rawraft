use std::collections::BTreeSet;

use raft_core::{Envelope, NodeId};

use crate::rng::Rng;

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct Stats {
    pub sent: u64,
    pub delivered: u64,
    pub dropped: u64,
    pub duplicated: u64,
    pub blocked: u64,
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct Faults {
    pub min_delay: u64,
    pub max_delay: u64,
    pub drop_percent: u64,
    pub duplicate_percent: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct Pending {
    deliver_at: u64,
    envelope: Envelope,
}

#[derive(Debug)]
pub struct Network {
    pending: Vec<Pending>,
    now: u64,
    faults: Faults,
    rng: Rng,
    blocked: BTreeSet<(NodeId, NodeId)>,
    stats: Stats,
}

impl Network {
    pub fn new(rng: Rng, faults: Faults) -> Self {
        assert!(faults.min_delay <= faults.max_delay);
        assert!(faults.drop_percent <= 100);
        assert!(faults.duplicate_percent <= 100);
        Network {
            pending: Vec::new(),
            now: 0,
            faults,
            rng,
            blocked: BTreeSet::new(),
            stats: Stats::default(),
        }
    }

    pub fn tick(&mut self) {
        self.now += 1;
    }

    pub fn stats(&self) -> &Stats {
        &self.stats
    }

    pub fn send(&mut self, envelope: Envelope) {
        self.stats.sent += 1;

        if self.blocked.contains(&(envelope.from, envelope.to)) {
            self.stats.blocked += 1;
            return;
        }

        if self.rng.below(100) < self.faults.drop_percent {
            self.stats.dropped += 1;
            return;
        }
        let copies = if self.rng.below(100) < self.faults.duplicate_percent {
            self.stats.duplicated += 1;
            2
        } else {
            1
        };

        for _ in 0..copies {
            let delay = self.faults.min_delay
                + self
                    .rng
                    .below(self.faults.max_delay - self.faults.min_delay + 1);
            self.pending.push(Pending {
                deliver_at: self.now + delay,
                envelope: envelope.clone(),
            });
        }
    }

    pub fn next_due(&mut self) -> Option<Envelope> {
        let now = self.now;
        loop {
            let best = self
                .pending
                .iter()
                .enumerate()
                .filter(|(_, p)| p.deliver_at <= now)
                .min_by_key(|(_, p)| p.deliver_at)
                .map(|(i, _)| i)?;

            let entry = self.pending.remove(best);

            if self
                .blocked
                .contains(&(entry.envelope.from, entry.envelope.to))
            {
                self.stats.blocked += 1;
                continue;
            }

            self.stats.delivered += 1;
            return Some(entry.envelope);
        }
    }

    pub fn partition(&mut self, group_a: &[NodeId], group_b: &[NodeId]) {
        for &a in group_a {
            for &b in group_b {
                self.blocked.insert((a, b));
                self.blocked.insert((b, a)); // both directions
            }
        }
    }

    pub fn heal(&mut self) {
        self.blocked.clear();
    }

    pub fn pending_len(&self) -> usize {
        self.pending.len()
    }
}

#[cfg(test)]
mod tests {
    use raft_core::{Message, Term, message::RequestVoteResults};

    use super::*;

    fn env(from: NodeId, to: NodeId) -> Envelope {
        Envelope {
            from,
            to,
            message: Message::RequestVoteResults(RequestVoteResults {
                term: Term(1),
                vote_granted: true,
            }),
        }
    }

    fn net(faults: Faults, seed: u64) -> Network {
        Network::new(Rng::new(seed), faults)
    }

    fn drain(n: &mut Network, ticks: usize) -> Vec<NodeId> {
        let mut order = Vec::new();
        for _ in 0..ticks {
            n.tick();
            while let Some(e) = n.next_due() {
                order.push(e.to);
            }
        }

        order
    }

    #[test]
    fn delivery_honours_delay_and_send_order() {
        let mut n = net(Faults::default(), 1);
        n.send(env(1, 2));
        n.send(env(1, 3));
        assert_eq!(
            n.next_due().unwrap().to,
            2,
            "no faults: first in send order"
        );
        assert_eq!(n.next_due().unwrap().to, 3, "no faults: second");
        assert!(n.next_due().is_none(), "no faults: nothing left");

        let faults = Faults {
            min_delay: 3,
            max_delay: 3,
            ..Faults::default()
        };
        let mut n = net(faults, 1);
        n.send(env(1, 2));
        assert!(n.next_due().is_none(), "delay: not due yet");
        n.tick();
        n.tick();
        assert!(n.next_due().is_none(), "delay: still not due");
        n.tick();
        assert!(n.next_due().is_some(), "delay: due on the third tick");
    }

    #[test]
    fn extreme_drop_and_duplicate_rates() {
        let drop_all = Faults {
            drop_percent: 100,
            ..Faults::default()
        };
        let mut n = net(drop_all, 1);
        for _ in 0..10 {
            n.send(env(1, 2));
        }
        assert!(n.next_due().is_none(), "drop all: nothing delivered");
        assert_eq!(n.stats().dropped, 10, "drop all: dropped");
        assert_eq!(n.stats().sent, 10, "drop all: sent");

        let duplicate_all = Faults {
            duplicate_percent: 100,
            ..Faults::default()
        };
        let mut n = net(duplicate_all, 1);
        for _ in 0..5 {
            n.send(env(1, 2));
        }
        assert_eq!(drain(&mut n, 1).len(), 10, "duplicate all: deliveries");
        assert_eq!(n.stats().duplicated, 5, "duplicate all: duplicated");
    }

    #[test]
    fn partition_blocks_both_directions_until_healed() {
        let mut n = net(Faults::default(), 1);
        n.partition(&[1], &[2, 3]);
        n.send(env(1, 2));
        n.send(env(3, 1));
        n.send(env(2, 3));
        assert_eq!(n.stats().blocked, 2, "crossing messages are blocked");
        assert_eq!(
            n.next_due().unwrap().to,
            3,
            "same-group message is delivered"
        );
        assert!(n.next_due().is_none(), "nothing else is delivered");

        n.heal();
        n.send(env(1, 2));
        assert!(n.next_due().is_some(), "after heal: delivered");

        let faults = Faults {
            min_delay: 3,
            max_delay: 3,
            ..Faults::default()
        };
        let mut n = net(faults, 1);
        n.send(env(1, 2));
        n.partition(&[1], &[2]);
        assert!(drain(&mut n, 5).is_empty(), "already in flight: blocked");
        assert_eq!(n.stats().blocked, 1, "already in flight: blocked count");
    }

    #[test]
    fn every_message_is_accounted_for() {
        let faults = Faults {
            min_delay: 0,
            max_delay: 5,
            drop_percent: 20,
            duplicate_percent: 20,
        };
        let mut n = net(faults, 9);
        for i in 0..300 {
            n.send(env(1, 2));
            if i % 3 == 0 {
                n.tick();
            }
            while n.next_due().is_some() {}
        }
        let s = n.stats();
        assert!(s.dropped > 0 && s.duplicated > 0);
        assert_eq!(
            s.sent + s.duplicated,
            s.delivered + s.dropped + s.blocked + n.pending_len() as u64
        );
    }

    #[test]
    fn wide_delays_reorder_messages_for_some_seed() {
        let faults = Faults {
            min_delay: 0,
            max_delay: 10,
            ..Faults::default()
        };
        let reordered = (0..50).any(|seed| {
            let mut n = net(faults.clone(), seed);
            n.send(env(1, 2));
            n.send(env(1, 3));
            drain(&mut n, 20) == vec![3, 2]
        });
        assert!(reordered);
    }

    #[test]
    fn same_seed_gives_same_delivery_order_and_stats() {
        let faults = Faults {
            min_delay: 0,
            max_delay: 5,
            drop_percent: 20,
            duplicate_percent: 20,
        };
        let run = |seed| {
            let mut n = net(faults.clone(), seed);
            for i in 0..50 {
                n.send(env(1, 2 + i % 3));
            }
            (drain(&mut n, 20), n.stats().clone())
        };
        assert_eq!(run(7), run(7));
    }
}
