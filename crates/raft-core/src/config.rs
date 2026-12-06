use std::collections::BTreeSet;

use thiserror::Error;

use crate::NodeId;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Config {
    pub id: NodeId,
    pub peers: Vec<NodeId>,
    pub min_election_tick: u64,
    pub max_election_tick: u64,
    pub heartbeat_tick: u64,
    pub seed: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum ConfigError {
    #[error("election and heartbeat ticks must be greater than 0")]
    ZeroTick,
    #[error("min_election_tick must be less than max_election_tick")]
    ElectionRange,
    #[error("heartbeat_tick must be less than min_election_tick")]
    HeartbeatTooLong,
    #[error("peers must not contain this node's own id")]
    SelfInPeers,
    #[error("peers must not contain duplicates")]
    DuplicatePeer,
}

impl Config {
    pub fn validate(&self) -> Result<(), ConfigError> {
        if self.min_election_tick == 0 || self.heartbeat_tick == 0 {
            return Err(ConfigError::ZeroTick);
        }
        if self.min_election_tick >= self.max_election_tick {
            return Err(ConfigError::ElectionRange);
        }
        if self.heartbeat_tick >= self.min_election_tick {
            return Err(ConfigError::HeartbeatTooLong);
        }
        let mut seen = BTreeSet::new();
        for &peer in &self.peers {
            if peer == self.id {
                return Err(ConfigError::SelfInPeers);
            }
            if !seen.insert(peer) {
                return Err(ConfigError::DuplicatePeer);
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn valid() -> Config {
        Config {
            id: 1,
            peers: vec![2, 3],
            min_election_tick: 10,
            max_election_tick: 20,
            heartbeat_tick: 1,
            seed: 42,
        }
    }

    #[test]
    fn validate_accepts_and_rejects_the_documented_configs() {
        // (name, config, expected result)
        let cases: Vec<(&str, Config, Result<(), ConfigError>)> = vec![
            ("valid config is ok", valid(), Ok(())),
            (
                "single node with no peers is ok",
                Config {
                    peers: vec![],
                    ..valid()
                },
                Ok(()),
            ),
            (
                "zero min_election_tick fails",
                Config {
                    min_election_tick: 0,
                    ..valid()
                },
                Err(ConfigError::ZeroTick),
            ),
            (
                "zero heartbeat_tick fails",
                Config {
                    heartbeat_tick: 0,
                    ..valid()
                },
                Err(ConfigError::ZeroTick),
            ),
            (
                "min equal to max fails",
                Config {
                    min_election_tick: 10,
                    max_election_tick: 10,
                    ..valid()
                },
                Err(ConfigError::ElectionRange),
            ),
            (
                "min greater than max fails",
                Config {
                    min_election_tick: 20,
                    max_election_tick: 10,
                    ..valid()
                },
                Err(ConfigError::ElectionRange),
            ),
            (
                "heartbeat equal to min election fails",
                Config {
                    heartbeat_tick: 10,
                    ..valid()
                },
                Err(ConfigError::HeartbeatTooLong),
            ),
            (
                "own id in peers fails",
                Config {
                    peers: vec![2, 1, 3],
                    ..valid()
                },
                Err(ConfigError::SelfInPeers),
            ),
            (
                "duplicate peer fails",
                Config {
                    peers: vec![2, 3, 2],
                    ..valid()
                },
                Err(ConfigError::DuplicatePeer),
            ),
        ];

        for (name, config, want) in cases {
            assert_eq!(config.validate(), want, "case {name}");
        }
    }
}
