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
    fn valid_config_is_ok() {
        assert_eq!(valid().validate(), Ok(()));
    }

    #[test]
    fn single_node_with_no_peers_is_ok() {
        let c = Config {
            peers: vec![],
            ..valid()
        };
        assert_eq!(c.validate(), Ok(()));
    }

    #[test]
    fn zero_min_election_tick_fails() {
        let c = Config {
            min_election_tick: 0,
            ..valid()
        };
        assert_eq!(c.validate(), Err(ConfigError::ZeroTick));
    }

    #[test]
    fn zero_heartbeat_tick_fails() {
        let c = Config {
            heartbeat_tick: 0,
            ..valid()
        };
        assert_eq!(c.validate(), Err(ConfigError::ZeroTick));
    }

    #[test]
    fn min_equal_to_max_fails() {
        let c = Config {
            min_election_tick: 10,
            max_election_tick: 10,
            ..valid()
        };
        assert_eq!(c.validate(), Err(ConfigError::ElectionRange));
    }

    #[test]
    fn min_greater_than_max_fails() {
        let c = Config {
            min_election_tick: 20,
            max_election_tick: 10,
            ..valid()
        };
        assert_eq!(c.validate(), Err(ConfigError::ElectionRange));
    }

    #[test]
    fn heartbeat_equal_to_min_election_fails() {
        let c = Config {
            heartbeat_tick: 10,
            ..valid()
        };
        assert_eq!(c.validate(), Err(ConfigError::HeartbeatTooLong));
    }

    #[test]
    fn own_id_in_peers_fails() {
        let c = Config {
            peers: vec![2, 1, 3],
            ..valid()
        };
        assert_eq!(c.validate(), Err(ConfigError::SelfInPeers));
    }

    #[test]
    fn duplicate_peer_fails() {
        let c = Config {
            peers: vec![2, 3, 2],
            ..valid()
        };
        assert_eq!(c.validate(), Err(ConfigError::DuplicatePeer));
    }
}
