use serde::{Deserialize, Serialize};
use thiserror::Error;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Command {
    Get { key: Vec<u8> },
    Set { key: Vec<u8>, value: Vec<u8> },
    Delete { key: Vec<u8> },
}

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum DecodeError {
    #[error("malformed command: {0}")]
    Malformed(#[from] postcard::Error),
    #[error("{0} trailing bytes after the command")]
    TrailingBytes(usize),
}

impl Command {
    pub fn to_bytes(&self) -> Vec<u8> {
        postcard::to_allocvec(self).expect("Command serialization is infallible for our types")
    }

    pub fn from_bytes(bytes: &[u8]) -> Result<Self, DecodeError> {
        let (command, rest) = postcard::take_from_bytes(bytes)?;
        if !rest.is_empty() {
            return Err(DecodeError::TrailingBytes(rest.len()));
        }
        Ok(command)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn samples() -> Vec<(&'static str, Command)> {
        vec![
            ("get", Command::Get { key: b"k".to_vec() }),
            (
                "set",
                Command::Set {
                    key: b"k".to_vec(),
                    value: b"v".to_vec(),
                },
            ),
            ("delete", Command::Delete { key: b"k".to_vec() }),
            (
                "empty key and value",
                Command::Set {
                    key: vec![],
                    value: vec![],
                },
            ),
            (
                "large value",
                Command::Set {
                    key: b"k".to_vec(),
                    value: vec![7; 100_000],
                },
            ),
        ]
    }

    #[test]
    fn every_command_round_trips() {
        for (name, c) in samples() {
            assert_eq!(Command::from_bytes(&c.to_bytes()), Ok(c), "case {name}");
        }
    }

    #[test]
    fn every_strict_prefix_is_rejected() {
        for (name, c) in samples().into_iter().take(4) {
            let bytes = c.to_bytes();
            for n in 0..bytes.len() {
                assert!(
                    Command::from_bytes(&bytes[..n]).is_err(),
                    "case {name}, prefix {n}"
                );
            }
        }
    }

    #[test]
    fn trailing_bytes_are_rejected() {
        let mut bytes = Command::Get { key: b"k".to_vec() }.to_bytes();
        bytes.push(0);
        assert_eq!(
            Command::from_bytes(&bytes),
            Err(DecodeError::TrailingBytes(1))
        );
    }

    #[test]
    fn empty_input_and_unknown_variant_are_rejected() {
        assert!(Command::from_bytes(&[]).is_err());
        assert!(Command::from_bytes(&[0xFF, 0x01]).is_err());
    }

    #[test]
    fn encoding_is_deterministic() {
        let c = Command::Set {
            key: b"a".to_vec(),
            value: b"b".to_vec(),
        };
        assert_eq!(c.to_bytes(), c.to_bytes());
    }

    #[test]
    fn wire_format_is_pinned() {
        assert_eq!(Command::Get { key: b"a".to_vec() }.to_bytes(), [0, 1, b'a']);
        assert_eq!(
            Command::Set {
                key: vec![1],
                value: vec![2, 3]
            }
            .to_bytes(),
            [1, 1, 1, 2, 2, 3]
        );
        assert_eq!(Command::Delete { key: vec![] }.to_bytes(), [2, 0]);
    }
}
