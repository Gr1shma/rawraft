use std::collections::BTreeMap;

use crate::{Command, Engine, Response};

#[derive(Debug, Default, PartialEq, Eq)]
pub struct MemEngine {
    data: BTreeMap<Vec<u8>, Vec<u8>>,
}

impl MemEngine {
    pub fn new() -> Self {
        MemEngine {
            data: BTreeMap::new(),
        }
    }
}

impl Engine for MemEngine {
    fn apply(&mut self, command: Command) -> Response {
        match command {
            Command::Get { key } => Response::Value(self.data.get(&key).cloned()),
            Command::Set { key, value } => {
                self.data.insert(key, value);
                Response::Stored
            }
            Command::Delete { key } => Response::Deleted {
                existed: self.data.remove(&key).is_some(),
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn set(key: &str, value: &str) -> Command {
        Command::Set {
            key: key.into(),
            value: value.into(),
        }
    }

    fn get(key: &str) -> Command {
        Command::Get { key: key.into() }
    }

    fn delete(key: &str) -> Command {
        Command::Delete { key: key.into() }
    }

    fn value(s: &str) -> Response {
        Response::Value(Some(s.into()))
    }

    #[test]
    fn get_missing_returns_none() {
        let mut e = MemEngine::default();
        assert_eq!(e.apply(get("a")), Response::Value(None));
    }

    #[test]
    fn new_is_an_empty_engine() {
        assert_eq!(MemEngine::new(), MemEngine::default());
    }

    #[test]
    fn set_then_get() {
        let mut e = MemEngine::default();
        assert_eq!(e.apply(set("a", "1")), Response::Stored);
        assert_eq!(e.apply(get("a")), value("1"));
    }

    #[test]
    fn set_overwrites() {
        let mut e = MemEngine::default();
        e.apply(set("a", "1"));
        e.apply(set("a", "2"));
        assert_eq!(e.apply(get("a")), value("2"));
    }

    #[test]
    fn empty_value_is_not_missing() {
        let mut e = MemEngine::default();
        e.apply(set("a", ""));
        assert_eq!(e.apply(get("a")), value(""));
    }

    #[test]
    fn delete_reports_existence() {
        let mut e = MemEngine::default();
        e.apply(set("a", "1"));
        assert_eq!(e.apply(delete("a")), Response::Deleted { existed: true });
        assert_eq!(e.apply(delete("a")), Response::Deleted { existed: false });
        assert_eq!(e.apply(get("a")), Response::Value(None));
    }

    #[test]
    fn same_commands_give_same_state() {
        let cmds = vec![set("a", "1"), set("b", "2"), delete("a"), get("b")];
        let (mut x, mut y) = (MemEngine::default(), MemEngine::default());
        for c in cmds {
            assert_eq!(x.apply(c.clone()), y.apply(c));
        }
        assert_eq!(x, y);
    }
}
