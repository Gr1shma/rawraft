use std::collections::BTreeMap;

use crate::{Command, Engine, Response};

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct MemEngine {
    data: BTreeMap<Vec<u8>, Vec<u8>>,
}

impl MemEngine {
    pub fn new() -> Self {
        MemEngine {
            data: BTreeMap::new(),
        }
    }

    pub fn clone_state(&self) -> Self {
        self.clone()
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
    fn apply_returns_the_documented_response_for_each_command() {
        assert_eq!(
            MemEngine::new(),
            MemEngine::default(),
            "new engine is empty"
        );

        // (name, commands in order, expected responses)
        type Case = (&'static str, Vec<Command>, Vec<Response>);
        let cases: &[Case] = &[
            ("get missing", vec![get("a")], vec![Response::Value(None)]),
            (
                "set then get",
                vec![set("a", "1"), get("a")],
                vec![Response::Stored, value("1")],
            ),
            (
                "set overwrites",
                vec![set("a", "1"), set("a", "2"), get("a")],
                vec![Response::Stored, Response::Stored, value("2")],
            ),
            (
                "empty value is not missing",
                vec![set("a", ""), get("a")],
                vec![Response::Stored, value("")],
            ),
            (
                "delete reports existence",
                vec![set("a", "1"), delete("a"), delete("a"), get("a")],
                vec![
                    Response::Stored,
                    Response::Deleted { existed: true },
                    Response::Deleted { existed: false },
                    Response::Value(None),
                ],
            ),
        ];

        for (name, commands, want) in cases {
            let mut e = MemEngine::default();
            for (i, command) in commands.iter().enumerate() {
                assert_eq!(
                    e.apply(command.clone()),
                    want[i],
                    "case {name}: command {i}"
                );
            }
        }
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
