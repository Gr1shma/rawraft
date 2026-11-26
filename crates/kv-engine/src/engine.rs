use crate::{Command, Response};

pub trait Engine {
    fn apply(&mut self, command: Command) -> Response;
}
