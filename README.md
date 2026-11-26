# rawraft

A small key-value store in Rust with Raft written from scratch, plus a server and client for demonstration and testing.

## Roadmap

- [ ] Workspace and KV engine
- [ ] Leader election
- [ ] Deterministic simulator
- [ ] Log replication and commit
- [ ] Persistence and restart
- [ ] Server and CLI client
- [ ] 3-node demo

## Development

Enable the git hooks once per clone:

```bash
git config core.hooksPath .githooks
```

- `pre-commit`: formats and re-stages `.rs` files, then runs clippy
- `pre-push`: runs the tests
- `commit-msg`: checks the conventional commit prefix
