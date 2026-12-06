# rawraft

A small key-value store in Rust with Raft written from scratch, plus a server and client for demonstration and testing.

## Roadmap

### Foundation
- [x] Workspace, CI and git hooks
- [x] Key-value store engine

### Raft core
- [x] Leader election
- [x] Follower log replication
- [x] Leader log replication
- [x] Commit rule

### Deterministic simulator
- [x] Seeded RNG, cluster and election safety check
- [x] Faulty network
- [x] Log and commit safety checks
- [ ] Replicated key-value state check

### Persistence
- [ ] Saving term, vote and log to disk
- [ ] Restart recovery

### Server and client
- [ ] Single-node server
- [ ] Multi-node networking
- [ ] CLI client

### Demo
- [ ] 3-node failover demo

## Development

Enable the git hooks once per clone:

```bash
git config core.hooksPath .githooks
```

- `pre-commit`: formats and re-stages `.rs` files, then runs clippy
- `pre-push`: runs the tests
- `commit-msg`: checks the conventional commit prefix
