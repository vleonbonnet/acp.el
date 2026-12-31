# AGENTS.md - acp.el

The client of the Agent Client Protocol that agent-shell uses. `FORK.org` describes what this fork adds to upstream and why: read the section of what you change first.

## Commands

- `emacs -Q --batch -L . -l tests/acp-test.el -f ert-run-tests-batch-and-exit`: before merging. Then run the tests of the fork of agent-shell with this checkout, as its `FORK.org` says.

## Conventions

- Keep `acp-subscribe-to-disconnects` and `acp-subscribe-to-handler-errors` compatible. The fork of agent-shell reconnects a shell with them.
- Commit each feature or fix alone, with its tests, and describe it in `FORK.org`.
- Leave private data out of commits, tests and documents: this repository is public.
