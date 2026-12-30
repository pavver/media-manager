# AGENTS.md — Media Manager instructions.
Each sentence on a new line.

## Development Rules
- Work on `main`.
- Commit and push finished work right away.
- Commit messages must follow Conventional Commits in Ukrainian.
- All documentation is in English.
- Keep warnings clean.
- Run `cargo clippy` and `cargo fmt` after changes.

## Tech stack
- SQLite/PostgreSQL/MySQL through Sea-ORM, each behind its own feature.
- One download task per file; positions of open readers set its order.
- HTTP answers and signed links without a server of its own.
- The reasons and rules of the design are in `docs/design.md`, the map of the code starts at `MAP.md`.
