# AGENTS.md — Media Manager instructions.
Each sentence on a new line.

## Development Rules
- Do not commit directly to `main` or `master`.
- Use feature branches.
- Commit messages must follow Conventional Commits in Ukrainian.
- Keep warnings clean.
- Run `cargo clippy` and `cargo fmt` after changes.

## Tech stack
- SQLite/PostgreSQL/MySQL through Sea-ORM.
- Dynamic local HTTP loopback server.
- MPSC command queue for download stream priority.
