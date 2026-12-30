# cleanup

Decides what to delete, and touches nothing: the engine runs the plan (`store/cleaner.rs`).

- `mod.rs` - re-exports
- `plan.rs` - the pure planner: files, clock and rules in, deletions out
- `rule.rs` - the rules as serializable data, and the trait for custom criteria
- `tests.rs` - tests of the rules and the planner
