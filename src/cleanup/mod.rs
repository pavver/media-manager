//! Automatic cleanup: the rules an application sets and the pure function that picks what to delete.

mod plan;
mod rule;
#[cfg(test)]
mod tests;

#[cfg(feature = "store")]
pub(crate) use plan::still_chosen;
pub use plan::{Deletion, Plan, PlanInput, Unmet, plan};
pub use rule::{Copies, Criteria, Filter, Guard, OrderBy, Policy, Rule, Trigger};
