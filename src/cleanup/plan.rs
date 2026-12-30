//! Picks the files to delete. Pure: it gets the files and the clock and touches nothing.

use super::Filter;
use super::rule::{Criteria, OrderBy, Policy, Rule, Trigger};
use crate::types::{Category, FileId, FileInfo, Ownership};
use std::cmp::Ordering;
use std::collections::{HashMap, HashSet};
use std::time::Duration;

pub struct PlanInput<'a> {
    pub files: &'a [FileInfo],
    /// Files being read, downloaded or written now.
    pub in_use: &'a HashSet<FileId>,
    /// Milliseconds since the Unix epoch.
    pub now: i64,
    pub free_space: u64,
    pub criteria: Option<&'a dyn Criteria>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Deletion {
    /// Files derived from this one go with it.
    pub id: FileId,
    pub rule: String,
    /// Bytes this frees, derived files included.
    pub bytes: u64,
}

/// A limit that still does not hold, because the rest of its files are protected.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Unmet {
    pub rule: String,
    /// Bytes, or files for `Trigger::Count`, above the limit.
    pub excess: u64,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Plan {
    pub deletions: Vec<Deletion>,
    pub unmet: Vec<Unmet>,
}

/// Apply the rules one after another; a later rule sees what the earlier ones deleted.
pub fn plan(policy: &Policy, input: &PlanInput<'_>) -> Plan {
    let mut planner = Planner::new(policy, input);
    for rule in &policy.rules {
        planner.apply(rule);
    }
    planner.plan
}

struct Planner<'a> {
    input: &'a PlanInput<'a>,
    by_id: HashMap<FileId, usize>,
    children: HashMap<FileId, Vec<usize>>,
    gone: Vec<bool>,
    freed: u64,
    category_limits: HashMap<&'a Category, u64>,
    plan: Plan,
}

impl<'a> Planner<'a> {
    fn new(policy: &'a Policy, input: &'a PlanInput<'a>) -> Self {
        let mut children: HashMap<FileId, Vec<usize>> = HashMap::new();
        for (index, file) in input.files.iter().enumerate() {
            if let Some(parent) = file.attrs.parent {
                children.entry(parent).or_default().push(index);
            }
        }
        Self {
            input,
            by_id: input
                .files
                .iter()
                .enumerate()
                .map(|(i, f)| (f.id, i))
                .collect(),
            children,
            gone: vec![false; input.files.len()],
            freed: 0,
            category_limits: policy.rules.iter().filter_map(category_limit).collect(),
            plan: Plan::default(),
        }
    }

    fn apply(&mut self, rule: &Rule) {
        let selected: Vec<usize> = (0..self.input.files.len())
            .filter(|&i| !self.gone[i] && self.is_about(rule, i))
            .collect();
        let mut candidates: Vec<usize> = selected
            .iter()
            .copied()
            .filter(|&i| self.is_due(rule, i) && self.is_deletable(rule, i))
            .collect();
        candidates.sort_by(|&a, &b| self.compare(rule, None, a, b));
        let refill = rule.order.contains(&OrderBy::FullestCategory);

        if rule.trigger.is_time() {
            for index in candidates {
                if !self.gone[index] {
                    self.delete(rule, index);
                }
            }
            return;
        }
        while let Some(excess) = self.excess(rule, &selected) {
            candidates.retain(|&i| !self.gone[i]);
            if refill {
                let used = self.category_use();
                candidates.sort_by(|&a, &b| self.compare(rule, Some(&used), a, b));
            }
            let Some(&first) = candidates.first() else {
                self.plan.unmet.push(Unmet {
                    rule: rule.name.clone(),
                    excess,
                });
                return;
            };
            self.delete(rule, first);
        }
    }

    /// How far the files of the rule are above its limit; `None` when the limit holds.
    fn excess(&self, rule: &Rule, selected: &[usize]) -> Option<u64> {
        let left = selected.iter().filter(|&&i| !self.gone[i]);
        let (value, limit) = match rule.trigger {
            Trigger::TotalBytes(max) => (left.map(|&i| self.input.files[i].loaded).sum(), max),
            Trigger::Count(max) => (left.count() as u64, max),
            Trigger::FreeSpaceBelow(min) => (min, self.input.free_space.saturating_add(self.freed)),
            Trigger::Age(_) | Trigger::Idle(_) | Trigger::SinceConsumed(_) => return None,
        };
        (value > limit).then(|| value - limit)
    }

    fn is_about(&self, rule: &Rule, index: usize) -> bool {
        let file = &self.input.files[index];
        file.ownership == Ownership::Managed
            && rule.copies.include(file.sole_copy)
            && rule.select.matches(file, self.input.criteria)
    }

    fn is_due(&self, rule: &Rule, index: usize) -> bool {
        let file = &self.input.files[index];
        let passed = |since: i64, wait: Duration| {
            u128::from(self.input.now.saturating_sub(since).max(0) as u64) >= wait.as_millis()
        };
        let due = match rule.trigger {
            Trigger::Age(wait) => passed(file.created_at, wait),
            Trigger::Idle(wait) => passed(file.accessed_at, wait),
            Trigger::SinceConsumed(wait) => file.consumed_at.is_some_and(|at| passed(at, wait)),
            Trigger::TotalBytes(_) | Trigger::Count(_) | Trigger::FreeSpaceBelow(_) => true,
        };
        due && passed(file.created_at, rule.guard.min_age)
            && passed(file.accessed_at, rule.guard.min_idle)
    }

    /// A file goes together with everything derived from it, so nothing in that group may be
    /// protected, and no file above it may be locked.
    fn is_deletable(&self, rule: &Rule, index: usize) -> bool {
        let group_is_free = self.group(index).into_iter().all(|i| {
            let file = &self.input.files[i];
            file.ownership == Ownership::Managed
                && !file.locked
                && rule.copies.include(file.sole_copy)
                && !self.input.in_use.contains(&file.id)
        });
        group_is_free && !self.has_locked_ancestor(index)
    }

    fn has_locked_ancestor(&self, index: usize) -> bool {
        let mut parent = self.input.files[index].attrs.parent;
        while let Some(&above) = parent.and_then(|id| self.by_id.get(&id)) {
            if self.input.files[above].locked {
                return true;
            }
            parent = self.input.files[above].attrs.parent;
        }
        false
    }

    /// The file and everything derived from it that is still there.
    fn group(&self, index: usize) -> Vec<usize> {
        let mut group = vec![index];
        let mut next = 0;
        while let Some(&member) = group.get(next) {
            next += 1;
            let derived = self.children.get(&self.input.files[member].id);
            group.extend(derived.into_iter().flatten().filter(|&&i| !self.gone[i]));
        }
        group
    }

    fn delete(&mut self, rule: &Rule, index: usize) {
        let mut bytes = 0;
        for member in self.group(index) {
            self.gone[member] = true;
            bytes += self.input.files[member].loaded;
        }
        self.freed += bytes;
        self.plan.deletions.push(Deletion {
            id: self.input.files[index].id,
            rule: rule.name.clone(),
            bytes,
        });
    }

    fn category_use(&self) -> HashMap<&'a Category, u64> {
        let mut used = HashMap::new();
        for (file, _) in self
            .input
            .files
            .iter()
            .zip(&self.gone)
            .filter(|(_, gone)| !**gone)
        {
            *used.entry(&file.attrs.category).or_default() += file.loaded;
        }
        used
    }

    /// `Less` when `a` goes before `b`.
    fn compare(
        &self,
        rule: &Rule,
        used: Option<&HashMap<&'a Category, u64>>,
        a: usize,
        b: usize,
    ) -> Ordering {
        let (a, b) = (&self.input.files[a], &self.input.files[b]);
        let by_criteria = rule.order.iter().map(|order| match order {
            OrderBy::Oldest => a.created_at.cmp(&b.created_at),
            OrderBy::LeastRecentlyUsed => a.accessed_at.cmp(&b.accessed_at),
            OrderBy::Largest => b.loaded.cmp(&a.loaded),
            OrderBy::Smallest => a.loaded.cmp(&b.loaded),
            OrderBy::ReplaceableFirst => a.sole_copy.cmp(&b.sole_copy),
            OrderBy::ConsumedFirst => b.consumed_at.is_some().cmp(&a.consumed_at.is_some()),
            OrderBy::FullestCategory => used.map_or(Ordering::Equal, |used| {
                self.fill(used, &b.attrs.category)
                    .total_cmp(&self.fill(used, &a.attrs.category))
            }),
            OrderBy::Custom(name) => self
                .input
                .criteria
                .map_or(Ordering::Equal, |c| c.compare(name, a, b)),
        });
        by_criteria
            .fold(Ordering::Equal, Ordering::then)
            .then_with(|| a.id.cmp(&b.id))
    }

    /// The part of its limit a category takes; -1 for a category without a limit.
    fn fill(&self, used: &HashMap<&Category, u64>, category: &Category) -> f64 {
        match self.category_limits.get(category) {
            Some(&limit) => used.get(category).copied().unwrap_or(0) as f64 / limit.max(1) as f64,
            None => -1.0,
        }
    }
}

fn category_limit(rule: &Rule) -> Option<(&Category, u64)> {
    match (&rule.select, rule.trigger) {
        (Filter::Category(category), Trigger::TotalBytes(limit)) => Some((category, limit)),
        _ => None,
    }
}
