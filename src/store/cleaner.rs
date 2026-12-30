//! Runs the cleanup rules: when something changed, and now and then for the rules about time.

use super::event::Event;
use super::remove::{RemoveBy, is_alive, is_in_use};
use super::{Inner, ListQuery, disk, now_ms};
use crate::cleanup::{Deletion, Plan, PlanInput, Policy, Unmet, plan};
use crate::error::Error;
use crate::types::FileId;
use std::collections::HashSet;
use std::sync::{Arc, PoisonError};
use std::time::Duration;
use tokio::time::MissedTickBehavior;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct CleanupReport {
    pub deleted: Vec<Deletion>,
    /// Limits that do not hold because the rest of their files are protected.
    pub unmet: Vec<Unmet>,
}

/// Runs until the store is closed.
pub(super) async fn run(inner: Arc<Inner>, every: Duration) {
    let mut tick = tokio::time::interval(every);
    tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            () = inner.stop.cancelled() => return,
            _ = tick.tick() => {}
            () = inner.cleanup_wanted.notified() => {}
        }
        if let Err(error) = inner.finish_deletions().await {
            tracing::error!(%error, "cannot erase deleted files, will try again");
        }
        if let Err(error) = inner.clean_up().await {
            tracing::error!(%error, "cleanup failed, will try again");
        }
    }
}

impl Inner {
    pub(super) fn set_policy(&self, policy: Policy) -> Result<(), Error> {
        if policy.uses_custom() && self.criteria.is_none() {
            return Err(Error::NoCriteria);
        }
        let mut names = HashSet::new();
        if let Some(rule) = policy.rules.iter().find(|rule| !names.insert(&rule.name)) {
            return Err(Error::DuplicateRule(rule.name.clone()));
        }
        *self.policy.lock().unwrap_or_else(PoisonError::into_inner) = Arc::new(policy);
        self.cleanup_wanted.notify_one();
        Ok(())
    }

    fn policy(&self) -> Arc<Policy> {
        Arc::clone(&self.policy.lock().unwrap_or_else(PoisonError::into_inner))
    }

    pub(super) async fn plan_cleanup(&self) -> Result<Plan, Error> {
        self.plan_by(&self.policy()).await
    }

    async fn plan_by(&self, policy: &Policy) -> Result<Plan, Error> {
        if policy.rules.is_empty() {
            return Ok(Plan::default());
        }
        let files = self.list(&ListQuery::default()).await?;
        let in_use = self.in_use().await;
        let free_space = fs4::available_space(&self.dir).map_err(Error::io(&self.dir))?;
        let input = PlanInput {
            files: &files,
            in_use: &in_use,
            now: now_ms(),
            free_space,
            criteria: self.criteria.as_deref(),
        };
        Ok(plan(policy, &input))
    }

    async fn in_use(&self) -> HashSet<FileId> {
        let mut live = self.live.lock().await;
        live.retain(|_, file| is_alive(file));
        let used = live.iter().filter(|(_, file)| is_in_use(file));
        used.map(|(id, _)| *id).collect()
    }

    pub(super) async fn clean_up(&self) -> Result<CleanupReport, Error> {
        let policy = self.policy();
        let plan = self.plan_by(&policy).await?;
        let mut report = CleanupReport {
            deleted: Vec::new(),
            unmet: plan.unmet,
        };
        for deletion in plan.deletions {
            let Some(rule) = policy.rules.iter().find(|r| r.name == deletion.rule) else {
                continue;
            };
            match self.remove(deletion.id, RemoveBy::Rule(rule.clone())).await {
                Ok(_) => report.deleted.push(deletion),
                // The file was opened, changed or deleted since the plan was made.
                Err(Error::Busy(_) | Error::Locked(_) | Error::NotFound) => {}
                Err(error) => return Err(error),
            }
        }
        self.report_unmet(&report.unmet);
        Ok(report)
    }

    /// Tell about a limit once, not on every run while nothing changes.
    fn report_unmet(&self, unmet: &[Unmet]) {
        let mut told = self.unmet.lock().unwrap_or_else(PoisonError::into_inner);
        for limit in unmet.iter().filter(|limit| !told.contains(&limit.rule)) {
            self.emit(Event::LimitUnmet {
                rule: limit.rule.clone(),
                excess: limit.excess,
            });
        }
        *told = unmet.iter().map(|limit| limit.rule.clone()).collect();
    }

    pub(super) async fn orphans(&self) -> Result<Vec<std::path::PathBuf>, Error> {
        // Under the lock, so that a file being created is either in the index or not there yet.
        let _live = self.live.lock().await;
        let mut known: HashSet<FileId> = HashSet::new();
        known.extend(
            self.index
                .list(&ListQuery::default())
                .await?
                .iter()
                .map(|r| r.info.id),
        );
        known.extend(self.index.deleting().await?.iter().map(|r| r.info.id));
        disk::orphans(&self.dir, &known)
    }
}
