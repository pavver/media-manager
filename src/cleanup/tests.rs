use super::*;
use crate::types::{Category, FileAttrs, FileId, FileInfo, FileState, Ownership};
use std::collections::HashSet;
use std::path::PathBuf;
use std::time::Duration;
use uuid::Uuid;

const DAY: i64 = 24 * 60 * 60 * 1000;
const NOW: i64 = 1000 * DAY;

/// File number `n`: `n` days old, never read, 10 bytes.
fn file(n: u64) -> FileInfo {
    let created_at = NOW - n as i64 * DAY;
    FileInfo {
        id: FileId(Uuid::from_u128(n.into())),
        attrs: FileAttrs::default(),
        origin: None,
        version: None,
        ownership: Ownership::Managed,
        path: PathBuf::new(),
        locked: false,
        sole_copy: false,
        size: Some(10),
        loaded: 10,
        state: FileState::Complete,
        last_error: None,
        interrupted: false,
        created_at,
        accessed_at: created_at,
        consumed_at: None,
    }
}

fn of(n: u64, category: Category, loaded: u64) -> FileInfo {
    let mut file = FileInfo { loaded, ..file(n) };
    file.attrs.category = category;
    file
}

fn child(n: u64, parent: u64) -> FileInfo {
    let mut child = file(n);
    child.attrs.parent = Some(file(parent).id);
    child
}

fn rule(select: Filter, trigger: Trigger, order: &[OrderBy]) -> Rule {
    Rule {
        name: "rule".into(),
        select,
        copies: Copies::default(),
        trigger,
        order: order.to_vec(),
        guard: Guard::default(),
    }
}

fn all(trigger: Trigger, order: &[OrderBy]) -> Rule {
    rule(Filter::everything(), trigger, order)
}

fn run(rules: Vec<Rule>, files: &[FileInfo], in_use: &[u64], free_space: u64) -> Plan {
    let in_use: HashSet<FileId> = in_use.iter().map(|&n| file(n).id).collect();
    let input = PlanInput {
        files,
        in_use: &in_use,
        now: NOW,
        free_space,
        criteria: None,
    };
    plan(&Policy { rules }, &input)
}

fn numbers(plan: &Plan) -> Vec<u128> {
    plan.deletions.iter().map(|d| d.id.0.as_u128()).collect()
}

fn deleted(rules: Vec<Rule>, files: &[FileInfo]) -> Vec<u128> {
    numbers(&run(rules, files, &[], u64::MAX))
}

fn days(n: u64) -> Duration {
    Duration::from_millis(n * DAY as u64)
}

#[test]
fn limits_delete_only_as_much_as_needed() {
    let files = [file(1), file(2), file(3), file(4)];
    let bytes = |max| all(Trigger::TotalBytes(max), &[OrderBy::Oldest]);
    assert_eq!(deleted(vec![bytes(40)], &files), [] as [u128; 0]);
    assert_eq!(deleted(vec![bytes(39)], &files), [4]);
    assert_eq!(deleted(vec![bytes(15)], &files), [4, 3, 2]);
    assert_eq!(
        deleted(vec![all(Trigger::Count(3), &[OrderBy::Oldest])], &files),
        [4]
    );
    assert_eq!(
        deleted(vec![all(Trigger::Count(4), &[])], &files),
        [] as [u128; 0]
    );
    let space = all(Trigger::FreeSpaceBelow(100), &[OrderBy::Oldest]);
    assert_eq!(numbers(&run(vec![space.clone()], &files, &[], 85)), [4, 3]);
    assert!(run(vec![space], &files, &[], 100).deletions.is_empty());
}

#[test]
fn time_triggers_delete_all_that_is_due() {
    let mut files = [file(1), file(30), file(31)];
    files[2].accessed_at = NOW;
    files[0].consumed_at = Some(NOW - 2 * DAY);
    let by = |trigger| deleted(vec![all(trigger, &[OrderBy::Oldest])], &files);
    assert_eq!(by(Trigger::Age(days(30))), [31, 30]);
    assert_eq!(by(Trigger::Idle(days(30))), [30]);
    assert_eq!(by(Trigger::SinceConsumed(days(2))), [1]);
    assert_eq!(by(Trigger::SinceConsumed(days(3))), [] as [u128; 0]);
}

#[test]
fn orders_choose_who_goes_first() {
    let mut files = [file(1), file(2), file(3)];
    files[0].loaded = 5;
    files[1].loaded = 7;
    files[2].accessed_at = NOW;
    files[1].sole_copy = true;
    files[0].consumed_at = Some(NOW);
    let order = |order: &[OrderBy]| {
        let mut rule = all(Trigger::Count(0), order);
        rule.copies = Copies::Any;
        deleted(vec![rule], &files)
    };
    assert_eq!(order(&[OrderBy::Oldest]), [3, 2, 1]);
    assert_eq!(order(&[OrderBy::LeastRecentlyUsed]), [2, 1, 3]);
    assert_eq!(order(&[OrderBy::Largest]), [3, 2, 1]);
    assert_eq!(order(&[OrderBy::Smallest]), [1, 2, 3]);
    assert_eq!(
        order(&[OrderBy::ReplaceableFirst, OrderBy::Oldest]),
        [3, 1, 2]
    );
    assert_eq!(order(&[OrderBy::ConsumedFirst, OrderBy::Oldest]), [1, 3, 2]);
}

#[test]
fn sole_copies_are_touched_only_when_the_rule_says_so() {
    let mut files = [file(1), file(2)];
    files[1].sole_copy = true;
    let with = |copies| {
        let mut rule = all(Trigger::Age(Duration::ZERO), &[]);
        rule.copies = copies;
        deleted(vec![rule], &files)
    };
    assert_eq!(with(Copies::default()), [1]);
    assert_eq!(with(Copies::SoleOnly), [2]);
    assert_eq!(with(Copies::Any), [1, 2]);
}

#[test]
fn protected_files_stay_and_count_towards_the_limit() {
    let mut files = [file(1), file(2), file(3), file(4)];
    files[3].locked = true;
    files[1].ownership = Ownership::External;
    let rule = all(Trigger::TotalBytes(5), &[OrderBy::Oldest]);
    let plan = run(vec![rule], &files, &[3], u64::MAX);
    assert_eq!(numbers(&plan), [1]);
    let excess = 15;
    let name = "rule".to_owned();
    assert_eq!(plan.unmet, [Unmet { rule: name, excess }]);
}

#[test]
fn guards_spare_young_and_recently_read_files() {
    let mut files = [file(1), file(5), file(9)];
    files[2].accessed_at = NOW - DAY;
    let mut rule = all(Trigger::Count(0), &[]);
    rule.guard = Guard {
        min_age: days(5),
        min_idle: days(2),
    };
    assert_eq!(deleted(vec![rule], &files), [5]);
}

#[test]
fn derived_files_go_with_their_parent_and_protect_it() {
    let files = [file(10), child(2, 10), child(1, 2)];
    let old = || all(Trigger::Age(days(10)), &[]);
    let plan = run(vec![old()], &files, &[], u64::MAX);
    assert_eq!(numbers(&plan), [10]);
    assert_eq!(plan.deletions[0].bytes, 30);
    assert!(
        run(vec![old()], &files, &[1], u64::MAX)
            .deletions
            .is_empty()
    );

    let change = |change: &dyn Fn(&mut [FileInfo; 3])| {
        let mut files = files.clone();
        change(&mut files);
        deleted(
            vec![all(Trigger::Age(Duration::ZERO), &[OrderBy::Oldest])],
            &files,
        )
    };
    assert_eq!(change(&|_| ()), [10]);
    assert_eq!(change(&|f| f[2].locked = true), [] as [u128; 0]);
    assert_eq!(change(&|f| f[0].locked = true), [] as [u128; 0]);
    // A sole copy blocks what is above it, but not a sibling below.
    assert_eq!(change(&|f| f[1].sole_copy = true), [1]);
}

#[test]
fn the_fullest_category_pays_for_the_common_limit() {
    let audio = || Filter::Category(Category::Audio);
    let video = || Filter::Category(Category::Video);
    let files = [
        of(1, Category::Audio, 40),
        of(2, Category::Audio, 40),
        of(3, Category::Video, 50),
        of(4, Category::Video, 10),
        of(5, Category::Other, 90),
    ];
    // Audio takes 80 of 100 and video 60 of 200, so audio goes until it is below 30%.
    let rules = vec![
        rule(audio(), Trigger::TotalBytes(100), &[]),
        rule(video(), Trigger::TotalBytes(200), &[]),
        all(
            Trigger::TotalBytes(149),
            &[OrderBy::FullestCategory, OrderBy::Oldest],
        ),
    ];
    assert_eq!(deleted(rules, &files), [2, 1, 4]);
}

#[test]
fn a_later_rule_sees_what_an_earlier_one_deleted() {
    let files = [file(1), file(2), file(40)];
    let rules = vec![
        all(Trigger::Age(days(30)), &[]),
        all(Trigger::Count(2), &[OrderBy::Oldest]),
    ];
    assert_eq!(deleted(rules, &files), [40]);
}

#[test]
fn filters_match_what_they_name() {
    let mut subject = of(1, Category::Audio, 10);
    subject.attrs.namespace = "books".into();
    subject.attrs.owner = Some("7".into());
    subject.attrs.tags = vec!["offline".into()];
    subject.origin = Some(crate::types::Origin::new("http", "u"));
    let other = file(2);
    let named = |make: fn(String) -> Filter, text: &str| make(text.to_owned());
    for filter in [
        Filter::Category(Category::Audio),
        named(Filter::Namespace, "books"),
        named(Filter::Owner, "7"),
        named(Filter::Tag, "offline"),
        named(Filter::Source, "http"),
        Filter::Not(Box::new(Filter::Category(Category::Other))),
        Filter::Any(vec![Filter::Consumed, named(Filter::Tag, "offline")]),
        Filter::All(vec![Filter::MinSize(10), named(Filter::Owner, "7")]),
    ] {
        assert!(filter.matches(&subject, None), "{filter:?}");
        assert!(!filter.matches(&other, None), "{filter:?}");
    }
    assert!(Filter::State(FileState::Complete).matches(&other, None));
    assert!(!Filter::State(FileState::Partial).matches(&other, None));
    assert!(Filter::MaxSize(10).matches(&other, None) && !Filter::MaxSize(9).matches(&other, None));
    assert!(!Filter::MinSize(11).matches(&other, None));
    assert!(!Filter::Any(vec![]).matches(&other, None));
}

#[test]
fn a_policy_survives_json_and_defaults_are_safe() {
    let json = r#"{"rules":[{"name":"photos","select":{"Category":"Image"},
        "trigger":{"TotalBytes":1000},"order":["Oldest"]}]}"#;
    let policy: Policy = serde_json::from_str(json).unwrap();
    assert_eq!(policy.rules[0].copies, Copies::Replaceable);
    let again = serde_json::to_string(&policy).unwrap();
    assert_eq!(serde_json::from_str::<Policy>(&again).unwrap(), policy);
}

#[test]
fn a_derived_file_under_guard_protects_its_parent() {
    let mut files = [file(10), child(9, 10)];
    files[1].accessed_at = NOW;
    let mut rule = all(Trigger::Age(days(10)), &[]);
    rule.guard.min_idle = days(1);
    assert!(deleted(vec![rule], &files).is_empty());
}

#[test]
fn files_that_take_no_space_are_not_deleted_for_space() {
    let mut files = [file(1), file(2), file(3)];
    files[2].loaded = 0;
    let bytes = all(Trigger::TotalBytes(10), &[OrderBy::Oldest]);
    assert_eq!(deleted(vec![bytes], &files), [2]);
    let count = all(Trigger::Count(2), &[OrderBy::Oldest]);
    assert_eq!(deleted(vec![count], &files), [3]);
}

#[cfg(feature = "store")]
#[test]
fn a_file_that_changed_since_the_plan_is_spared() {
    let chosen = |rule: &Rule, group: &[FileInfo]| still_chosen(rule, group, NOW, None);
    let rule = rule(
        Filter::State(FileState::Partial),
        Trigger::Age(days(1)),
        &[],
    );
    let mut upload = file(5);
    upload.state = FileState::Partial;
    assert!(chosen(&rule, std::slice::from_ref(&upload)));
    let mut sole_child = child(1, 5);
    sole_child.sole_copy = true;
    assert!(!chosen(&rule, &[upload.clone(), sole_child]));
    let mut kept = upload.clone();
    kept.sole_copy = true;
    assert!(!chosen(&rule, &[kept]));
    upload.state = FileState::Complete;
    assert!(!chosen(&rule, &[upload]));
}
