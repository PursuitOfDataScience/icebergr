//! Branches and tags, and what the table's current state is.
//!
//! A reference names a snapshot. `main` is the branch that a table is read from and written
//! to, so going back to an earlier state is moving that one.

use extendr_api::prelude::*;
use iceberg::spec::{MAIN_BRANCH, SnapshotReference, SnapshotRetention, TableMetadata};
use iceberg::transaction::ActionCommit;
use iceberg::{TableRequirement, TableUpdate};

use crate::errors::{Kind, RError, RResult};
use crate::maintain::change;
use crate::table::RTable;

/// How long a reference and its snapshots are kept, where the table's settings are not to
/// decide.
#[derive(Clone, Copy)]
struct Keep {
    reference_ms: Option<i64>,
    snapshots_ms: Option<i64>,
    snapshots: Option<i32>,
}

impl Keep {
    /// With what `earlier` says where this says nothing.
    fn or(self, earlier: &SnapshotRetention) -> Keep {
        let (snapshots, snapshots_ms, reference_ms) = match *earlier {
            SnapshotRetention::Branch {
                min_snapshots_to_keep,
                max_snapshot_age_ms,
                max_ref_age_ms,
            } => (min_snapshots_to_keep, max_snapshot_age_ms, max_ref_age_ms),
            SnapshotRetention::Tag { max_ref_age_ms } => (None, None, max_ref_age_ms),
        };
        Keep {
            reference_ms: self.reference_ms.or(reference_ms),
            snapshots_ms: self.snapshots_ms.or(snapshots_ms),
            snapshots: self.snapshots.or(snapshots),
        }
    }
}

fn kind_of(reference: &SnapshotReference) -> &'static str {
    match reference.retention {
        SnapshotRetention::Branch { .. } => "branch",
        SnapshotRetention::Tag { .. } => "tag",
    }
}

/// Point `name` at `reference`, or remove it, if it is still where `table` has it.
fn set(table: &TableMetadata, name: &str, reference: Option<SnapshotReference>) -> ActionCommit {
    let ref_name = name.to_string();
    ActionCommit::new(
        vec![match reference {
            Some(reference) => TableUpdate::SetSnapshotRef {
                ref_name,
                reference,
            },
            None => TableUpdate::RemoveSnapshotRef { ref_name },
        }],
        vec![TableRequirement::RefSnapshotIdMatch {
            r#ref: name.to_string(),
            snapshot_id: table.refs().get(name).map(|r| r.snapshot_id),
        }],
    )
}

/// Make the branch or tag `name`, or with `replace` move the one there is.
#[extendr]
#[allow(clippy::too_many_arguments)]
fn rs_set_ref(
    tbl: ExternalPtr<RTable>,
    name: &str,
    kind: &str,
    snapshot_id: &str,
    keep_ref_ms: Nullable<f64>,
    keep_snapshots_ms: Nullable<f64>,
    keep_snapshots: Nullable<i32>,
    replace: bool,
) -> RResult<ExternalPtr<RTable>> {
    let snapshot_id = tbl.resolve_snapshot(snapshot_id)?;
    let ms = |n: Nullable<f64>| n.into_option().map(|n| n as i64);
    let keep = Keep {
        reference_ms: ms(keep_ref_ms),
        snapshots_ms: ms(keep_snapshots_ms),
        snapshots: keep_snapshots.into_option(),
    };
    let (name, is_tag) = (name.to_string(), kind == "tag");
    let kind = if is_tag { "tag" } else { "branch" };
    let what = format!("could not create the {kind} {name:?}");
    change(&tbl, &what, move |table| {
        let there = table.refs().get(&name);
        if name == MAIN_BRANCH && (is_tag || there.is_some()) {
            return Err(RError::new(
                "\"main\" is the branch that the table is read from and written to.\nChoose \
                 another name, or use icebergr_rollback() to move it to an earlier snapshot.",
            ));
        }
        let keep = match there {
            Some(there) if !replace => {
                return Err(RError::new(format!(
                    "the table already has a {} {name:?}, at snapshot {}.\nUse `replace = TRUE` \
                     to move it.",
                    kind_of(there),
                    there.snapshot_id
                ))
                .with_kind(Kind::AlreadyExists));
            }
            Some(there) if kind_of(there) != kind => {
                return Err(RError::new(format!(
                    "{name:?} is a {} and cannot become a {kind}.\nDrop it first, with \
                     icebergr_drop_ref().",
                    kind_of(there)
                )));
            }
            Some(there) => keep.or(&there.retention),
            None => keep,
        };
        if table.snapshot_by_id(snapshot_id).is_none() {
            return Err(expired(snapshot_id));
        }
        let retention = if is_tag {
            SnapshotRetention::Tag {
                max_ref_age_ms: keep.reference_ms,
            }
        } else {
            SnapshotRetention::Branch {
                min_snapshots_to_keep: keep.snapshots,
                max_snapshot_age_ms: keep.snapshots_ms,
                max_ref_age_ms: keep.reference_ms,
            }
        };
        let reference = SnapshotReference::new(snapshot_id, retention);
        Ok((there != Some(&reference)).then(|| set(table, &name, Some(reference))))
    })
}

fn expired(snapshot_id: i64) -> RError {
    RError::new(format!(
        "snapshot {snapshot_id} is not in the table any more: another writer has expired it."
    ))
    .with_kind(Kind::Conflict)
}

/// Remove a branch or a tag. Its snapshots stay until they are expired.
#[extendr]
fn rs_drop_ref(tbl: ExternalPtr<RTable>, name: &str) -> RResult<ExternalPtr<RTable>> {
    let name = name.to_string();
    let what = format!("could not drop {name:?}");
    change(&tbl, &what, move |table| {
        if name == MAIN_BRANCH {
            return Err(RError::new(
                "\"main\" cannot be dropped: it is the branch that the table is read from and \
                 written to.",
            ));
        }
        if !table.refs().contains_key(&name) {
            let mut names: Vec<&str> = table.refs().keys().map(String::as_str).collect();
            names.sort_unstable();
            let names = if names.is_empty() {
                "It has none.".to_string()
            } else {
                format!("It has: {}", names.join(", "))
            };
            return Err(
                RError::new(format!("the table has no branch or tag {name:?}.\n{names}"))
                    .with_kind(Kind::NotFound),
            );
        }
        Ok(Some(set(table, &name, None)))
    })
}

/// The snapshot that a change to the branch `name` builds on. `main` of a table that has never
/// been written to has none.
pub fn writable_branch(table: &TableMetadata, name: &str) -> RResult<Option<i64>> {
    match table.refs().get(name) {
        Some(branch) if branch.is_branch() => Ok(Some(branch.snapshot_id)),
        Some(_) => Err(RError::new(format!(
            "{name:?} is a tag, which names one snapshot for good, and only a branch can be \
             written to.\nMake one with icebergr_create_branch()."
        ))),
        None if name == MAIN_BRANCH => Ok(None),
        None => Err(RError::new(format!(
            "the table has no branch {name:?}.\nMake it first, with icebergr_create_branch()."
        ))
        .with_kind(Kind::NotFound)),
    }
}

/// Move the branch `name` to where `to` is, if that has all that the branch has.
#[extendr]
fn rs_fast_forward(tbl: ExternalPtr<RTable>, name: &str, to: &str) -> RResult<ExternalPtr<RTable>> {
    let (name, to) = (name.to_string(), to.to_string());
    let what = format!("could not fast-forward {name:?} to {to:?}");
    change(&tbl, &what, move |table| {
        let here = writable_branch(table, &name)?;
        let Some(target) = table.refs().get(&to).map(|to| to.snapshot_id) else {
            return Err(
                RError::new(format!("the table has no branch or tag {to:?}."))
                    .with_kind(Kind::NotFound),
            );
        };
        if here.is_some_and(|here| !led_to(table, here, Some(target))) {
            return Err(RError::new(format!(
                "{name:?} has changes that {to:?} does not have, and they would be lost.\nMake \
                 the changes of {to:?} again on a new branch, made from {name:?} as it is now."
            ))
            .with_kind(Kind::Conflict));
        }
        let retention = match table.refs().get(&name) {
            Some(branch) => branch.retention.clone(),
            None => SnapshotRetention::branch(None, None, None),
        };
        let reference = SnapshotReference::new(target, retention);
        Ok((here != Some(target)).then(|| set(table, &name, Some(reference))))
    })
}

/// Whether `snapshot_id` is the snapshot `from`, or one that led to it.
fn led_to(table: &TableMetadata, snapshot_id: i64, from: Option<i64>) -> bool {
    let parent = |id: &i64| table.snapshot_by_id(*id)?.parent_snapshot_id();
    std::iter::successors(from, parent).any(|id| id == snapshot_id)
}

/// Make an earlier snapshot the table's current one.
///
/// `any` allows one that did not lead to the state the table is in. Nobody else's commit is
/// undone unseen: the table has to be as the handle has it.
#[extendr]
fn rs_rollback(
    tbl: ExternalPtr<RTable>,
    snapshot_id: &str,
    any: bool,
) -> RResult<ExternalPtr<RTable>> {
    let snapshot_id = tbl.resolve_snapshot(snapshot_id)?;
    let seen = tbl.metadata().current_snapshot_id();
    change(&tbl, "could not roll the table back", move |table| {
        if table.current_snapshot_id() != seen {
            return Err(RError::new(
                "the table has changed since it was opened, and the change would be undone as \
                 well.\nLook at it first, with icebergr_reload() and icebergr_snapshots().",
            )
            .with_kind(Kind::Conflict));
        }
        if table.snapshot_by_id(snapshot_id).is_none() {
            return Err(expired(snapshot_id));
        }
        if !any && !led_to(table, snapshot_id, seen) {
            return Err(RError::new(format!(
                "snapshot {snapshot_id} did not lead to the table's current state: it is on \
                 another branch, or was rolled back.\nUse `any = TRUE` to go there all the same."
            )));
        }
        let retention = match table.refs().get(MAIN_BRANCH) {
            Some(main) => main.retention.clone(),
            None => SnapshotRetention::branch(None, None, None),
        };
        let reference = SnapshotReference::new(snapshot_id, retention);
        Ok((seen != Some(snapshot_id)).then(|| set(table, MAIN_BRANCH, Some(reference))))
    })
}

extendr_module! {
    mod refs;
    fn rs_set_ref;
    fn rs_drop_ref;
    fn rs_fast_forward;
    fn rs_rollback;
}
