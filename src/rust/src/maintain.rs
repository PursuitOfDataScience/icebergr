//! Metadata-only table changes: properties, schema, partitioning, snapshot expiry,
//! format version and sort order.
//!
//! Each is one iceberg-rust transaction action committed through the table's
//! own catalog, and each returns a new handle, leaving the one passed in as it
//! was, the way an append does. None of them writes or deletes a data file.

use std::collections::HashMap;

use extendr_api::prelude::*;
use iceberg::spec::{FormatVersion, NestedFieldRef, TableMetadata};
use iceberg::transaction::{ActionCommit, ApplyTransactionAction, CustomAction};

use crate::arrow_bridge::{import_reader, import_schema};
use crate::commit::{commit, same_table};
use crate::errors::{Kind, RResult, ctx};
use crate::evolve::{ColumnChanges, PartitionChanges, evolve_partitions, evolve_schema};
use crate::files::delete_expired;
use crate::table::{
    ColumnOverride, RTable, SortFieldSpec, format_version, iceberg_schema, parse_json, sort_order,
};

/// Set and remove table properties in one commit.
#[extendr]
fn rs_update_properties(
    tbl: ExternalPtr<RTable>,
    set_keys: Vec<String>,
    set_values: Vec<String>,
    remove: Vec<String>,
) -> RResult<ExternalPtr<RTable>> {
    commit(
        &tbl,
        "could not update the table's properties",
        None,
        |tx| {
            let mut action = tx.update_table_properties();
            for (k, v) in set_keys.into_iter().zip(set_values) {
                action = action.set(k, v);
            }
            for k in remove {
                action = action.remove(k);
            }
            action.apply(tx)
        },
    )
}

/// Commit the change to the table's metadata that `make` works out, or none if it says that
/// the table has it.
///
/// `make` is asked twice: now, about the metadata of the handle, for the errors that it finds,
/// and when the commit is made, about what the table has by then.
pub fn change(
    tbl: &RTable,
    what: &str,
    make: impl Fn(&TableMetadata) -> RResult<Option<ActionCommit>> + Send + Sync + 'static,
) -> RResult<ExternalPtr<RTable>> {
    if make(tbl.metadata())?.is_none() {
        return Ok(tbl.at(tbl.table.clone()));
    }
    commit(tbl, what, None, |tx| action(make).apply(tx))
}

/// `make` as a part of a transaction.
pub fn action(
    make: impl Fn(&TableMetadata) -> RResult<Option<ActionCommit>> + Send + Sync + 'static,
) -> CustomAction {
    CustomAction::new(move |metadata| match make(metadata) {
        Ok(Some(commit)) => Ok(commit),
        // Another writer has made the same change.
        Ok(None) => Ok(ActionCommit::new(vec![], vec![])),
        Err(e) => Err(e.into_iceberg()),
    })
}

/// The columns of the Arrow schema that R exported at `addr`, as `icebergr_create_table()`
/// would make them, so that a column has the same type whenever it is added.
pub fn new_columns(
    addr: &str,
    overrides_json: &str,
    version: FormatVersion,
) -> RResult<Vec<NestedFieldRef>> {
    let arrow = import_schema(addr)?;
    let overrides: HashMap<String, ColumnOverride> = parse_json(overrides_json, "column types")?;
    let schema = iceberg_schema(&arrow, &overrides, version)?;
    Ok(schema.as_struct().fields().to_vec())
}

/// Add, drop, rename, widen, document, relax and move columns in one commit. The stream at
/// `defaults_addr` is of one row, with what columns hold where nobody says.
#[extendr]
fn rs_update_schema(
    tbl: ExternalPtr<RTable>,
    add_schema_addr: Nullable<String>,
    overrides_json: &str,
    changes_json: &str,
    defaults_addr: Nullable<String>,
) -> RResult<ExternalPtr<RTable>> {
    let mut changes: ColumnChanges = parse_json(changes_json, "changes to the columns")?;
    if let NotNull(addr) = defaults_addr {
        let row = import_reader(&addr)?.next().transpose();
        changes.defaults = row.map_err(|e| ctx("could not read the defaults", e))?;
    }
    let add = match add_schema_addr {
        NotNull(addr) => new_columns(&addr, overrides_json, tbl.metadata().format_version())?,
        Null => Vec::new(),
    };
    change(&tbl, "could not update the table's schema", move |table| {
        Ok(evolve_schema(table, &add, &changes)?.map(|evolved| evolved.commit))
    })
}

/// Change what the files written from now on are partitioned by.
#[extendr]
fn rs_update_partitions(
    tbl: ExternalPtr<RTable>,
    changes_json: &str,
) -> RResult<ExternalPtr<RTable>> {
    let changes: PartitionChanges = parse_json(changes_json, "changes to the partitions")?;
    let what = "could not change the table's partitioning";
    change(&tbl, what, move |table| evolve_partitions(table, &changes))
}

/// Remove snapshots from the table's metadata.
///
/// iceberg-rust always runs its age-based selection, falling back to the
/// table's `history.expire.max-snapshot-age-ms` (five days by default) when no
/// cutoff is set, so expiring two named snapshots would also have expired every
/// snapshot older than five days. A missing cutoff is therefore pinned to the
/// earliest representable instant unless `table_default` asks for the table's
/// own setting.
///
/// With `delete_files`, the files that only those snapshots needed go too. The snapshots are
/// expired by then, so a failure of that is told and is no error, but for an interrupt.
#[extendr]
fn rs_expire_snapshots(
    tbl: ExternalPtr<RTable>,
    older_than_ms: Nullable<f64>,
    table_default: bool,
    retain_last: Nullable<i32>,
    snapshot_ids: Vec<String>,
    delete_files: bool,
) -> RResult<List> {
    let what = "could not expire snapshots";
    let ids: Vec<i64> = snapshot_ids
        .iter()
        .map(|id| tbl.resolve_snapshot(id))
        .collect::<RResult<_>>()?;
    // As it is now, for the snapshots that others have added since `tbl` was opened.
    let before = match delete_files {
        true => Some(same_table(&tbl, what)?),
        false => None,
    };
    let after = commit(&tbl, what, None, |tx| {
        let mut action = tx.expire_snapshots();
        if !ids.is_empty() {
            action = action.expire_snapshot_ids(ids);
        }
        match older_than_ms.into_option() {
            Some(ms) => action = action.expire_older_than_ms(ms as i64),
            None if table_default => {}
            None => action = action.expire_older_than_ms(i64::MIN),
        }
        if let Some(n) = retain_last.into_option() {
            action = action.retain_last(n.max(0) as usize);
        }
        action.apply(tx)
    })?;
    match before.map(|before| delete_expired(&before, &after)) {
        None => Ok(list!(ptr = after)),
        Some(Ok(deleted)) => Ok(list!(ptr = after, deleted = deleted.report())),
        Some(Err(e)) if e.kind() == Kind::Interrupted => Err(e),
        Some(Err(e)) => Ok(list!(ptr = after, failed = e.to_string())),
    }
}

/// Upgrade the table's format version.
#[extendr]
fn rs_upgrade_format(tbl: ExternalPtr<RTable>, version: i32) -> RResult<ExternalPtr<RTable>> {
    let target = format_version(version)?;
    commit(
        &tbl,
        "could not upgrade the table's format version",
        None,
        |tx| {
            tx.upgrade_table_version()
                .set_format_version(target)
                .apply(tx)
        },
    )
}

/// Replace the table's default sort order.
#[extendr]
fn rs_replace_sort_order(
    tbl: ExternalPtr<RTable>,
    sort_json: &str,
) -> RResult<ExternalPtr<RTable>> {
    let fields: Vec<SortFieldSpec> = serde_json::from_str(sort_json)
        .map_err(|e| ctx("internal error: could not read the sort order", e))?;
    // Validated against the schema here, where the column names can be
    // reported, before the action resolves them again.
    sort_order(tbl.metadata().current_schema(), &fields)?;
    commit(
        &tbl,
        "could not replace the table's sort order",
        None,
        |tx| {
            let mut action = tx.replace_sort_order();
            for f in &fields {
                let null_order = if f.null_order == "first" {
                    iceberg::spec::NullOrder::First
                } else {
                    iceberg::spec::NullOrder::Last
                };
                action = if f.direction == "asc" {
                    action.asc(&f.source, null_order)
                } else {
                    action.desc(&f.source, null_order)
                };
            }
            action.apply(tx)
        },
    )
}

extendr_module! {
    mod maintain;
    fn rs_update_properties;
    fn rs_update_schema;
    fn rs_update_partitions;
    fn rs_expire_snapshots;
    fn rs_upgrade_format;
    fn rs_replace_sort_order;
}
