//! Metadata-only table changes: properties, schema, snapshot expiry, format
//! version and sort order.
//!
//! Each is one iceberg-rust transaction action committed through the table's
//! own catalog, and each returns a new handle, leaving the one passed in as it
//! was, the way an append does. None of them writes or deletes a data file.

use std::collections::HashMap;

use extendr_api::prelude::*;
use iceberg::arrow::arrow_schema_to_schema_auto_assign_ids;
use iceberg::spec::Type;
use iceberg::transaction::{AddColumn, ApplyTransactionAction, Transaction};

use crate::arrow_bridge::import_schema;
use crate::errors::{RResult, ctx};
use crate::runtime::block_on;
use crate::table::{
    ColumnOverride, RTable, SortFieldSpec, apply_overrides, format_version, sort_order,
};

fn handle(tbl: &RTable, table: iceberg::table::Table) -> ExternalPtr<RTable> {
    ExternalPtr::new(RTable {
        catalog: tbl.catalog.clone(),
        table,
    })
}

/// Set and remove table properties in one commit.
#[extendr]
fn rs_update_properties(
    tbl: ExternalPtr<RTable>,
    set_keys: Vec<String>,
    set_values: Vec<String>,
    remove: Vec<String>,
) -> RResult<ExternalPtr<RTable>> {
    let table = block_on(async {
        let tx = Transaction::new(&tbl.table);
        let mut action = tx.update_table_properties();
        for (k, v) in set_keys.into_iter().zip(set_values) {
            action = action.set(k, v);
        }
        for k in remove {
            action = action.remove(k);
        }
        let tx = action.apply(tx)?;
        tx.commit(tbl.catalog.as_ref()).await
    })
    .map_err(|e| ctx("could not update the table's properties", e))?;
    Ok(handle(&tbl, table))
}

/// Add optional columns and drop columns in one commit.
///
/// The added columns' types come from an Arrow schema R exported from a
/// prototype data frame, converted exactly as `icebergr_create_table()`
/// converts one, so a column added later has the type it would have had if the
/// table had been created with it. Field ids are assigned by the action.
#[extendr]
fn rs_update_schema(
    tbl: ExternalPtr<RTable>,
    add_schema_addr: Nullable<String>,
    overrides_json: &str,
    parent: Nullable<String>,
    drop_columns: Vec<String>,
) -> RResult<ExternalPtr<RTable>> {
    let mut additions = Vec::new();
    if let NotNull(addr) = add_schema_addr {
        let arrow = import_schema(&addr)?;
        let schema = arrow_schema_to_schema_auto_assign_ids(&arrow)
            .map_err(|e| ctx("could not convert the new columns to Iceberg types", e))?;
        let overrides: HashMap<String, ColumnOverride> = serde_json::from_str(overrides_json)
            .map_err(|e| ctx("internal error: could not read the column types", e))?;
        let schema = apply_overrides(schema, &overrides)?;
        let parent = parent.into_option();
        for field in schema.as_struct().fields() {
            if field.required {
                return Err(Error::Other(format!(
                    "cannot add {:?} as a required column: rows already in the table have no \
                     value for it. Iceberg allows that only with an initial default, which \
                     needs format version 3. Add it as optional.",
                    field.name
                )));
            }
            let field_type: Type = (*field.field_type).clone();
            let add = match (&parent, &field.doc) {
                (Some(p), Some(d)) => AddColumn::builder()
                    .parent(p.clone())
                    .name(field.name.clone())
                    .field_type(field_type)
                    .doc(d.clone())
                    .build(),
                (Some(p), None) => AddColumn::builder()
                    .parent(p.clone())
                    .name(field.name.clone())
                    .field_type(field_type)
                    .build(),
                (None, Some(d)) => AddColumn::builder()
                    .name(field.name.clone())
                    .field_type(field_type)
                    .doc(d.clone())
                    .build(),
                (None, None) => AddColumn::optional(field.name.clone(), field_type),
            };
            additions.push(add);
        }
    }

    let table = block_on(async {
        let tx = Transaction::new(&tbl.table);
        let mut action = tx.update_schema();
        for add in additions {
            action = action.add_column(add);
        }
        for name in drop_columns {
            action = action.delete_column(name);
        }
        let tx = action.apply(tx)?;
        tx.commit(tbl.catalog.as_ref()).await
    })
    .map_err(|e| ctx("could not update the table's schema", e))?;
    Ok(handle(&tbl, table))
}

/// Remove snapshots from the table's metadata.
///
/// iceberg-rust always runs its age-based selection, falling back to the
/// table's `history.expire.max-snapshot-age-ms` (five days by default) when no
/// cutoff is set, so expiring two named snapshots would also have expired every
/// snapshot older than five days. A missing cutoff is therefore pinned to the
/// earliest representable instant unless `table_default` asks for the table's
/// own setting.
#[extendr]
fn rs_expire_snapshots(
    tbl: ExternalPtr<RTable>,
    older_than_ms: Nullable<f64>,
    table_default: bool,
    retain_last: Nullable<i32>,
    snapshot_ids: Vec<String>,
) -> RResult<ExternalPtr<RTable>> {
    let ids: Vec<i64> = snapshot_ids
        .iter()
        .map(|id| tbl.resolve_snapshot(id))
        .collect::<RResult<_>>()?;
    let table = block_on(async {
        let tx = Transaction::new(&tbl.table);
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
        let tx = action.apply(tx)?;
        tx.commit(tbl.catalog.as_ref()).await
    })
    .map_err(|e| ctx("could not expire snapshots", e))?;
    Ok(handle(&tbl, table))
}

/// Upgrade the table's format version.
#[extendr]
fn rs_upgrade_format(tbl: ExternalPtr<RTable>, version: i32) -> RResult<ExternalPtr<RTable>> {
    let target = format_version(version)?;
    let table = block_on(async {
        let tx = Transaction::new(&tbl.table);
        let tx = tx
            .upgrade_table_version()
            .set_format_version(target)
            .apply(tx)?;
        tx.commit(tbl.catalog.as_ref()).await
    })
    .map_err(|e| ctx("could not upgrade the table's format version", e))?;
    Ok(handle(&tbl, table))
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
    let table = block_on(async {
        let tx = Transaction::new(&tbl.table);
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
        let tx = action.apply(tx)?;
        tx.commit(tbl.catalog.as_ref()).await
    })
    .map_err(|e| ctx("could not replace the table's sort order", e))?;
    Ok(handle(&tbl, table))
}

extendr_module! {
    mod maintain;
    fn rs_update_properties;
    fn rs_update_schema;
    fn rs_expire_snapshots;
    fn rs_upgrade_format;
    fn rs_replace_sort_order;
}
