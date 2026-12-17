//! Table handles and metadata.
//!
//! Snapshot identifiers cross into R as character strings, not numerics.
//! Iceberg assigns them as random 64-bit integers, and R's numeric type carries
//! only 53 bits of integer precision, so a large snapshot id round-tripped
//! through a double would come back subtly wrong -- and then silently select the
//! wrong snapshot. Strings are lossless and, since these are identifiers rather
//! than quantities, cost nothing.

use std::collections::HashMap;
use std::str::FromStr;
use std::sync::Arc;

use extendr_api::prelude::*;
use iceberg::arrow::arrow_schema_to_schema_auto_assign_ids;
use iceberg::spec::{
    FormatVersion, NestedField, NestedFieldRef, NullOrder, PrimitiveType, Schema,
    SchemaRef as IcebergSchemaRef, SortDirection, SortField, SortOrder, TableMetadata, Transform,
    Type, UnboundPartitionSpec,
};
use iceberg::table::Table;
use iceberg::{Catalog, NamespaceIdent, TableCreation, TableIdent};
use serde::Deserialize;

use crate::arrow_bridge::import_schema;
use crate::errors::{RResult, ctx};
use crate::runtime::block_on;

use crate::catalog::RCatalog;

/// An open table, together with the catalog it came from so that writes and
/// reloads can be committed back.
pub struct RTable {
    pub catalog: Arc<dyn Catalog>,
    pub table: Table,
}

impl RTable {
    pub fn metadata(&self) -> &TableMetadata {
        self.table.metadata()
    }

    /// Parse a snapshot id supplied by R and check it against this table's
    /// history.
    ///
    /// Catching an unknown id here, with the valid ones listed, is much kinder
    /// than letting scan planning fail on a missing manifest list.
    pub fn resolve_snapshot(&self, id: &str) -> RResult<i64> {
        let parsed: i64 = id.trim().parse().map_err(|_| {
            Error::Other(format!(
                "{id:?} is not a valid snapshot id. Snapshot ids are 64-bit \
                 integers, passed as strings; see icebergr_snapshots()."
            ))
        })?;

        if self.metadata().snapshot_by_id(parsed).is_none() {
            let mut known: Vec<String> = self
                .metadata()
                .snapshots()
                .map(|s| s.snapshot_id().to_string())
                .collect();
            known.sort();
            let known = if known.is_empty() {
                "this table has no snapshots yet".to_string()
            } else {
                known.join(", ")
            };
            return Err(Error::Other(format!(
                "snapshot {parsed} is not in this table's history.\nAvailable: {known}"
            )));
        }
        Ok(parsed)
    }

    /// Resolve the optional snapshot id R supplied, once, so that everything
    /// downstream -- the schema, scan planning, predicate binding and the
    /// empty-result schema -- agrees on which snapshot is being read.
    pub fn resolve_snapshot_opt(&self, id: &Option<String>) -> RResult<Option<i64>> {
        match id {
            Some(id) => Ok(Some(self.resolve_snapshot(id)?)),
            None => Ok(None),
        }
    }

    /// The schema in force at `snapshot`, or the current one when it is `None`.
    ///
    /// Every name resolution for a read has to go through this rather than
    /// through `current_schema()`: a filter or a projection on a since-renamed
    /// column would otherwise be checked against columns that snapshot never
    /// had.
    pub fn schema_at(&self, snapshot: Option<i64>) -> RResult<IcebergSchemaRef> {
        let metadata = self.metadata();
        match snapshot {
            Some(id) => {
                let snap = metadata
                    .snapshot_by_id(id)
                    .ok_or_else(|| Error::Other(format!("unknown snapshot {id}")))?;
                snap.schema(metadata)
                    .map_err(|e| ctx("could not read the schema for that snapshot", e))
            }
            None => Ok(metadata.current_schema().clone()),
        }
    }

    /// The schema a read of `snapshot` plans with: that snapshot's own, and for
    /// `None` the *current snapshot's*, which is not always the table's current
    /// schema.
    ///
    /// Another engine can change the schema without writing anything: an
    /// `ALTER TABLE ... ADD COLUMN` or `RENAME COLUMN` makes a new schema
    /// current while the current snapshot still names the old one. iceberg-rust
    /// plans every scan against the snapshot's schema, so resolving a read's
    /// names against `current_schema()` disagreed with the scan itself: a
    /// renamed column could be selected by neither name, an added one passed
    /// every check here and then failed in planning, and a read that found no
    /// rows reported the added column while one that found rows did not. With
    /// no snapshot at all there is no data either, and the current schema is the
    /// only one there is.
    pub fn read_schema(&self, snapshot: Option<i64>) -> RResult<IcebergSchemaRef> {
        self.schema_at(snapshot.or_else(|| self.metadata().current_snapshot_id()))
    }
}

/// Render an Iceberg type for the `type` column of `icebergr_schema()`.
///
/// iceberg-rust's own `Display` cannot be used for this. It writes a struct as
/// its children's types run together with no names and no separator, so
/// `struct<lat: double, lon: double>` comes out as `struct<doubledouble>` --
/// which reads like a type called "doubledouble" -- and it renders a list or a
/// map as the bare word `list` or `map`, dropping the element, key and value
/// types entirely. `type` is a documented column, so it has to say something
/// true.
pub fn type_label(ty: &Type) -> String {
    match ty {
        Type::Primitive(p) => p.to_string(),
        Type::Struct(s) => {
            let fields: Vec<String> = s
                .fields()
                .iter()
                .map(|f| format!("{}: {}", f.name, type_label(&f.field_type)))
                .collect();
            format!("struct<{}>", fields.join(", "))
        }
        Type::List(l) => format!("list<{}>", type_label(&l.element_field.field_type)),
        Type::Map(m) => format!(
            "map<{}, {}>",
            type_label(&m.key_field.field_type),
            type_label(&m.value_field.field_type)
        ),
        Type::Variant(_) => "variant".to_string(),
    }
}

fn table_ident(namespace: Vec<String>, name: &str) -> RResult<TableIdent> {
    let ns = NamespaceIdent::from_vec(namespace).map_err(|e| ctx("invalid namespace", e))?;
    Ok(TableIdent::new(ns, name.to_string()))
}

/// A table identifier spelled the way the R caller wrote it.
///
/// Error messages name the table with this rather than with the bare name.
/// `icebergr_create_table(catalog, "nope.events", …)` reported "could not create
/// table \"events\"", which is not the string the caller passed and is ambiguous
/// across namespaces -- while the failure it was reporting was that the
/// *namespace* did not exist.
fn ident_label(namespace: &NamespaceIdent, name: &str) -> String {
    format!("{}.{}", namespace.as_ref().join("."), name)
}

#[extendr]
fn rs_table_open(
    cat: ExternalPtr<RCatalog>,
    namespace: Vec<String>,
    name: &str,
) -> RResult<ExternalPtr<RTable>> {
    let ident = table_ident(namespace, name)?;
    let table = block_on(cat.inner.load_table(&ident)).map_err(|e| {
        ctx(
            &format!(
                "could not open table {}",
                ident_label(ident.namespace(), name)
            ),
            e,
        )
    })?;
    Ok(ExternalPtr::new(RTable {
        catalog: cat.inner.clone(),
        table,
    }))
}

/// Whether a table exists, as a question the catalog can answer with "no".
#[extendr]
fn rs_table_exists(
    cat: ExternalPtr<RCatalog>,
    namespace: Vec<String>,
    name: &str,
) -> RResult<bool> {
    let ident = table_ident(namespace, name)?;
    match block_on(cat.inner.table_exists(&ident)) {
        Ok(found) => Ok(found),
        // A namespace that does not exist cannot hold the table, so that is a
        // "no", not a failure -- the point of asking is to avoid wrapping the
        // call in a handler. Narrowed to this one error kind on purpose:
        // swallowing the rest would turn an unreachable REST catalog, or a
        // rejected credential, into a confident and wrong "no such table".
        Err(e) if e.kind() == iceberg::ErrorKind::NamespaceNotFound => Ok(false),
        Err(e) => Err(ctx("could not check whether the table exists", e)),
    }
}

/// Re-read the table from the catalog, picking up snapshots committed since it
/// was opened.
#[extendr]
fn rs_table_reload(tbl: ExternalPtr<RTable>) -> RResult<ExternalPtr<RTable>> {
    let ident = tbl.table.identifier().clone();
    let table = block_on(tbl.catalog.load_table(&ident))
        .map_err(|e| ctx("could not reload the table", e))?;
    Ok(ExternalPtr::new(RTable {
        catalog: tbl.catalog.clone(),
        table,
    }))
}

/// One partition field, as R sends it: the source column, a transform in
/// Iceberg's own spelling (`day`, `bucket[16]`, `truncate[4]`, ...) and the
/// partition field's name.
#[derive(Deserialize)]
pub struct PartitionFieldSpec {
    pub source: String,
    pub transform: String,
    pub name: String,
}

/// One sort field, as R sends it.
#[derive(Deserialize)]
pub struct SortFieldSpec {
    pub source: String,
    pub transform: String,
    pub direction: String,
    pub null_order: String,
}

/// Per-column changes R asks for on top of the schema inferred from the data:
/// a type R cannot express, requiredness, documentation.
#[derive(Deserialize, Default)]
pub struct ColumnOverride {
    #[serde(rename = "type")]
    pub field_type: Option<String>,
    pub required: Option<bool>,
    pub doc: Option<String>,
}

fn parse_json<'a, T: Deserialize<'a>>(json: &'a str, what: &str) -> RResult<T> {
    serde_json::from_str(json)
        .map_err(|e| ctx(&format!("internal error: could not read the {what}"), e))
}

/// An Iceberg primitive type from its spec spelling, `decimal(38, 2)`,
/// `fixed[16]`, `timestamp_ns` and so on.
pub fn parse_primitive(spelling: &str) -> RResult<PrimitiveType> {
    let trimmed = spelling.trim();
    serde_json::from_value::<PrimitiveType>(serde_json::Value::String(trimmed.to_string())).map_err(
        |_| {
            Error::Other(format!(
                "{trimmed:?} is not an Iceberg primitive type. Use one of boolean, int, long, \
             float, double, decimal(P, S), date, time, timestamp, timestamptz, \
             timestamp_ns, timestamptz_ns, string, uuid, fixed[L] or binary."
            ))
        },
    )
}

/// Apply `overrides` to the top-level fields of `schema`.
///
/// Field ids are kept, so this happens after they were assigned and before the
/// schema reaches the catalog.
pub fn apply_overrides(
    schema: Schema,
    overrides: &HashMap<String, ColumnOverride>,
) -> RResult<Schema> {
    if overrides.is_empty() {
        return Ok(schema);
    }
    let fields = schema.as_struct().fields();
    for name in overrides.keys() {
        if !fields.iter().any(|f| &f.name == name) {
            let mut have: Vec<&str> = fields.iter().map(|f| f.name.as_str()).collect();
            have.sort_unstable();
            return Err(Error::Other(format!(
                "cannot set the type, requiredness or doc of {name:?}: the data has no such \
                 column.\nColumns are: {}",
                have.join(", ")
            )));
        }
    }
    let rebuilt: Vec<NestedFieldRef> = fields
        .iter()
        .map(|f| -> RResult<NestedFieldRef> {
            let Some(o) = overrides.get(&f.name) else {
                return Ok(f.clone());
            };
            let field_type = match &o.field_type {
                Some(t) => Type::Primitive(parse_primitive(t)?),
                None => (*f.field_type).clone(),
            };
            let required = o.required.unwrap_or(f.required);
            let mut field = NestedField::new(f.id, f.name.clone(), field_type, required);
            match &o.doc {
                Some(d) => field = field.with_doc(d),
                None => {
                    if let Some(d) = &f.doc {
                        field = field.with_doc(d);
                    }
                }
            }
            Ok(Arc::new(field))
        })
        .collect::<RResult<_>>()?;
    Schema::builder()
        .with_schema_id(schema.schema_id())
        .with_identifier_field_ids(schema.identifier_field_ids())
        .with_fields(rebuilt)
        .build()
        .map_err(|e| ctx("could not apply the column types", e))
}

/// The id of the top-level column `name`, or an error listing the columns.
fn source_id(schema: &Schema, name: &str, what: &str) -> RResult<i32> {
    match schema.as_struct().field_by_name(name) {
        Some(f) => Ok(f.id),
        None => {
            let mut have: Vec<&str> = schema
                .as_struct()
                .fields()
                .iter()
                .map(|f| f.name.as_str())
                .collect();
            have.sort_unstable();
            Err(Error::Other(format!(
                "cannot {what} by {name:?}: the table has no such column.\nColumns are: {}",
                have.join(", ")
            )))
        }
    }
}

pub fn parse_transform(spelling: &str) -> RResult<Transform> {
    let t = Transform::from_str(spelling)
        .map_err(|e| ctx(&format!("{spelling:?} is not a partition transform"), e))?;
    if matches!(t, Transform::Unknown) {
        return Err(Error::Other(format!(
            "{spelling:?} is not a partition transform"
        )));
    }
    Ok(t)
}

/// Build the unbound partition spec R described, against `schema`.
pub fn partition_spec(
    schema: &Schema,
    fields: &[PartitionFieldSpec],
) -> RResult<UnboundPartitionSpec> {
    let mut builder = UnboundPartitionSpec::builder();
    for f in fields {
        let id = source_id(schema, &f.source, "partition")?;
        let transform = parse_transform(&f.transform)?;
        let source_type = schema.field_by_id(id).map(|s| (*s.field_type).clone());
        if let Some(ty) = &source_type
            && transform.result_type(ty).is_err()
        {
            return Err(Error::Other(format!(
                "cannot partition {:?} by {}: that transform does not apply to a {} column",
                f.source,
                f.transform,
                type_label(ty)
            )));
        }
        builder = builder
            .add_partition_field(id, f.name.clone(), transform)
            .map_err(|e| ctx("invalid partition spec", e))?;
    }
    Ok(builder.build())
}

/// Build the sort order R described, against `schema`.
pub fn sort_order(schema: &Schema, fields: &[SortFieldSpec]) -> RResult<SortOrder> {
    let mut sort_fields = Vec::with_capacity(fields.len());
    for f in fields {
        let id = source_id(schema, &f.source, "sort")?;
        let direction = match f.direction.as_str() {
            "asc" => SortDirection::Ascending,
            "desc" => SortDirection::Descending,
            other => return Err(Error::Other(format!("unknown sort direction {other:?}"))),
        };
        let null_order = match f.null_order.as_str() {
            "first" => NullOrder::First,
            "last" => NullOrder::Last,
            other => return Err(Error::Other(format!("unknown null order {other:?}"))),
        };
        sort_fields.push(SortField {
            source_id: id,
            transform: parse_transform(&f.transform)?,
            direction,
            null_order,
        });
    }
    let mut builder = SortOrder::builder();
    for f in sort_fields {
        builder.with_sort_field(f);
    }
    builder
        .build(schema)
        .map_err(|e| ctx("invalid sort order", e))
}

pub fn format_version(v: i32) -> RResult<FormatVersion> {
    match v {
        1 => Ok(FormatVersion::V1),
        2 => Ok(FormatVersion::V2),
        3 => Ok(FormatVersion::V3),
        other => Err(Error::Other(format!(
            "format version {other} is not an Iceberg table spec version"
        ))),
    }
}

/// Create a table whose schema is taken from an Arrow schema exported by R.
///
/// Field ids are assigned automatically, since a data frame has no concept of
/// them; the other arguments are JSON from R, already validated there, so a
/// parse failure here is an internal error.
#[extendr]
#[allow(clippy::too_many_arguments)]
fn rs_create_table(
    cat: ExternalPtr<RCatalog>,
    namespace: Vec<String>,
    name: &str,
    schema_addr: &str,
    location: Nullable<String>,
    partition_json: &str,
    sort_json: &str,
    overrides_json: &str,
    property_keys: Vec<String>,
    property_values: Vec<String>,
    version: i32,
) -> RResult<ExternalPtr<RTable>> {
    let arrow_schema = import_schema(schema_addr)?;
    let schema = arrow_schema_to_schema_auto_assign_ids(&arrow_schema)
        .map_err(|e| ctx("could not convert the R schema to an Iceberg schema", e))?;
    let overrides: HashMap<String, ColumnOverride> = parse_json(overrides_json, "column types")?;
    let schema = apply_overrides(schema, &overrides)?;

    let partition_fields: Vec<PartitionFieldSpec> = parse_json(partition_json, "partition spec")?;
    let sort_fields: Vec<SortFieldSpec> = parse_json(sort_json, "sort order")?;
    let spec = if partition_fields.is_empty() {
        None
    } else {
        Some(partition_spec(&schema, &partition_fields)?)
    };
    let order = if sort_fields.is_empty() {
        None
    } else {
        Some(sort_order(&schema, &sort_fields)?)
    };
    let properties: HashMap<String, String> =
        property_keys.into_iter().zip(property_values).collect();

    let ns = NamespaceIdent::from_vec(namespace).map_err(|e| ctx("invalid namespace", e))?;

    // The *_opt setters rather than conditional calls: TypedBuilder encodes
    // which fields are set in the builder's type, so a chain cannot be built up
    // conditionally.
    let creation = TableCreation::builder()
        .name(name.to_string())
        .schema(schema)
        .location_opt(location.into_option())
        .partition_spec_opt(spec)
        .sort_order_opt(order)
        .properties(properties)
        .format_version(format_version(version)?)
        .build();

    let table = block_on(cat.inner.create_table(&ns, creation)).map_err(|e| {
        ctx(
            &format!("could not create table {:?}", ident_label(&ns, name)),
            e,
        )
    })?;

    Ok(ExternalPtr::new(RTable {
        catalog: cat.inner.clone(),
        table,
    }))
}

/// Adopt an existing table by pointing the catalog at its metadata file.
///
/// This is how a warehouse directory on disk becomes visible to an in-process
/// `memory` catalog, which holds no persistent table registry of its own.
#[extendr]
fn rs_register_table(
    cat: ExternalPtr<RCatalog>,
    namespace: Vec<String>,
    name: &str,
    metadata_location: &str,
) -> RResult<ExternalPtr<RTable>> {
    let ident = table_ident(namespace, name)?;
    let table = block_on(
        cat.inner
            .register_table(&ident, metadata_location.to_string()),
    )
    .map_err(|e| {
        ctx(
            &format!(
                "could not register table {:?}",
                ident_label(ident.namespace(), name)
            ),
            e,
        )
    })?;
    Ok(ExternalPtr::new(RTable {
        catalog: cat.inner.clone(),
        table,
    }))
}

#[extendr]
fn rs_table_identifier(tbl: ExternalPtr<RTable>) -> Vec<String> {
    let ident = tbl.table.identifier();
    let mut out = ident.namespace().as_ref().clone();
    out.push(ident.name().to_string());
    out
}

#[extendr]
fn rs_table_location(tbl: ExternalPtr<RTable>) -> String {
    tbl.metadata().location().to_string()
}

#[extendr]
fn rs_table_format_version(tbl: ExternalPtr<RTable>) -> i32 {
    tbl.metadata().format_version() as i32
}

/// The schema, as parallel columns ready to become a tibble.
///
/// `snapshot_id` selects the schema in force at that snapshot rather than the
/// current one, which is what a time-travelling read has to resolve its column
/// names against.
#[extendr]
fn rs_table_schema(tbl: ExternalPtr<RTable>, snapshot_id: Nullable<String>) -> RResult<List> {
    let snapshot = tbl.resolve_snapshot_opt(&snapshot_id.into_option())?;
    let schema = tbl.schema_at(snapshot)?;
    let fields = schema.as_struct().fields();

    let ids: Vec<i32> = fields.iter().map(|f| f.id).collect();
    let names: Vec<String> = fields.iter().map(|f| f.name.clone()).collect();
    let types: Vec<String> = fields.iter().map(|f| type_label(&f.field_type)).collect();
    let required: Vec<bool> = fields.iter().map(|f| f.required).collect();
    let docs: Vec<Rstr> = fields
        .iter()
        .map(|f| match &f.doc {
            Some(d) => Rstr::from(d.clone()),
            None => Rstr::na(),
        })
        .collect();

    // Named `field_type`, not `type`: `type` is a Rust keyword, so `list!` cannot
    // take it as an argument name. icebergr_schema() renames it back to `type`,
    // which is what the R-facing tibble has always been documented to have.
    Ok(list!(
        field_id = ids,
        name = names,
        field_type = types,
        required = required,
        doc = docs
    ))
}

/// Partition specs: the default one, or every spec the table has had.
///
/// A table whose partitioning another engine evolved keeps its old specs, and
/// files written under them, so the default spec alone does not describe how
/// the data is laid out.
#[extendr]
fn rs_table_partitions(tbl: ExternalPtr<RTable>, all: bool) -> List {
    let metadata = tbl.metadata();
    let schema = metadata.current_schema();
    let default_id = metadata.default_partition_spec_id();
    let mut specs: Vec<_> = if all {
        metadata.partition_specs_iter().cloned().collect()
    } else {
        vec![metadata.default_partition_spec().clone()]
    };
    specs.sort_by_key(|s| s.spec_id());

    let mut spec_ids = Vec::new();
    let mut field_ids = Vec::new();
    let mut names = Vec::new();
    let mut transforms = Vec::new();
    let mut source_ids = Vec::new();
    let mut source_names = Vec::new();
    let mut is_default = Vec::new();
    for spec in &specs {
        for f in spec.fields() {
            spec_ids.push(spec.spec_id());
            field_ids.push(f.field_id);
            names.push(f.name.clone());
            transforms.push(f.transform.to_string());
            source_ids.push(f.source_id);
            source_names.push(match schema.field_by_id(f.source_id) {
                Some(src) => Rstr::from(src.name.clone()),
                None => Rstr::na(),
            });
            is_default.push(spec.spec_id() == default_id);
        }
    }

    list!(
        spec_id = spec_ids,
        field_id = field_ids,
        name = names,
        transform = transforms,
        source_id = source_ids,
        source_name = source_names,
        is_default = is_default
    )
}

/// The default sort order, one row per field.
#[extendr]
fn rs_table_sort_order(tbl: ExternalPtr<RTable>) -> List {
    let metadata = tbl.metadata();
    let schema = metadata.current_schema();
    let order = metadata.default_sort_order();
    let fields = &order.fields;
    let order_ids: Vec<f64> = fields.iter().map(|_| order.order_id as f64).collect();
    let source_names: Vec<Rstr> = fields
        .iter()
        .map(|f| match schema.field_by_id(f.source_id) {
            Some(src) => Rstr::from(src.name.clone()),
            None => Rstr::na(),
        })
        .collect();
    let transforms: Vec<String> = fields.iter().map(|f| f.transform.to_string()).collect();
    let directions: Vec<String> = fields
        .iter()
        .map(|f| match f.direction {
            SortDirection::Ascending => "asc".to_string(),
            SortDirection::Descending => "desc".to_string(),
        })
        .collect();
    let nulls: Vec<String> = fields
        .iter()
        .map(|f| match f.null_order {
            NullOrder::First => "first".to_string(),
            NullOrder::Last => "last".to_string(),
        })
        .collect();
    list!(
        order_id = order_ids,
        source_name = source_names,
        transform = transforms,
        direction = directions,
        null_order = nulls
    )
}

/// Snapshot history, oldest first.
#[extendr]
fn rs_table_snapshots(tbl: ExternalPtr<RTable>) -> List {
    let metadata = tbl.metadata();
    let mut snapshots: Vec<_> = metadata.snapshots().collect();
    // metadata.snapshots() iterates a hash map, so the input order is arbitrary.
    // Timestamps are only millisecond-resolution and two commits can land in the
    // same millisecond, so the sequence number breaks the tie: without it the
    // reported history would vary between calls. A v1 table has no sequence
    // numbers (every snapshot reads 0), so the id is the last resort, which is
    // arbitrary but at least the same every time.
    snapshots.sort_by_key(|s| (s.timestamp_ms(), s.sequence_number(), s.snapshot_id()));

    let ids: Vec<String> = snapshots
        .iter()
        .map(|s| s.snapshot_id().to_string())
        .collect();
    let parents: Vec<Rstr> = snapshots
        .iter()
        .map(|s| match s.parent_snapshot_id() {
            Some(p) => Rstr::from(p.to_string()),
            None => Rstr::na(),
        })
        .collect();
    let seqs: Vec<f64> = snapshots
        .iter()
        .map(|s| s.sequence_number() as f64)
        .collect();
    let ts: Vec<f64> = snapshots.iter().map(|s| s.timestamp_ms() as f64).collect();
    let ops: Vec<String> = snapshots
        .iter()
        .map(|s| s.summary().operation.as_str().to_string())
        .collect();
    let manifests: Vec<String> = snapshots
        .iter()
        .map(|s| s.manifest_list().to_string())
        .collect();
    let schema_ids: Vec<Rint> = snapshots
        .iter()
        .map(|s| match s.schema_id() {
            Some(id) => Rint::from(id),
            None => Rint::na(),
        })
        .collect();
    // The free-form part of the summary carries row and file counts, which are
    // what makes a snapshot listing actually useful. Handed over as JSON so no
    // information is dropped on the way, with the keys sorted: the summary is a
    // hash map, so serialising it directly gave the same snapshot a differently
    // ordered string on every call.
    let summaries: Vec<String> = snapshots
        .iter()
        .map(|s| {
            let sorted: std::collections::BTreeMap<_, _> =
                s.summary().additional_properties.iter().collect();
            serde_json::to_string(&sorted).unwrap_or_else(|_| "{}".to_string())
        })
        .collect();

    list!(
        snapshot_id = ids,
        parent_snapshot_id = parents,
        sequence_number = seqs,
        timestamp_ms = ts,
        operation = ops,
        schema_id = schema_ids,
        summary = summaries,
        manifest_list = manifests
    )
}

/// The snapshot log: which snapshot was the table's current one, and when.
///
/// Not the same thing as the snapshot *list*. `snapshots()` holds every snapshot
/// the metadata still carries, which after a rollback includes the ones it
/// abandoned, and on a branched table includes ones that were never on the main
/// line. The log is the record of what the table actually looked like over time,
/// so it is what a read "as of" a timestamp has to follow: a rollback appends a
/// log entry pointing back at an *earlier* snapshot, while the snapshot it
/// abandoned keeps its own later timestamp in the list.
///
/// Returned in log order rather than sorted. Iceberg only requires the log to be
/// chronological within a clock-skew tolerance, and where the two disagree it is
/// the commit order that says which snapshot superseded which.
#[extendr]
fn rs_table_history(tbl: ExternalPtr<RTable>) -> List {
    let log = tbl.metadata().history();
    let ids: Vec<String> = log.iter().map(|e| e.snapshot_id.to_string()).collect();
    let ts: Vec<f64> = log.iter().map(|e| e.timestamp_ms() as f64).collect();
    list!(snapshot_id = ids, timestamp_ms = ts)
}

#[extendr]
fn rs_table_current_snapshot(tbl: ExternalPtr<RTable>) -> Nullable<String> {
    match tbl.metadata().current_snapshot_id() {
        Some(id) => NotNull(id.to_string()),
        None => Null,
    }
}

#[extendr]
fn rs_table_metadata_location(tbl: ExternalPtr<RTable>) -> Nullable<String> {
    match tbl.table.metadata_location() {
        Some(l) => NotNull(l.to_string()),
        None => Null,
    }
}

/// The metadata log: every earlier metadata file the table still records, with
/// when it was replaced, oldest first, and the current file last.
#[extendr]
fn rs_table_metadata_log(tbl: ExternalPtr<RTable>) -> List {
    let metadata = tbl.metadata();
    let mut files: Vec<String> = metadata
        .metadata_log()
        .iter()
        .map(|m| m.metadata_file.clone())
        .collect();
    let mut ts: Vec<f64> = metadata
        .metadata_log()
        .iter()
        .map(|m| m.timestamp_ms as f64)
        .collect();
    if let Some(current) = tbl.table.metadata_location() {
        files.push(current.to_string());
        ts.push(metadata.last_updated_ms() as f64);
    }
    list!(metadata_file = files, timestamp_ms = ts)
}

/// Snapshot references, branches and tags, from the metadata.
///
/// iceberg-rust keeps the reference map private, so it is read back out of the
/// metadata's own JSON, which is exactly what the spec says the map is.
#[extendr]
fn rs_table_refs(tbl: ExternalPtr<RTable>) -> RResult<List> {
    let value = serde_json::to_value(tbl.metadata())
        .map_err(|e| ctx("could not read the table's references", e))?;
    let mut entries: Vec<(String, serde_json::Value)> = value
        .get("refs")
        .and_then(|r| r.as_object())
        .map(|m| m.iter().map(|(k, v)| (k.clone(), v.clone())).collect())
        .unwrap_or_default();
    entries.sort_by(|a, b| a.0.cmp(&b.0));
    let num = |v: &serde_json::Value, key: &str| -> Rfloat {
        match v.get(key).and_then(|x| x.as_i64()) {
            Some(n) => Rfloat::from(n as f64),
            None => Rfloat::na(),
        }
    };
    let names: Vec<String> = entries.iter().map(|(k, _)| k.clone()).collect();
    let types: Vec<String> = entries
        .iter()
        .map(|(_, v)| {
            v.get("type")
                .and_then(|t| t.as_str())
                .unwrap_or("")
                .to_string()
        })
        .collect();
    let ids: Vec<String> = entries
        .iter()
        .map(|(_, v)| {
            v.get("snapshot-id")
                .map(|x| x.to_string())
                .unwrap_or_default()
        })
        .collect();
    let min_keep: Vec<Rfloat> = entries
        .iter()
        .map(|(_, v)| num(v, "min-snapshots-to-keep"))
        .collect();
    let max_snap_age: Vec<Rfloat> = entries
        .iter()
        .map(|(_, v)| num(v, "max-snapshot-age-ms"))
        .collect();
    let max_ref_age: Vec<Rfloat> = entries
        .iter()
        .map(|(_, v)| num(v, "max-ref-age-ms"))
        .collect();
    Ok(list!(
        name = names,
        type_ = types,
        snapshot_id = ids,
        min_snapshots_to_keep = min_keep,
        max_snapshot_age_ms = max_snap_age,
        max_ref_age_ms = max_ref_age
    ))
}

/// The snapshot a branch or tag points at.
#[extendr]
fn rs_table_ref_snapshot(tbl: ExternalPtr<RTable>, name: &str) -> Nullable<String> {
    match tbl.metadata().snapshot_for_ref(name) {
        Some(s) => NotNull(s.snapshot_id().to_string()),
        None => Null,
    }
}

#[extendr]
fn rs_table_properties(tbl: ExternalPtr<RTable>) -> List {
    let props: &HashMap<String, String> = tbl.metadata().properties();
    let mut keys: Vec<&String> = props.keys().collect();
    keys.sort();
    let names: Vec<String> = keys.iter().map(|k| (*k).clone()).collect();
    let values: Vec<String> = keys.iter().map(|k| props[*k].clone()).collect();
    list!(name = names, value = values)
}

extendr_module! {
    mod table;
    fn rs_table_open;
    fn rs_table_exists;
    fn rs_table_reload;
    fn rs_create_table;
    fn rs_register_table;
    fn rs_table_identifier;
    fn rs_table_location;
    fn rs_table_format_version;
    fn rs_table_schema;
    fn rs_table_partitions;
    fn rs_table_sort_order;
    fn rs_table_snapshots;
    fn rs_table_history;
    fn rs_table_current_snapshot;
    fn rs_table_metadata_location;
    fn rs_table_metadata_log;
    fn rs_table_refs;
    fn rs_table_ref_snapshot;
    fn rs_table_properties;
}
