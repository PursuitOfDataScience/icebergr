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

use arrow_schema::{DataType, FieldRef, Fields, Schema as ArrowSchema, TimeUnit};
use extendr_api::prelude::*;
use iceberg::arrow::arrow_schema_to_schema_auto_assign_ids;
use iceberg::metadata_columns::is_metadata_column_name;
use iceberg::spec::{
    FormatVersion, ListType, Literal, MAIN_BRANCH, MapType, NestedField, NestedFieldRef, NullOrder,
    PrimitiveType, Schema, SchemaRef as IcebergSchemaRef, SnapshotRef, SnapshotRetention,
    SortDirection, SortField, SortOrder, StructType, TableMetadata, Transform, Type,
    UnboundPartitionField, UnboundPartitionSpec, VariantType,
};
use iceberg::table::Table;
use iceberg::{Catalog, NamespaceIdent, TableCreation, TableIdent};
use serde::Deserialize;

use crate::arrow_bridge::import_schema;
use crate::commit::some_of;
use crate::errors::{Kind, RError, RResult, ctx};
use crate::runtime::block_on;
use crate::storage::FollowLocationFactory;

use crate::catalog::RCatalog;

/// Which state of a table a read is of.
///
/// It decides two things that have to agree: which snapshot's files are planned,
/// and which schema the read has. The table's current state and a branch are
/// read with the table's current schema, so a column another engine has just
/// added or renamed is there at once. A snapshot, whether it was named or is what
/// a tag or a time resolved to, is read with the schema it was written with,
/// which is what makes a historical read reproducible. iceberg-rust and
/// Iceberg's Java library follow the same rule.
#[derive(Clone, Debug, PartialEq)]
pub enum ReadAt {
    Current,
    Branch(String),
    Snapshot(i64),
}

/// An open table, together with the catalog it came from so that writes and
/// reloads can be committed back.
pub struct RTable {
    pub catalog: Arc<dyn Catalog>,
    /// See `RCatalog`.
    pub local: bool,
    vends: Option<FollowLocationFactory>,
    pub table: Table,
}

impl RTable {
    pub fn new(
        catalog: Arc<dyn Catalog>,
        local: bool,
        vends: Option<FollowLocationFactory>,
        table: Table,
    ) -> Self {
        let table = match &vends {
            Some(storage) => storage.renewing(&catalog, table),
            None => table,
        };
        Self {
            catalog,
            local,
            vends,
            table,
        }
    }

    pub fn metadata(&self) -> &TableMetadata {
        self.table.metadata()
    }

    /// A handle for `table`, a later state of this one, leaving this handle as it is.
    pub fn at(&self, table: Table) -> ExternalPtr<RTable> {
        let catalog = self.catalog.clone();
        ExternalPtr::new(RTable::new(catalog, self.local, self.vends.clone(), table))
    }

    /// Refuse to show what is in a table of which the catalog lets this account see only a part.
    ///
    /// Iceberg's REST specification wants a client to apply every such rule or to fail, and to
    /// give away nothing that it worked out from the rows that are hidden. That is not the rows
    /// alone: the manifests have each column's smallest and largest value, and numbers of rows.
    /// The metadata is what the catalog itself has sent, and may be shown.
    pub fn check_unrestricted(&self) -> RResult<()> {
        let rules = self.table.read_restrictions();
        let Some(rules) = rules.filter(|rules| !rules.is_empty()) else {
            return Ok(());
        };
        let schema = self.metadata().current_schema();
        let mut masked: Vec<String> = rules
            .required_column_projections()
            .iter()
            .filter_map(|rule| schema.name_by_field_id(rule.field_id()))
            .map(|name| format!("{name:?}"))
            .collect();
        masked.dedup();
        let mut wanted = Vec::new();
        if !masked.is_empty() {
            wanted.push(format!("values of {} masked", some_of(&masked)));
        } else if !rules.required_column_projections().is_empty() {
            wanted.push("values of some columns masked".to_string());
        }
        if rules.required_row_filter().is_some() {
            wanted.push("some of the rows left out".to_string());
        }
        Err(RError::new(format!(
            "cannot read {}: the catalog lets this account see only a part of it.\n\
             It wants {}, which icebergr cannot do yet, so it shows nothing of the table.\n\
             Use an account that may read all of it, or an engine that applies such rules.",
            ident_label(
                self.table.identifier().namespace(),
                self.table.identifier().name()
            ),
            wanted.join(" and ")
        ))
        .with_kind(Kind::Restricted))
    }

    /// Parse a snapshot id supplied by R and check it against this table's
    /// history.
    ///
    /// Catching an unknown id here, with the valid ones listed, is much kinder
    /// than letting scan planning fail on a missing manifest list.
    pub fn resolve_snapshot(&self, id: &str) -> RResult<i64> {
        let parsed = parse_snapshot_id(id)?;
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
            return Err(RError::new(format!(
                "snapshot {parsed} is not in this table's history.\nAvailable: {known}"
            )));
        }
        Ok(parsed)
    }

    /// Resolve what R asked to read, once, so that everything downstream (the
    /// schema, scan planning, predicate binding and the empty-result schema)
    /// agrees on it. A branch wins over a snapshot id, which is then only its
    /// head.
    pub fn read_at(&self, snapshot: Option<String>, branch: Option<String>) -> RResult<ReadAt> {
        Ok(match (branch, snapshot) {
            (Some(name), _) => ReadAt::Branch(name),
            (None, Some(id)) => ReadAt::Snapshot(self.resolve_snapshot(&id)?),
            (None, None) => ReadAt::Current,
        })
    }

    /// The snapshot whose state a read of `at` finds, or none if the table is empty.
    pub fn snapshot_at(&self, at: &ReadAt) -> Option<&SnapshotRef> {
        let metadata = self.metadata();
        match at {
            ReadAt::Current => metadata.current_snapshot(),
            ReadAt::Branch(name) => metadata.snapshot_for_ref(name),
            ReadAt::Snapshot(id) => metadata.snapshot_by_id(*id),
        }
    }

    /// The schema a read of `at` has; see `ReadAt`.
    ///
    /// Every name resolution for a read has to go through this rather than
    /// through `current_schema()`: a filter or a projection on a since-renamed
    /// column would otherwise be checked against columns that snapshot never
    /// had.
    pub fn schema_at(&self, at: &ReadAt) -> RResult<IcebergSchemaRef> {
        let metadata = self.metadata();
        match at {
            ReadAt::Snapshot(id) => {
                let snap = metadata
                    .snapshot_by_id(*id)
                    .ok_or_else(|| RError::new(format!("unknown snapshot {id}")))?;
                snap.schema(metadata)
                    .map_err(|e| ctx("could not read the schema for that snapshot", e))
            }
            ReadAt::Current | ReadAt::Branch(_) => Ok(metadata.current_schema().clone()),
        }
    }
}

pub fn parse_snapshot_id(id: &str) -> RResult<i64> {
    id.trim().parse().map_err(|_| {
        RError::new(format!(
            "{id:?} is not a valid snapshot id. Snapshot ids are 64-bit \
             integers, passed as strings; see icebergr_snapshots()."
        ))
    })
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
        // As the specification has it, and as `types` takes it.
        Type::Primitive(PrimitiveType::Fixed(length)) => format!("fixed[{length}]"),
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
    Ok(cat.handle(table))
}

/// Whether a table exists, as a question the catalog can answer with "no".
#[extendr]
fn rs_table_exists(
    cat: ExternalPtr<RCatalog>,
    namespace: Vec<String>,
    name: &str,
) -> RResult<bool> {
    let ident = table_ident(namespace, name)?;
    let found = block_on(cat.inner.table_exists(&ident))
        .map_err(|e| ctx("could not check whether the table exists", e));
    match found {
        // A namespace that does not exist cannot hold the table, so that is a
        // "no", not a failure -- the point of asking is to avoid wrapping the
        // call in a handler. Narrowed to this one kind of error on purpose:
        // swallowing the rest would turn an unreachable REST catalog, or a
        // rejected credential, into a confident and wrong "no such table".
        Err(e) if e.kind() == Kind::NotFound => Ok(false),
        found => found,
    }
}

/// The same for R, which knows a table's number of rows without reading it.
#[extendr]
fn rs_check_unrestricted(tbl: ExternalPtr<RTable>) -> RResult<()> {
    tbl.check_unrestricted()
}

/// Re-read the table from the catalog, picking up snapshots committed since it
/// was opened.
#[extendr]
fn rs_table_reload(tbl: ExternalPtr<RTable>) -> RResult<ExternalPtr<RTable>> {
    let ident = tbl.table.identifier().clone();
    let table = block_on(tbl.catalog.load_table(&ident))
        .map_err(|e| ctx("could not reload the table", e))?;
    Ok(tbl.at(table))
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

pub fn parse_json<'a, T: Deserialize<'a>>(json: &'a str, what: &str) -> RResult<T> {
    serde_json::from_str(json)
        .map_err(|e| ctx(&format!("internal error: could not read the {what}"), e))
}

/// The Iceberg type of a single value from its spec spelling, `decimal(38, 2)`,
/// `fixed[16]`, `timestamp_ns` and so on.
pub fn parse_type(spelling: &str) -> RResult<Type> {
    let trimmed = spelling.trim();
    if trimmed == "variant" {
        return Ok(Type::Variant(VariantType));
    }
    let primitive = serde_json::from_value(serde_json::Value::String(trimmed.to_string()));
    primitive.map(Type::Primitive).map_err(|_| {
        RError::new(format!(
            "{trimmed:?} is not an Iceberg type of single values. Use one of boolean, int, long, \
             float, double, decimal(P, S), date, time, timestamp, timestamptz, string, uuid, \
             fixed[L] or binary. From format version 3 on there are also timestamp_ns, \
             timestamptz_ns, variant, geometry, geography and unknown."
        ))
    })
}

/// Whether tables have a type from format version 3 on only.
fn is_of_version_3(ty: &Type) -> bool {
    matches!(
        ty,
        Type::Variant(_)
            | Type::Primitive(
                PrimitiveType::TimestampNs
                    | PrimitiveType::TimestamptzNs
                    | PrimitiveType::Unknown
                    | PrimitiveType::Geometry(_)
                    | PrimitiveType::Geography(_)
            )
    )
}

/// Refuse a type that no table of this format version has, in a field called `path` or in one
/// inside it.
pub fn check_version(field: &NestedField, path: &str, version: FormatVersion) -> RResult<()> {
    if version >= FormatVersion::V3 {
        return Ok(());
    }
    if is_of_version_3(&field.field_type) {
        return Err(RError::new(format!(
            "column {path:?} cannot be of the type {} in a table of format version {}: tables \
             have it from version 3 on.\n\
             `icebergr_create_table(..., format_version = 3)` makes one of those, and \
             `icebergr_upgrade_format(tbl, version = 3)` makes a table one.",
            type_label(&field.field_type),
            version as u8
        )));
    }
    let within: Vec<&NestedFieldRef> = match field.field_type.as_ref() {
        Type::Struct(s) => s.fields().iter().collect(),
        Type::List(l) => vec![&l.element_field],
        Type::Map(m) => vec![&m.key_field, &m.value_field],
        _ => Vec::new(),
    };
    let mut within = within.into_iter();
    within.try_for_each(|field| check_version(field, &format!("{path}.{}", field.name), version))
}

/// The Iceberg schema for data that comes as `arrow`, with the user's `overrides`.
///
/// iceberg-rust converts the Arrow types that are an Iceberg type under another name. More of
/// them fit into one with nothing lost, and those are what other packages send: DuckDB gives
/// a time the zone of its session.
pub fn iceberg_schema(
    arrow: &ArrowSchema,
    overrides: &HashMap<String, ColumnOverride>,
    version: FormatVersion,
) -> RResult<Schema> {
    let fields = arrow.fields().iter().map(|field| {
        let data_type = storable(field.data_type(), field.name(), overrides, version)?;
        Ok(field.as_ref().clone().with_data_type(data_type))
    });
    let arrow = ArrowSchema::new(fields.collect::<RResult<Vec<_>>>()?);
    let schema = arrow_schema_to_schema_auto_assign_ids(&arrow)
        .map_err(|e| ctx("could not convert the data's types to Iceberg's", e))?;
    let schema = apply_overrides(schema, overrides)?;
    for field in schema.as_struct().fields() {
        check_version(field, &field.name, version)?;
    }
    Ok(schema)
}

/// The Arrow type that holds every value of `ty` and that iceberg-rust has an Iceberg type for.
///
/// `path` is the name of the column, or of the field inside one as Iceberg gives it: `s.x`,
/// `l.element`, `m.key` or `m.value`.
fn storable(
    ty: &DataType,
    path: &str,
    overrides: &HashMap<String, ColumnOverride>,
    version: FormatVersion,
) -> RResult<DataType> {
    if let Some(chosen) = overrides.get(path).and_then(|o| o.field_type.as_ref()) {
        let (what, inside) = match ty {
            DataType::Struct(fields) => ("columns", fields.first().map_or("", |f| f.name())),
            DataType::Map(..) => ("pairs", "value"),
            DataType::Union(..) => ("", ""),
            ty if ty.is_nested() => ("lists", "element"),
            _ => ("", ""),
        };
        if !what.is_empty() {
            return Err(RError::new(format!(
                "column {path:?} cannot be {chosen:?}: it holds {what}.\n\
                 Name a field inside it, as in `types = c(\"{path}.{inside}\" = {chosen:?})`."
            )));
        }
        // Whichever it is, `apply_overrides()` puts the user's in its place.
        return Ok(DataType::Boolean);
    }
    let within = |field: &FieldRef, name: &str| -> RResult<FieldRef> {
        let path = format!("{path}.{name}");
        let data_type = storable(field.data_type(), &path, overrides, version)?;
        Ok(Arc::new(field.as_ref().clone().with_data_type(data_type)))
    };
    let refuse = |what: &str, types: &str| {
        Err(
            RError::new(format!("column {path:?} {what}.")).with_line(format!(
                "Convert it first, or say what to store it as, with {types}."
            )),
        )
    };
    let spelled = |ty: &str| format!("`types = c({path:?} = {ty:?})`");
    Ok(match ty {
        // A zone is how a time was to be shown. The time itself is the same in each.
        DataType::Timestamp(unit, zone) => {
            let zone = zone.as_ref().map(|_| Arc::from("+00:00"));
            if *unit == TimeUnit::Nanosecond && version < FormatVersion::V3 {
                let to = if zone.is_some() {
                    "timestamptz"
                } else {
                    "timestamp"
                };
                return refuse(
                    "has times to the nanosecond, and tables hold those from format version 3 on",
                    &format!(
                        "{} for microseconds, or have a table of that version, with \
                         `format_version = 3` in icebergr_create_table() or with \
                         icebergr_upgrade_format()",
                        spelled(to)
                    ),
                );
            }
            let unit = match unit {
                TimeUnit::Nanosecond => TimeUnit::Nanosecond,
                _ => TimeUnit::Microsecond,
            };
            DataType::Timestamp(unit, zone)
        }
        // Digits below the microsecond are looked for in the values.
        DataType::Time32(_) | DataType::Time64(_) => DataType::Time64(TimeUnit::Microsecond),
        DataType::Date64 => DataType::Date32,
        DataType::Float16 => DataType::Float32,
        DataType::Decimal32(_, s)
        | DataType::Decimal64(_, s)
        | DataType::Decimal128(_, s)
        | DataType::Decimal256(_, s)
            if *s < 0 =>
        {
            return refuse(
                "has decimals with a negative scale, which Iceberg has no type for",
                &spelled("decimal(38, 0)"),
            );
        }
        DataType::Decimal32(p, s) | DataType::Decimal64(p, s) | DataType::Decimal256(p, s)
            if *p <= 38 =>
        {
            DataType::Decimal128(*p, *s)
        }
        DataType::Decimal256(p, _) => {
            return refuse(
                &format!("has decimals of {p} digits, and Iceberg's have at most 38"),
                &format!("{}, \"double\" or \"string\"", spelled("decimal(38, 10)")),
            );
        }
        DataType::UInt64 => {
            return refuse(
                "has unsigned 64-bit integers, which Iceberg has no type for",
                &format!(
                    "{} for numbers up to 9223372036854775807 or \"decimal(20, 0)\" for all",
                    spelled("long")
                ),
            );
        }
        DataType::Duration(_) | DataType::Interval(_) | DataType::Union(..) => {
            return refuse(
                &format!("is of the Arrow type {ty}, which Iceberg has no type for"),
                &format!("{} or \"string\"", spelled("long")),
            );
        }
        DataType::Null if version < FormatVersion::V3 => {
            return refuse(
                "has no values, and nothing says what it is to hold",
                &spelled("string"),
            );
        }
        DataType::Dictionary(_, values) => storable(values, path, overrides, version)?,
        DataType::RunEndEncoded(_, values) => {
            storable(values.data_type(), path, overrides, version)?
        }
        DataType::List(element)
        | DataType::LargeList(element)
        | DataType::FixedSizeList(element, _)
        | DataType::ListView(element)
        | DataType::LargeListView(element) => DataType::List(within(element, "element")?),
        DataType::Struct(fields) => {
            let fields = fields.iter().map(|f| within(f, f.name()));
            DataType::Struct(fields.collect::<RResult<_>>()?)
        }
        DataType::Map(entries, sorted) => {
            let data_type = match entries.data_type() {
                DataType::Struct(pair) if pair.len() == 2 => DataType::Struct(Fields::from(vec![
                    within(&pair[0], "key")?,
                    within(&pair[1], "value")?,
                ])),
                other => other.clone(),
            };
            let entries = entries.as_ref().clone().with_data_type(data_type);
            DataType::Map(Arc::new(entries), *sorted)
        }
        other => other.clone(),
    })
}

/// Apply `overrides` to the fields of `schema`, those inside its columns too.
///
/// Field ids are kept, so this happens after they were assigned and before the
/// schema reaches the catalog.
fn apply_overrides(schema: Schema, overrides: &HashMap<String, ColumnOverride>) -> RResult<Schema> {
    if overrides.is_empty() {
        return Ok(schema);
    }
    let mut seen = Vec::new();
    let fields = schema.as_struct().fields().iter();
    let rebuilt = fields
        .map(|f| override_field(f, f.name.clone(), overrides, &mut seen))
        .collect::<RResult<Vec<_>>>()?;
    if let Some(name) = overrides.keys().find(|name| !seen.contains(name)) {
        return Err(RError::new(format!(
            "cannot set the type, requiredness or doc of {name:?}: the data has no such \
             column.\nColumns are: {}",
            seen.join(", ")
        )));
    }
    Schema::builder()
        .with_schema_id(schema.schema_id())
        .with_identifier_field_ids(schema.identifier_field_ids())
        .with_fields(rebuilt)
        .build()
        .map_err(|e| ctx("could not apply the column types", e))
}

/// The field that is called `path` with its override and those of the fields inside it, whose
/// names are added to `seen`.
fn override_field(
    field: &NestedFieldRef,
    path: String,
    overrides: &HashMap<String, ColumnOverride>,
    seen: &mut Vec<String>,
) -> RResult<NestedFieldRef> {
    seen.push(path.clone());
    let mut inside = |f: &NestedFieldRef| {
        let path = format!("{path}.{}", f.name);
        override_field(f, path, overrides, seen)
    };
    let own = overrides.get(&path);
    let mut new = field.as_ref().clone();
    new.field_type = Box::new(match own.and_then(|o| o.field_type.as_ref()) {
        Some(chosen) => parse_type(chosen)?,
        None => match field.field_type.as_ref() {
            Type::Struct(s) => {
                let fields = s.fields().iter().map(inside);
                Type::Struct(StructType::new(fields.collect::<RResult<_>>()?))
            }
            Type::List(l) => Type::List(ListType::new(inside(&l.element_field)?)),
            Type::Map(m) => {
                let key = inside(&m.key_field)?;
                Type::Map(MapType::new(key, inside(&m.value_field)?))
            }
            other => other.clone(),
        },
    });
    if let Some(own) = own {
        new.required = own.required.unwrap_or(field.required);
        new.doc = own.doc.clone().or(new.doc);
    }
    Ok(Arc::new(new))
}

/// The id of the top-level column `name`, or an error listing the columns.
fn source_id(schema: &Schema, name: &str, what: &str) -> RResult<i32> {
    match schema.as_struct().field_by_name(name) {
        Some(f) => Ok(f.id),
        None => {
            let fields = schema.as_struct().fields().iter();
            let have: Vec<&str> = fields.map(|f| f.name.as_str()).collect();
            Err(RError::new(format!(
                "cannot {what} by {name:?}: the table has no such column.\nColumns are: {}",
                have.join(", ")
            )))
        }
    }
}

fn parse_transform(spelling: &str) -> RResult<Transform> {
    let t = Transform::from_str(spelling)
        .map_err(|e| ctx(&format!("{spelling:?} is not a partition transform"), e))?;
    if matches!(t, Transform::Unknown) {
        return Err(RError::new(format!(
            "{spelling:?} is not a partition transform"
        )));
    }
    Ok(t)
}

/// A partition field as `partition_by` takes it.
pub fn partition_label(transform: &Transform, source: &str) -> String {
    match transform {
        Transform::Identity => source.to_string(),
        Transform::Bucket(n) => format!("bucket({n}, {source})"),
        Transform::Truncate(width) => format!("truncate({width}, {source})"),
        other => format!("{other}({source})"),
    }
}

/// The id of the column `source` and the transform that `spelling` says, if it applies to it.
pub fn partition_source(
    schema: &Schema,
    source: &str,
    spelling: &str,
) -> RResult<(i32, Transform)> {
    let id = source_id(schema, source, "partition")?;
    let transform = parse_transform(spelling)?;
    if let Some(field) = schema.field_by_id(id)
        && transform.result_type(&field.field_type).is_err()
    {
        return Err(RError::new(format!(
            "cannot partition {source:?} by {spelling}: that transform does not apply to {} \
             columns",
            type_label(&field.field_type)
        )));
    }
    Ok((id, transform))
}

/// Build the unbound partition spec R described, against `schema`.
pub fn partition_spec(
    schema: &Schema,
    fields: &[PartitionFieldSpec],
) -> RResult<UnboundPartitionSpec> {
    let mut builder = UnboundPartitionSpec::builder();
    for f in fields {
        let (id, transform) = partition_source(schema, &f.source, &f.transform)?;
        builder = UnboundPartitionField::builder()
            .source_ids(vec![id])
            .name(f.name.clone())
            .transform(transform)
            .build()
            .and_then(|field| builder.add_partition_field(field))
            .map_err(|e| ctx("invalid partition spec", e))?;
    }
    Ok(builder.build())
}

fn has_order(ty: &Type) -> bool {
    match ty {
        Type::Primitive(PrimitiveType::Geometry(_) | PrimitiveType::Geography(_)) => false,
        ty => ty.is_primitive(),
    }
}

/// Build the sort order R described, against `schema`.
pub fn sort_order(schema: &Schema, fields: &[SortFieldSpec]) -> RResult<SortOrder> {
    let mut sort_fields = Vec::with_capacity(fields.len());
    for f in fields {
        let id = source_id(schema, &f.source, "sort")?;
        if let Some(field) = schema.field_by_id(id)
            && !has_order(&field.field_type)
        {
            return Err(RError::new(format!(
                "cannot sort by {:?}: Iceberg has no order for {} columns",
                f.source,
                type_label(&field.field_type)
            )));
        }
        let direction = match f.direction.as_str() {
            "asc" => SortDirection::Ascending,
            "desc" => SortDirection::Descending,
            other => return Err(RError::new(format!("unknown sort direction {other:?}"))),
        };
        let null_order = match f.null_order.as_str() {
            "first" => NullOrder::First,
            "last" => NullOrder::Last,
            other => return Err(RError::new(format!("unknown null order {other:?}"))),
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
        other => Err(RError::new(format!(
            "format version {other} is not an Iceberg table spec version"
        ))),
    }
}

/// That a column cannot have this name, which Iceberg has for a column of metadata, such as
/// `_file`. Spark does not read a table with one, and says so only when it is read.
pub fn metadata_name(name: &str) -> RError {
    RError::new(format!(
        "a column cannot be called {name:?}: Iceberg keeps that name for metadata, and other \
         engines refuse to read a table that uses it."
    ))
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
    let overrides: HashMap<String, ColumnOverride> = parse_json(overrides_json, "column types")?;
    let version = format_version(version)?;
    let schema = iceberg_schema(&arrow_schema, &overrides, version)?;
    let mut names = schema.as_struct().fields().iter().map(|f| f.name.as_str());
    if let Some(name) = names.find(|name| is_metadata_column_name(name)) {
        return Err(metadata_name(name));
    }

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
        .format_version(version)
        .build();

    let table = block_on(cat.inner.create_table(&ns, creation)).map_err(|e| {
        let e = ctx(
            &format!("could not create table {:?}", ident_label(&ns, name)),
            e,
        );
        // A server can create the table and lose the answer. It was not there
        // before, or the error would have said so.
        let ident = TableIdent::new(ns.clone(), name.to_string());
        if matches!(e.kind(), Kind::Other | Kind::TimedOut)
            && matches!(block_on(cat.inner.table_exists(&ident)), Ok(true))
        {
            return e.with_line(
                "The table is there now, so it was created and the answer was lost. Open it with \
                 icebergr_table().",
            );
        }
        e
    })?;

    Ok(cat.handle(table))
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
    Ok(cat.handle(table))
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
    let at = tbl.read_at(snapshot_id.into_option(), None)?;
    let schema = tbl.schema_at(&at)?;
    let fields = schema.as_struct().fields();

    let ids: Vec<i32> = fields.iter().map(|f| f.id).collect();
    let names: Vec<String> = fields.iter().map(|f| f.name.clone()).collect();
    let types: Vec<String> = fields.iter().map(|f| type_label(&f.field_type)).collect();
    let required: Vec<bool> = fields.iter().map(|f| f.required).collect();
    let identifiers: Vec<i32> = schema.identifier_field_ids().collect();
    let identifier: Vec<bool> = fields.iter().map(|f| identifiers.contains(&f.id)).collect();
    let docs: Vec<Rstr> = fields
        .iter()
        .map(|f| match &f.doc {
            Some(d) => Rstr::from(d.clone()),
            None => Rstr::na(),
        })
        .collect();

    let default = |of: &NestedField, value: &Option<Literal>| -> RResult<Rstr> {
        let json = value
            .clone()
            .map(|value| value.try_into_json(&of.field_type));
        Ok(
            match json
                .transpose()
                .map_err(|e| ctx("could not read a default", e))?
            {
                None => Rstr::na(),
                Some(serde_json::Value::String(text)) => Rstr::from(text),
                Some(other) => Rstr::from(other.to_string()),
            },
        )
    };
    let initial = fields.iter().map(|f| default(f, &f.initial_default));
    let written = fields.iter().map(|f| default(f, &f.write_default));

    // Named `field_type`, not `type`: `type` is a Rust keyword, so `list!` cannot
    // take it as an argument name. icebergr_schema() renames it back to `type`,
    // which is what the R-facing tibble has always been documented to have.
    Ok(list!(
        field_id = ids,
        name = names,
        field_type = types,
        required = required,
        identifier = identifier,
        doc = docs,
        initial_default = initial.collect::<RResult<Vec<_>>>()?,
        write_default = written.collect::<RResult<Vec<_>>>()?,
        inside = inside_structs(schema.as_struct())
    ))
}

/// The fields of struct columns, at any depth: the path to the struct, and the field's own
/// name and type. Those of a struct in a list or a map belong to no single value of a row.
fn inside_structs(columns: &StructType) -> List {
    fn walk(path: &str, ty: &Type, found: &mut (Vec<String>, Vec<String>, Vec<String>)) {
        let Type::Struct(fields) = ty else { return };
        for field in fields.fields() {
            found.0.push(path.to_string());
            found.1.push(field.name.clone());
            found.2.push(type_label(&field.field_type));
            walk(&format!("{path}.{}", field.name), &field.field_type, found);
        }
    }
    let mut found = Default::default();
    for column in columns.fields() {
        walk(&column.name, &column.field_type, &mut found);
    }
    list!(parent = found.0, name = found.1, field_type = found.2)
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

/// Which state of the table a handle reads, for a copy of it that has to find the same one.
#[extendr]
fn rs_table_state(tbl: ExternalPtr<RTable>) -> List {
    let metadata = tbl.metadata();
    list!(
        snapshot_id = metadata.current_snapshot_id().map(|id| id.to_string()),
        schema_id = metadata.current_schema_id(),
        metadata_location = tbl.table.metadata_location().map(str::to_string)
    )
}

/// The table in the state that `rs_table_state()` said, or `NULL` if it is not there any more.
#[extendr]
fn rs_table_at(
    tbl: ExternalPtr<RTable>,
    snapshot_id: Nullable<String>,
    schema_id: i32,
    metadata_location: Nullable<String>,
) -> RResult<Nullable<ExternalPtr<RTable>>> {
    let now = tbl.metadata();
    let id = snapshot_id.into_option();
    let id = id.map(|id| parse_snapshot_id(&id)).transpose()?;
    if id.is_some_and(|id| now.snapshot_by_id(id).is_none())
        || now.schema_by_id(schema_id).is_none()
    {
        return Ok(Null);
    }
    if now.current_snapshot_id() == id && now.current_schema_id() == schema_id {
        return Ok(NotNull(tbl.at(tbl.table.clone())));
    }
    let failed = "could not go back to the state that was saved";
    let then = as_it_was(now, id, schema_id).map_err(|e| ctx(failed, e))?;
    let mut table = tbl.table.clone().into_builder().metadata(then);
    if let NotNull(location) = metadata_location {
        table = table.metadata_location(location);
    }
    Ok(NotNull(tbl.at(table.build().map_err(|e| ctx(failed, e))?)))
}

/// `now` with an earlier snapshot, or none, as its current one, and with the columns and the
/// log that it had then.
///
/// As JSON, because the builder takes this for a change of the table and adds it to the log.
fn as_it_was(
    now: &TableMetadata,
    snapshot: Option<i64>,
    schema_id: i32,
) -> serde_json::Result<TableMetadata> {
    let mut then = serde_json::to_value(now)?;
    then["current-schema-id"] = schema_id.into();
    then["current-snapshot-id"] = snapshot.into();
    if let Some(refs) = then.get_mut("refs").and_then(|refs| refs.as_object_mut()) {
        match (snapshot, refs.get_mut(MAIN_BRANCH)) {
            (Some(id), Some(main)) => main["snapshot-id"] = id.into(),
            (Some(id), None) => {
                let main = serde_json::json!({"snapshot-id": id, "type": "branch"});
                refs.insert(MAIN_BRANCH.to_string(), main);
            }
            (None, _) => {
                refs.remove(MAIN_BRANCH);
            }
        }
    }
    let log = then.get_mut("snapshot-log");
    if let Some(log) = log.and_then(|log| log.as_array_mut()) {
        // A table that has been rolled back is at the same snapshot for a second time.
        let last = |entry: &serde_json::Value| entry["snapshot-id"].as_i64() == snapshot;
        match log.iter().rposition(last) {
            Some(last) => log.truncate(last + 1),
            None if snapshot.is_none() => log.clear(),
            None => {}
        }
    }
    serde_json::from_value(then)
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

/// Snapshot references, branches and tags, sorted by name.
#[extendr]
fn rs_table_refs(tbl: ExternalPtr<RTable>) -> List {
    let mut entries: Vec<_> = tbl.metadata().refs().iter().collect();
    entries.sort_by_key(|(name, _)| *name);
    let num = |v: Option<i64>| -> Rfloat {
        match v {
            Some(n) => Rfloat::from(n as f64),
            None => Rfloat::na(),
        }
    };
    let mut names = Vec::new();
    let mut types = Vec::new();
    let mut ids = Vec::new();
    let mut min_keep = Vec::new();
    let mut max_snap_age = Vec::new();
    let mut max_ref_age = Vec::new();
    for (name, reference) in entries {
        let (kind, keep, snap_age, ref_age) = match &reference.retention {
            SnapshotRetention::Branch {
                min_snapshots_to_keep,
                max_snapshot_age_ms,
                max_ref_age_ms,
            } => (
                "branch",
                min_snapshots_to_keep.map(i64::from),
                *max_snapshot_age_ms,
                *max_ref_age_ms,
            ),
            SnapshotRetention::Tag { max_ref_age_ms } => ("tag", None, None, *max_ref_age_ms),
        };
        names.push(name.clone());
        types.push(kind.to_string());
        ids.push(reference.snapshot_id.to_string());
        min_keep.push(num(keep));
        max_snap_age.push(num(snap_age));
        max_ref_age.push(num(ref_age));
    }
    list!(
        name = names,
        type_ = types,
        snapshot_id = ids,
        min_snapshots_to_keep = min_keep,
        max_snapshot_age_ms = max_snap_age,
        max_ref_age_ms = max_ref_age
    )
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
    fn rs_check_unrestricted;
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
    fn rs_table_state;
    fn rs_table_at;
    fn rs_table_metadata_log;
    fn rs_table_refs;
    fn rs_table_properties;
}

#[cfg(test)]
mod tests {
    use arrow_schema::{Field, IntervalUnit};

    use super::*;

    fn as_iceberg(ty: DataType, version: FormatVersion) -> Result<String, String> {
        let arrow = ArrowSchema::new(vec![Field::new("x", ty, true)]);
        iceberg_schema(&arrow, &HashMap::new(), version)
            .map(|schema| type_label(&schema.as_struct().fields()[0].field_type))
            .map_err(|e| e.to_string())
    }

    #[test]
    fn every_arrow_type_that_an_iceberg_type_can_hold_becomes_it() {
        use DataType::*;
        let field = |ty| Arc::new(Field::new("item", ty, true));
        let zone = |zone: &str| Some(Arc::from(zone));
        let pair = Struct(Fields::from(vec![
            Field::new("k", Utf8, false),
            Field::new("v", Time32(TimeUnit::Second), true),
        ]));
        for (ty, want) in [
            (Timestamp(TimeUnit::Second, None), "timestamp"),
            (Timestamp(TimeUnit::Microsecond, zone("UTC")), "timestamptz"),
            (
                Timestamp(TimeUnit::Millisecond, zone("America/Chicago")),
                "timestamptz",
            ),
            (Time32(TimeUnit::Second), "time"),
            (Time64(TimeUnit::Nanosecond), "time"),
            (Date64, "date"),
            (Float16, "float"),
            (UInt32, "long"),
            (Decimal32(5, 2), "decimal(5, 2)"),
            (Decimal256(38, 2), "decimal(38, 2)"),
            (Dictionary(Box::new(Int8), Box::new(Date64)), "date"),
            (
                LargeList(field(Timestamp(TimeUnit::Second, zone("GMT")))),
                "list<timestamptz>",
            ),
            (FixedSizeList(field(Float16), 2), "list<float>"),
            (
                Struct(Fields::from(vec![Field::new("a", Date64, true)])),
                "struct<a: date>",
            ),
            (
                Map(Arc::new(Field::new("entries", pair, false)), false),
                "map<string, time>",
            ),
        ] {
            assert_eq!(
                as_iceberg(ty.clone(), FormatVersion::V2).as_deref(),
                Ok(want),
                "{ty}"
            );
        }
        let fine = Timestamp(TimeUnit::Nanosecond, zone("Asia/Tokyo"));
        assert_eq!(
            as_iceberg(fine, FormatVersion::V3).as_deref(),
            Ok("timestamptz_ns")
        );
    }

    #[test]
    fn an_arrow_type_that_iceberg_cannot_hold_is_refused_with_what_can_be_done() {
        use DataType::*;
        let types = [
            (
                Timestamp(TimeUnit::Nanosecond, None),
                "c(\"x\" = \"timestamp\")",
            ),
            (UInt64, "c(\"x\" = \"long\")"),
            (Decimal256(50, 2), "c(\"x\" = \"decimal(38, 10)\")"),
            (Decimal128(10, -2), "c(\"x\" = \"decimal(38, 0)\")"),
            (Duration(TimeUnit::Second), "c(\"x\" = \"long\")"),
            (Interval(IntervalUnit::YearMonth), "c(\"x\" = \"long\")"),
            (Null, "c(\"x\" = \"string\")"),
        ];
        for (ty, advice) in types {
            let said = as_iceberg(ty.clone(), FormatVersion::V2).unwrap_err();
            assert!(
                said.starts_with("column \"x\" ") && said.contains(advice),
                "{said}"
            );
            // `types` reaches into a column.
            let inside = Struct(Fields::from(vec![Field::new("a", ty.clone(), true)]));
            let said = as_iceberg(inside, FormatVersion::V2).unwrap_err();
            assert!(
                said.starts_with("column \"x.a\" ")
                    && said.contains(&advice.replace("\"x\"", "\"x.a\"")),
                "{said}"
            );

            let arrow = ArrowSchema::new(vec![Field::new("x", ty, true)]);
            let chosen = ColumnOverride {
                field_type: Some("string".to_string()),
                ..Default::default()
            };
            let overrides = HashMap::from([("x".to_string(), chosen)]);
            let schema = iceberg_schema(&arrow, &overrides, FormatVersion::V2).unwrap();
            assert_eq!(
                type_label(&schema.as_struct().fields()[0].field_type),
                "string"
            );
        }
    }
}
