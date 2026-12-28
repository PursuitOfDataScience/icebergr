//! Changes to a table's columns, and to what it is partitioned by.
//!
//! iceberg-rust's own action adds and drops columns. The rest of what Iceberg allows is
//! worked out here from the table's metadata: the new schema or partition spec, what else
//! has to follow, and what must not have changed in the table for a catalog to apply it.
//!
//! That happens twice. First on the metadata of the user's handle, where a mistake is an
//! error that says what to do, and then in the commit, on the metadata the table has by
//! that time; see `CustomAction` in iceberg-rust.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch};
use iceberg::arrow::arrow_primitive_to_literal;
use iceberg::metadata_columns::is_metadata_column_name;
use iceberg::spec::{
    FormatVersion, ListType, Literal, MapType, MappedField, NameMapping, NestedField,
    NestedFieldRef, PartitionField, PrimitiveLiteral, PrimitiveType, Schema, StructType,
    TableMetadata, Transform, Type, UnboundPartitionSpec,
};
use iceberg::transaction::ActionCommit;
use iceberg::{TableRequirement, TableUpdate};
use serde::Deserialize;

use crate::align::Aligner;
use crate::errors::{Kind, RError, RResult, ctx};
use crate::table::{
    check_version, metadata_name, parse_type, partition_label, partition_source, type_label,
};

/// What `icebergr_update_schema()` was asked for, except for the types of new columns.
///
/// Names are those of columns, or of fields inside them as Iceberg gives them: `place.lat`,
/// `tags.element`, `scores.value`.
#[derive(Debug, Default, Deserialize)]
#[serde(default)]
pub struct ColumnChanges {
    /// The struct that new columns go into.
    pub parent: Option<String>,
    pub drop: Vec<String>,
    /// Each old name with the new one.
    pub rename: Vec<(String, String)>,
    pub types: Vec<(String, String)>,
    /// `None` takes the documentation away.
    pub doc: Vec<(String, Option<String>)>,
    pub optional: Vec<String>,
    /// The columns that identify a row, if they are to be others than now.
    pub identifier: Option<Vec<String>>,
    /// A row with what columns hold where nobody says. A missing value stands for nothing.
    #[serde(skip)]
    pub defaults: Option<RecordBatch>,
    /// A column, where to put it (`first`, `last`, `before` or `after`), and the one that it
    /// is to be before or after.
    #[serde(rename = "move")]
    pub places: Vec<(String, String, Option<String>)>,
}

/// A table's columns after a change, and the change as a catalog is asked for it.
pub struct Evolved {
    pub schema: Schema,
    pub commit: ActionCommit,
}

/// What a field is directly inside of.
#[derive(Clone, Copy, PartialEq)]
enum Within {
    Table,
    Struct(i32),
    /// A list or a map, whose element, key and value have no names of their own.
    Container,
}

#[derive(Clone, Copy)]
struct Place {
    within: Within,
    /// It is the key of a map, or in one. Those cannot change.
    in_key: bool,
}

/// A schema, with the place of each field.
struct Columns {
    schema: Schema,
    places: HashMap<i32, Place>,
}

impl Columns {
    fn new(schema: Schema) -> Columns {
        fn note(field: &NestedField, place: Place, places: &mut HashMap<i32, Place>) {
            places.insert(field.id, place);
            let within = match field.field_type.as_ref() {
                Type::Struct(_) => Within::Struct(field.id),
                _ => Within::Container,
            };
            let is_map = matches!(field.field_type.as_ref(), Type::Map(_));
            for (i, inside) in inside(field).iter().enumerate() {
                let in_key = place.in_key || (is_map && i == 0);
                note(inside, Place { within, in_key }, places);
            }
        }
        let mut places = HashMap::new();
        for field in schema.as_struct().fields() {
            let place = Place {
                within: Within::Table,
                in_key: false,
            };
            note(field, place, &mut places);
        }
        Columns { schema, places }
    }

    /// The field called `name`, for an error that says what cannot be done with it if there
    /// is none, or if it is the key of a map.
    fn find(&self, name: &str, what: &str) -> RResult<(&NestedFieldRef, Within)> {
        let field = self
            .schema
            .field_by_name(name)
            .ok_or_else(|| self.no_such(name, what))?;
        let place = self.places[&field.id];
        if place.in_key {
            return Err(RError::new(format!(
                "cannot {what} {name:?}: the keys of a map stay as they are."
            )));
        }
        Ok((field, place.within))
    }

    fn no_such(&self, name: &str, what: &str) -> RError {
        let names = |fields: &[NestedFieldRef]| {
            let names: Vec<&str> = fields.iter().map(|f| f.name.as_str()).collect();
            names.join(", ")
        };
        // `s.z` where there is a column `s`.
        let parent = name
            .rmatch_indices('.')
            .find_map(|(at, _)| Some((&name[..at], self.schema.field_by_name(&name[..at])?)));
        RError::new(match parent {
            Some((parent, field)) => match struct_in(field) {
                Some((_, s)) => format!(
                    "cannot {what} {name:?}: {parent:?} has no such field.\nIts fields are: {}",
                    names(s.fields())
                ),
                None => format!(
                    "cannot {what} {name:?}: {parent:?} has no such field.\nIts type is {}.",
                    type_label(&field.field_type)
                ),
            },
            None => format!(
                "cannot {what} {name:?}: the table has no such column.\nColumns are: {}",
                names(self.schema.as_struct().fields())
            ),
        })
    }

    /// The fields that are directly inside `within`.
    fn fields_in(&self, within: Within) -> &[NestedFieldRef] {
        match within {
            Within::Table => self.schema.as_struct().fields(),
            Within::Struct(id) => {
                match self.schema.field_by_id(id).map(|f| f.field_type.as_ref()) {
                    Some(Type::Struct(s)) => s.fields(),
                    _ => &[],
                }
            }
            Within::Container => &[],
        }
    }
}

/// The fields directly inside a field: of a struct, the element of a list, the key and the
/// value of a map.
fn inside(field: &NestedField) -> Vec<NestedFieldRef> {
    match field.field_type.as_ref() {
        Type::Struct(s) => s.fields().to_vec(),
        Type::List(l) => vec![l.element_field.clone()],
        Type::Map(m) => vec![m.key_field.clone(), m.value_field.clone()],
        _ => vec![],
    }
}

/// The struct that a column is, or that a list or map holds, with the id of its field.
fn struct_in(field: &NestedField) -> Option<(i32, &StructType)> {
    let holder = match field.field_type.as_ref() {
        Type::List(l) => &l.element_field,
        Type::Map(m) => &m.value_field,
        _ => field,
    };
    match holder.field_type.as_ref() {
        Type::Struct(s) => Some((holder.id, s)),
        _ => None,
    }
}

/// `field` with `change` made to it and to every field inside it, and `arrange` to the fields
/// of each struct.
fn rebuild(
    field: &NestedFieldRef,
    change: &dyn Fn(&mut NestedField),
    arrange: &dyn Fn(Within, &mut Vec<NestedFieldRef>),
) -> NestedFieldRef {
    let one = |f: &NestedFieldRef| rebuild(f, change, arrange);
    let mut new = field.as_ref().clone();
    let field_type = match field.field_type.as_ref() {
        Type::Struct(s) => Some(Type::Struct(StructType::new(rebuild_all(
            s.fields(),
            Within::Struct(field.id),
            change,
            arrange,
        )))),
        Type::List(l) => Some(Type::List(ListType::new(one(&l.element_field)))),
        Type::Map(m) => Some(Type::Map(MapType::new(
            one(&m.key_field),
            one(&m.value_field),
        ))),
        _ => None,
    };
    if let Some(field_type) = field_type {
        *new.field_type = field_type;
    }
    change(&mut new);
    Arc::new(new)
}

fn rebuild_all(
    fields: &[NestedFieldRef],
    within: Within,
    change: &dyn Fn(&mut NestedField),
    arrange: &dyn Fn(Within, &mut Vec<NestedFieldRef>),
) -> Vec<NestedFieldRef> {
    let mut fields: Vec<NestedFieldRef> =
        fields.iter().map(|f| rebuild(f, change, arrange)).collect();
    arrange(within, &mut fields);
    fields
}

/// `field` with new ids for it and all that is inside it, the first after `last`.
fn numbered(field: &NestedField, last: &mut i32) -> NestedFieldRef {
    *last += 1;
    let mut new = field.clone();
    new.id = *last;
    let mut one = |f: &NestedFieldRef| numbered(f, last);
    let field_type = match field.field_type.as_ref() {
        Type::Struct(s) => Some(Type::Struct(StructType::new(
            s.fields().iter().map(one).collect(),
        ))),
        Type::List(l) => Some(Type::List(ListType::new(one(&l.element_field)))),
        Type::Map(m) => {
            let key = one(&m.key_field);
            Some(Type::Map(MapType::new(key, one(&m.value_field))))
        }
        _ => None,
    };
    if let Some(field_type) = field_type {
        *new.field_type = field_type;
    }
    Arc::new(new)
}

/// Whether files with values of type `from` can be read as `to`. Format version 3 allows a date
/// to become a timestamp as well, which Iceberg's Java library does not read yet.
pub fn widens(from: &PrimitiveType, to: &PrimitiveType) -> bool {
    use PrimitiveType::{Decimal, Double, Float, Int, Long};
    match (from, to) {
        (Int, Long) | (Float, Double) => true,
        (
            Decimal { precision, scale },
            Decimal {
                precision: more,
                scale: same,
            },
        ) => more > precision && same == scale,
        _ => false,
    }
}

/// The same value in the wider type `to`.
fn widened(value: Literal, to: &Type) -> Literal {
    match (value, to.as_primitive_type()) {
        (Literal::Primitive(PrimitiveLiteral::Int(x)), Some(PrimitiveType::Long)) => {
            Literal::long(x)
        }
        (Literal::Primitive(PrimitiveLiteral::Float(x)), Some(PrimitiveType::Double)) => {
            Literal::double(x.0)
        }
        // A decimal is the number of its smallest units, however many digits it may have.
        (value, _) => value,
    }
}

/// What `value`, an array with one value from R, is in a column called `name` of this type.
fn default_value(name: &str, ty: &Type, value: &ArrayRef) -> RResult<Option<Literal>> {
    let failed = |e| ctx(&format!("could not use the default of {name:?}"), e);
    let Type::Primitive(primitive) = ty else {
        return Err(RError::new(format!(
            "cannot set a default for {name:?}, which is {}: only a column of plain values has one.",
            type_label(ty)
        )));
    };
    let holds_none = matches!(
        primitive,
        PrimitiveType::Unknown | PrimitiveType::Geometry(_) | PrimitiveType::Geography(_)
    );
    if holds_none && value.logical_null_count() == 0 {
        return Err(RError::new(format!(
            "cannot set a default for {name:?}: Iceberg has none for the type {}.",
            type_label(ty)
        )));
    }
    let column = NestedField::optional(1, name, ty.clone());
    let schema = Schema::builder()
        .with_fields([column.into()])
        .build()
        .map_err(failed)?;
    let fitted = Aligner::new(schema.into(), false, true)?.align_default(value)?;
    let value = arrow_primitive_to_literal(&fitted, ty).map_err(failed)?;
    let value = value.into_iter().next().flatten();
    let finite = match &value {
        Some(Literal::Primitive(PrimitiveLiteral::Float(x))) => x.is_finite(),
        Some(Literal::Primitive(PrimitiveLiteral::Double(x))) => x.is_finite(),
        _ => true,
    };
    if !finite {
        return Err(RError::new(format!(
            "the default of {name:?} must be a number, and not NaN or infinite: Iceberg has no way \
             to write those down."
        )));
    }
    Ok(value)
}

/// Work out the columns of `table` with those of `add`, whose ids are still to be given,
/// and with `changes`. `None` if they are what the table has.
///
/// Columns are dropped, renamed and added first. The other changes then go by the names
/// that the columns have after that.
pub fn evolve_schema(
    table: &TableMetadata,
    add: &[NestedFieldRef],
    changes: &ColumnChanges,
) -> RResult<Option<Evolved>> {
    let current = table.current_schema();
    let old = Columns::new(current.as_ref().clone());

    let mut dropped = HashSet::new();
    for name in &changes.drop {
        let (field, within) = old.find(name, "drop")?;
        if within == Within::Container {
            return Err(RError::new(format!(
                "cannot drop {name:?}: a list or map is nothing without it.\nDrop the whole \
                 column, or a field inside {name:?}, if it has any."
            )));
        }
        dropped.insert(field.id);
    }

    let mut renamed: HashMap<i32, &str> = HashMap::new();
    for (from, to) in &changes.rename {
        let (field, within) = old.find(from, "rename")?;
        if within == Within::Container {
            return Err(RError::new(format!(
                "cannot rename {from:?}: what a list or map holds has the name that Iceberg \
                 gives it."
            )));
        }
        if dropped.contains(&field.id) {
            return Err(RError::new(format!("cannot rename {from:?} and drop it.")));
        }
        // `s.b` for `s.a` is a field `b`, and not one called `s.b`.
        let beside = from.strip_suffix(field.name.as_str()).unwrap_or("");
        let to = match to.strip_prefix(beside) {
            Some(own) if !own.is_empty() => own,
            _ => to.as_str(),
        };
        if within == Within::Table && is_metadata_column_name(to) {
            return Err(metadata_name(to));
        }
        if renamed.insert(field.id, to).is_some() {
            return Err(RError::new(format!("cannot rename {from:?} twice.")));
        }
    }

    // Whether a field in `within`, other than `but`, will have this name.
    let taken = |within: Within, name: &str, but: Option<i32>| {
        old.fields_in(within).iter().any(|f| {
            Some(f.id) != but
                && !dropped.contains(&f.id)
                && *renamed.get(&f.id).unwrap_or(&f.name.as_str()) == name
        })
    };
    for (from, _) in &changes.rename {
        let (field, within) = old.find(from, "rename")?;
        let to = renamed[&field.id];
        if taken(within, to, Some(field.id)) {
            return Err(RError::new(format!(
                "cannot rename {from:?} to {to:?}: there is a column of that name.\nDrop or \
                 rename it in the same call, or choose another name."
            )));
        }
    }

    let into = match &changes.parent {
        None => Within::Table,
        Some(parent) => {
            let (field, _) = old.find(parent, "add columns to")?;
            let Some((id, _)) = struct_in(field) else {
                return Err(RError::new(format!(
                    "cannot add columns to {parent:?}: only a struct has columns, and its type is {}.",
                    type_label(&field.field_type)
                )));
            };
            Within::Struct(id)
        }
    };
    let has_default = |name: &str| {
        let given = changes.defaults.as_ref()?.column_by_name(name)?;
        (given.logical_null_count() == 0).then_some(())
    };
    let mut last_id = table.last_column_id();
    let mut added = Vec::with_capacity(add.len());
    for column in add {
        let name = &column.name;
        if column.required && has_default(name).is_none() {
            return Err(RError::new(format!(
                "cannot add {name:?} as a required column: the rows that are in the table have no \
                 value for it.\n\
                 Say with `default` what they have there, which a table of format version 3 can \
                 hold, or add it as optional."
            )));
        }
        if into == Within::Table && is_metadata_column_name(name) {
            return Err(metadata_name(name));
        }
        if taken(into, name, None) {
            let holder = match &changes.parent {
                Some(parent) => format!("{parent:?}"),
                None => "the table".to_string(),
            };
            return Err(RError::new(format!(
                "{holder} already has {name:?}.\nDrop it in the same call, or give the new \
                 column another name."
            )));
        }
        added.push(numbered(column, &mut last_id));
    }

    let rename = |field: &mut NestedField| {
        if let Some(name) = renamed.get(&field.id) {
            field.name = name.to_string();
        }
    };
    let drop_and_add = |within: Within, fields: &mut Vec<NestedFieldRef>| {
        fields.retain(|f| !dropped.contains(&f.id));
        if within == into {
            fields.extend(added.iter().cloned());
        }
    };
    let columns = current.as_struct().fields();
    let fields = rebuild_all(columns, Within::Table, &rename, &drop_and_add);
    let build = |fields: Vec<NestedFieldRef>, identifier: Vec<i32>| {
        Schema::builder()
            .with_fields(fields)
            .with_identifier_field_ids(identifier)
            .build()
            .map_err(|e| ctx("the table cannot have these columns", e))
    };
    let new = Columns::new(build(fields.clone(), vec![])?);
    if let Some(parent) = &changes.parent
        && let Within::Struct(id) = into
        && !new.places.contains_key(&id)
    {
        return Err(RError::new(format!(
            "cannot add columns to {parent:?} and drop it."
        )));
    }
    for name in &changes.drop {
        let (_, within) = old.find(name, "drop")?;
        if !old.fields_in(within).is_empty() && new.fields_in(within).is_empty() {
            let left = match within {
                // Its struct is dropped as well.
                Within::Struct(id) if !new.places.contains_key(&id) => continue,
                Within::Struct(id) => {
                    format!("{:?}", new.schema.name_by_field_id(id).unwrap_or(""))
                }
                _ => "the table".to_string(),
            };
            return Err(RError::new(format!(
                "cannot drop {name:?}: {left} would have no column left."
            )));
        }
    }

    let find = |name: &str, what: &str| {
        if new.schema.field_by_name(name).is_none()
            && let Some(field) = old.schema.field_by_name(name)
        {
            return Err(RError::new(match new.schema.name_by_field_id(field.id) {
                Some(now) => format!(
                    "cannot {what} {name:?}: the same call renames it.\nCall it {now:?} there."
                ),
                None => format!("cannot {what} {name:?}: the same call drops it."),
            }));
        }
        new.find(name, what)
    };

    let mut types = HashMap::new();
    for (name, spelling) in &changes.types {
        let (field, _) = find(name, "change the type of")?;
        let to = parse_type(spelling)?;
        let from = match field.field_type.as_ref() {
            Type::Primitive(from) => from,
            Type::Variant(_) if matches!(to, Type::Variant(_)) => continue,
            other => {
                let example = inside(field).pop().map_or(String::new(), |f| {
                    format!(
                        "\nThe type of a field inside it can, as in \"{name}.{}\".",
                        f.name
                    )
                });
                return Err(RError::new(format!(
                    "cannot change the type of {name:?}, which is {}.{example}",
                    type_label(other)
                )));
            }
        };
        let fits = match &to {
            // No file has a value of it.
            _ if *from == PrimitiveType::Unknown => true,
            Type::Primitive(to) => from == to || widens(from, to),
            _ => false,
        };
        if !fits {
            let to = type_label(&to);
            return Err(RError::new(format!(
                "cannot change {name:?} from {from} to {to}.\nThe files that are there stay as \
                 they are, so Iceberg allows only what holds every value they have: int to long, \
                 float to double, and a decimal to one with more digits and as many places.\nFor \
                 another type, add a column and write the values into it."
            )));
        }
        let mut new = field.as_ref().clone();
        *new.field_type = to.clone();
        check_version(&new, name, table.format_version())?;
        types.insert(field.id, to);
    }

    let mut docs = HashMap::new();
    for (name, doc) in &changes.doc {
        let (field, within) = find(name, "document")?;
        if within == Within::Container {
            return Err(RError::new(format!(
                "cannot document {name:?}: Iceberg has no place for that.\nDocument the column \
                 it is in."
            )));
        }
        docs.insert(field.id, doc);
    }

    let mut optional = HashSet::new();
    for name in &changes.optional {
        optional.insert(find(name, "allow missing values in")?.0.id);
    }

    let mut defaults = HashMap::new();
    let given = changes.defaults.iter();
    let given = given.flat_map(|row| row.schema_ref().fields().iter().zip(row.columns()));
    for (column, value) in given {
        let name = column.name();
        let (field, within) = find(name, "set a default for")?;
        if table.format_version() < FormatVersion::V3 {
            return Err(RError::new(format!(
                "cannot set a default for {name:?}: tables have those from format version 3 on, \
                 and this one has version {}.\n\
                 `icebergr_upgrade_format(tbl, version = 3)` upgrades it.",
                table.format_version() as u8
            )));
        }
        if within != Within::Table {
            return Err(RError::new(format!(
                "cannot set a default for {name:?}: a column can have one, and a field inside a \
                 column not yet."
            )));
        }
        let ty = types.get(&field.id).unwrap_or(&field.field_type);
        let value = default_value(name, ty, value)?;
        if value.is_none() && field.required && field.id > table.last_column_id() {
            return Err(RError::new(format!(
                "cannot add {name:?} as a required column without a default."
            )));
        }
        defaults.insert(field.id, value);
    }

    let identifier: Vec<i32> = match &changes.identifier {
        None => current.identifier_field_ids().collect(),
        Some(names) => {
            let ids = names
                .iter()
                .map(|name| Ok(find(name, "identify rows by")?.0.id));
            ids.collect::<RResult<_>>()?
        }
    };

    let set = |field: &mut NestedField| {
        if let Some(to) = types.get(&field.id) {
            *field.field_type = to.clone();
            field.initial_default = field.initial_default.take().map(|x| widened(x, to));
            field.write_default = field.write_default.take().map(|x| widened(x, to));
        }
        if let Some(value) = defaults.get(&field.id) {
            // What rows from before have cannot change any more.
            if field.id > table.last_column_id() {
                field.initial_default = value.clone();
            }
            field.write_default = value.clone();
        }
        if let Some(doc) = docs.get(&field.id) {
            field.doc = (*doc).clone();
        }
        if optional.contains(&field.id) {
            field.required = false;
        }
    };
    let mut fields = rebuild_all(&fields, Within::Table, &set, &|_, _| {});
    for (name, place, other) in &changes.places {
        let (field, within) = find(name, "move")?;
        if within == Within::Container {
            return Err(RError::new(format!(
                "cannot move {name:?}: a list or map has it where it is."
            )));
        }
        let other = match other {
            None => None,
            Some(other) => {
                // Beside it, or by its whole name.
                let beside = new.fields_in(within).iter().find(|f| f.name == *other);
                let found = match beside {
                    Some(field) => field,
                    None => find(other, &format!("move {name:?} {place}"))?.0,
                };
                if new.places[&found.id].within != within || found.id == field.id {
                    return Err(RError::new(format!(
                        "cannot move {name:?} {place} {other:?}: a column moves only among the \
                         others it is with."
                    )));
                }
                Some(found.id)
            }
        };
        let id = field.id;
        let arrange = |at: Within, fields: &mut Vec<NestedFieldRef>| {
            if at != within {
                return;
            }
            let position =
                |fields: &[NestedFieldRef], id: i32| fields.iter().position(|f| f.id == id);
            let Some(from) = position(fields, id) else {
                return;
            };
            let field = fields.remove(from);
            let beside = other.and_then(|other| position(fields, other));
            let to = match (place.as_str(), beside) {
                ("first", _) => 0,
                ("before", Some(at)) => at,
                ("after", Some(at)) => at + 1,
                _ => fields.len(),
            };
            fields.insert(to, field);
        };
        fields = rebuild_all(&fields, Within::Table, &|_| {}, &arrange);
    }

    let new = Columns::new(build(fields.clone(), vec![])?);
    check_identifier(&old, &new, &identifier, changes)?;
    let schema = build(fields, identifier)?;
    let ids = |s: &Schema| s.identifier_field_ids().collect::<HashSet<_>>();
    if schema.as_struct() == current.as_struct() && ids(&schema) == ids(current) {
        return Ok(None);
    }
    check_others(table, &schema)?;

    let mut updates = vec![
        TableUpdate::AddSchema {
            schema: schema.clone(),
        },
        TableUpdate::SetCurrentSchema { schema_id: -1 },
    ];
    let (mut set, removals) = follow_names(table, &schema);
    if let Some(mapping) = table.properties().get(NAME_MAPPING)
        && let Ok(mapping) = mapping.parse::<NameMapping>()
    {
        let changed = |id: i32| id > table.last_column_id() || renamed.contains_key(&id);
        let entries: Vec<&MappedField> = mapping.fields().iter().collect();
        let mapping = remap(&entries, schema.as_struct().fields(), &changed)?;
        let json = serde_json::to_string(&NameMapping::new(mapping))
            .map_err(|e| ctx("internal error: could not write the name mapping", e))?;
        if table.properties().get(NAME_MAPPING) != Some(&json) {
            set.insert(NAME_MAPPING.to_string(), json);
        }
    }
    if !removals.is_empty() {
        updates.push(TableUpdate::RemoveProperties { removals });
    }
    if !set.is_empty() {
        updates.push(TableUpdate::SetProperties { updates: set });
    }

    let mut requirements = vec![TableRequirement::CurrentSchemaIdMatch {
        current_schema_id: current.schema_id(),
    }];
    if !added.is_empty() {
        requirements.push(TableRequirement::LastAssignedFieldIdMatch {
            last_assigned_field_id: table.last_column_id(),
        });
    }
    Ok(Some(Evolved {
        schema,
        commit: ActionCommit::new(updates, requirements),
    }))
}

/// `schema` with the columns `new`, which the data has and it does not: as `table` has them by
/// now, or as it will once it gets them.
pub fn with_new_columns(
    schema: &Schema,
    new: &[NestedFieldRef],
    table: &TableMetadata,
) -> RResult<Schema> {
    let missing = not_in(table, new);
    let evolved = evolve_schema(table, &missing, &ColumnChanges::default())?;
    let after = evolved.as_ref().map(|e| &e.schema);
    let after = after.unwrap_or(table.current_schema());
    let mut fields = schema.as_struct().fields().to_vec();
    fields.extend(
        new.iter()
            .filter_map(|c| after.field_by_name(&c.name))
            .cloned(),
    );
    Schema::builder()
        .with_fields(fields)
        .with_identifier_field_ids(schema.identifier_field_ids())
        .build()
        // A column of `schema` has been given the name of a new one.
        .map_err(|_| columns_changed())
}

fn not_in(table: &TableMetadata, columns: &[NestedFieldRef]) -> Vec<NestedFieldRef> {
    let there = |c: &&NestedFieldRef| table.current_schema().field_by_name(&c.name).is_some();
    columns.iter().filter(|c| !there(c)).cloned().collect()
}

/// What gives `table` the columns `new`, or nothing if it has them.
///
/// The rows are in files by then, whose columns have the numbers and types of `written`.
pub fn join(
    table: &TableMetadata,
    new: &[NestedFieldRef],
    written: &Schema,
) -> RResult<Option<ActionCommit>> {
    let columns = |schema: &Schema| -> Vec<Option<NestedFieldRef>> {
        new.iter()
            .map(|c| schema.field_by_name(&c.name).cloned())
            .collect()
    };
    match evolve_schema(table, &not_in(table, new), &ColumnChanges::default()) {
        Ok(None) if columns(table.current_schema()) == columns(written) => Ok(None),
        Ok(Some(evolved)) if columns(&evolved.schema) == columns(written) => {
            Ok(Some(evolved.commit))
        }
        _ => Err(columns_changed()),
    }
}

/// `icebergr_append()` looks for this one, and starts over.
fn columns_changed() -> RError {
    RError::new(
        "another writer changed the table's columns while the rows were being written.\n\
         Append them again, to what icebergr_reload() returns.",
    )
    .with_kind(Kind::Conflict)
}

/// Refuse columns that cannot identify a row, in the terms of what was asked for.
fn check_identifier(
    old: &Columns,
    new: &Columns,
    identifier: &[i32],
    changes: &ColumnChanges,
) -> RResult<()> {
    let instead = "Say in the same call what identifies a row from then on, with `identifier`, or \
                   `identifier = character()` for nothing.";
    for id in identifier {
        let Some(field) = new.schema.field_by_id(*id) else {
            let name = old.schema.name_by_field_id(*id).unwrap_or("");
            return Err(RError::new(format!(
                "cannot drop {name:?}: it identifies the table's rows.\n{instead}"
            )));
        };
        let name = new.schema.name_by_field_id(*id).unwrap_or("");
        let mut place = new.places[id].within;
        let mut optional = !field.required;
        while let Within::Struct(parent) = place {
            optional |= new.schema.field_by_id(parent).is_some_and(|f| !f.required);
            place = new.places[&parent].within;
        }
        let because = if optional && changes.identifier.is_none() {
            return Err(RError::new(format!(
                "cannot make {name:?} optional: it identifies the table's rows, so it always has \
                 a value.\n{instead}"
            )));
        } else if optional {
            "it is optional, and what identifies a row is never missing.\nA column is `required` \
             from the start, by icebergr_create_table()."
        } else if place == Within::Container {
            "it is inside a list or map."
        } else {
            match field.field_type.as_ref() {
                Type::Primitive(PrimitiveType::Float | PrimitiveType::Double) => {
                    "its numbers have fractions, and Iceberg does not compare those for this."
                }
                Type::Primitive(_) => continue,
                Type::Variant(_) => "its values are of no single type.",
                _ => "it holds other columns.\nName those, as in \"place.lat\".",
            }
        };
        return Err(RError::new(format!(
            "cannot identify rows by {name:?}: {because}"
        )));
    }
    Ok(())
}

/// Refuse a schema that the table's partitions or sort order do not go with.
fn check_others(table: &TableMetadata, schema: &Schema) -> RResult<()> {
    let was = |id: i32| table.current_schema().name_by_field_id(id).unwrap_or("");
    for field in table.default_partition_spec().fields() {
        if field.transform != Transform::Void && schema.field_by_id(field.source_id).is_none() {
            return Err(RError::new(format!(
                "cannot drop {:?}: the table is partitioned by it.\nStop that first, with \
                 icebergr_update_partitions(tbl, drop = {:?}).",
                was(field.source_id),
                field.name
            )));
        }
    }
    for field in &table.default_sort_order().fields {
        if schema.field_by_id(field.source_id).is_none() {
            return Err(RError::new(format!(
                "cannot drop {:?}: the table is sorted by it.\nGive it another order first, with \
                 icebergr_update_sort_order().",
                was(field.source_id)
            )));
        }
    }
    for field in table.partition_specs_iter().flat_map(|s| s.fields()) {
        if schema.field_by_id(field.source_id).is_some()
            && let Some(other) = schema.field_by_name(&field.name)
            && other.id != field.source_id
        {
            return Err(RError::new(format!(
                "a column cannot be called {:?}: that is the name of a partition field of {:?}, \
                 which the table has or had.",
                field.name,
                schema.name_by_field_id(field.source_id).unwrap_or("")
            )));
        }
    }
    Ok(())
}

/// Where a table says which column is which in files that do not number them.
pub const NAME_MAPPING: &str = "schema.name-mapping.default";

/// The names that columns have in files that do not number them: those that the table says, and
/// for every column the one that it has now.
pub fn name_mapping_of(table: &TableMetadata) -> RResult<NameMapping> {
    let said = match table.properties().get(NAME_MAPPING) {
        Some(json) => json
            .parse::<NameMapping>()
            .map_err(|e| ctx(&format!("the table's {NAME_MAPPING} cannot be read"), e))?,
        None => NameMapping::new(Vec::new()),
    };
    let entries: Vec<&MappedField> = said.fields().iter().collect();
    let fields = table.current_schema().as_struct().fields();
    remap(&entries, fields, &|_| true).map(NameMapping::new)
}

/// Settings of single columns, whose names are at the end of the key.
const OF_ONE_COLUMN: [&str; 4] = [
    "write.metadata.metrics.column.",
    "write.parquet.bloom-filter-enabled.column.",
    "write.parquet.bloom-filter-fpp.column.",
    "write.parquet.stats-enabled.column.",
];

/// The settings of single columns under the names of `schema`, and the keys to remove: those
/// of columns that have another name in it or are gone.
fn follow_names(table: &TableMetadata, schema: &Schema) -> (HashMap<String, String>, Vec<String>) {
    let mut set = HashMap::new();
    let mut remove = Vec::new();
    for (key, value) in table.properties() {
        let Some((prefix, name)) = OF_ONE_COLUMN
            .iter()
            .find_map(|prefix| Some((prefix, key.strip_prefix(prefix)?)))
        else {
            continue;
        };
        let current = table.current_schema();
        let Some(id) = current.field_id_by_name(name) else {
            continue;
        };
        match schema.name_by_field_id(id) {
            Some(now) if current.name_by_field_id(id) == Some(now) => {}
            Some(now) => {
                set.insert(format!("{prefix}{now}"), value.clone());
                remove.push(key.clone());
            }
            None => remove.push(key.clone()),
        }
    }
    remove.retain(|key| !set.contains_key(key));
    remove.sort();
    (set, remove)
}

/// The name mapping of `fields`, from the one there is.
///
/// A field keeps the names it had, since files have them, and gets its new one. A field that
/// was dropped keeps its entry. Only fields that `changed` get something new, so that a
/// mapping that leaves a column out still does.
fn remap(
    entries: &[&MappedField],
    fields: &[NestedFieldRef],
    changed: &dyn Fn(i32) -> bool,
) -> RResult<Vec<MappedField>> {
    let mut mapping = Vec::with_capacity(entries.len());
    for entry in entries {
        let mut names = entry.names().to_vec();
        let field = fields.iter().find(|f| Some(f.id) == entry.field_id());
        if let Some(field) = field
            && changed(field.id)
            && !names.contains(&field.name)
        {
            names.push(field.name.clone());
        }
        let within: Vec<&MappedField> = entry.fields().iter().map(Arc::as_ref).collect();
        let fields = field.map(|f| inside(f)).unwrap_or_default();
        let within = remap(&within, &fields, changed)?;
        mapping.push(MappedField::new(entry.field_id(), names, within));
    }
    for field in fields.iter().filter(|f| changed(f.id)) {
        if !entries.iter().any(|e| e.field_id() == Some(field.id)) {
            mapping.push(mapped(field));
        }
        let named = |e: &&MappedField| e.names().contains(&field.name);
        if mapping.iter().filter(named).count() > 1 {
            return Err(RError::new(format!(
                "a column cannot be called {:?} now: the table has files that give their columns \
                 only names, and there that is another one, which was renamed or dropped. Its \
                 values would be read as this column's.\nChoose a name that was not in use.",
                field.name
            )));
        }
    }
    Ok(mapping)
}

fn mapped(field: &NestedFieldRef) -> MappedField {
    let within = inside(field).iter().map(mapped).collect();
    MappedField::new(Some(field.id), vec![field.name.clone()], within)
}

/// What `icebergr_update_partitions()` was asked for.
#[derive(Debug, Deserialize)]
pub struct PartitionChanges {
    pub add: Vec<NewPartition>,
    /// The names of partition fields.
    pub drop: Vec<String>,
}

#[derive(Debug, Deserialize)]
pub struct NewPartition {
    source: String,
    transform: String,
    name: String,
    /// The user gave the name.
    named: bool,
}

/// Work out what `table` is partitioned by with `changes`. `None` if that is what it is.
///
/// The rules are those of Java's `UpdatePartitionSpec`. In format version 1 the ids of the
/// fields are their positions, so a field that is dropped stays, with nothing in it.
pub fn evolve_partitions(
    table: &TableMetadata,
    changes: &PartitionChanges,
) -> RResult<Option<ActionCommit>> {
    let schema = table.current_schema();
    let current = table.default_partition_spec().fields();
    let positional = table.format_version() == FormatVersion::V1;
    let is_live = |f: &&PartitionField| !(positional && f.transform == Transform::Void);

    let mut dropped = HashSet::new();
    for name in &changes.drop {
        let Some(field) = current.iter().filter(is_live).find(|f| f.name == *name) else {
            let have: Vec<&str> = current
                .iter()
                .filter(is_live)
                .map(|f| f.name.as_str())
                .collect();
            let have = if have.is_empty() {
                "It is not partitioned.".to_string()
            } else {
                format!("Its partition fields are: {}", have.join(", "))
            };
            return Err(RError::new(format!(
                "cannot drop {name:?}: the table has no such partition field.\n{have}"
            )));
        };
        dropped.insert(field.field_id);
    }
    let mut fields: Vec<PartitionField> = Vec::with_capacity(current.len() + changes.add.len());
    for field in current {
        let mut field = field.clone();
        if dropped.contains(&field.field_id) {
            if !positional {
                continue;
            }
            field.transform = Transform::Void;
        }
        fields.push(field);
    }

    let mut last_id = table.last_partition_id();
    for new in &changes.add {
        let (source_id, transform) = partition_source(schema, &new.source, &new.transform)?;
        let same = |f: &&PartitionField| f.source_id == source_id && f.transform == transform;
        if let Some(there) = fields.iter().filter(is_live).find(same) {
            return Err(RError::new(format!(
                "the table is already partitioned by {}, as {:?}.",
                partition_label(&transform, &new.source),
                there.name
            )));
        }
        // An equal field of an earlier spec is this one, and has its id.
        let earlier = table
            .partition_specs_iter()
            .filter(|_| !positional)
            .flat_map(|spec| spec.fields())
            .filter(same)
            .max_by_key(|f| f.field_id);
        let is_free = |name: &str| schema.field_by_name(name).is_none_or(|f| f.id == source_id);
        let name = match earlier {
            Some(field) if !new.named && is_free(&field.name) => &field.name,
            _ => &new.name,
        };
        let field_id = earlier.map(|f| f.field_id).unwrap_or_else(|| {
            last_id += 1;
            last_id
        });
        if !is_free(name) {
            return Err(RError::new(format!(
                "the partition field for {:?} cannot be called {name:?}, which is the name of \
                 another column.",
                new.source
            )));
        }
        let field = PartitionField {
            source_id,
            field_id,
            name: name.clone(),
            transform,
        };
        // What was dropped in format version 1 is still there after an upgrade.
        if let Some(there) = fields.iter_mut().find(|f| f.field_id == field_id) {
            *there = field;
            continue;
        }
        if let Some(other) = fields.iter_mut().find(|f| f.name == field.name) {
            if other.transform != Transform::Void {
                return Err(RError::new(format!(
                    "two partition fields cannot both be called {:?}.\nGive the new one \
                     another name, as in c({}_2 = {:?}).",
                    field.name,
                    new.source,
                    partition_label(&transform, &new.source)
                )));
            }
            other.name = format!("{}_{}", other.name, other.field_id);
        }
        fields.push(field);
    }
    if fields == current {
        return Ok(None);
    }

    // Through JSON, because the builder refuses what a table can come to have over time: two
    // units of time of one column.
    let id = table.partition_specs_iter().map(|s| s.spec_id()).max();
    let spec: UnboundPartitionSpec = serde_json::to_value(&fields)
        .and_then(|fields| serde_json::from_value(serde_json::json!({ "fields": fields })))
        .map_err(|e| ctx("internal error: could not write the partition spec", e))?;
    Ok(Some(ActionCommit::new(
        vec![
            TableUpdate::AddSpec {
                spec: spec.with_spec_id(id.unwrap_or(0) + 1),
            },
            TableUpdate::SetDefaultSpec { spec_id: -1 },
        ],
        vec![
            TableRequirement::LastAssignedPartitionIdMatch {
                last_assigned_partition_id: table.last_partition_id(),
            },
            TableRequirement::DefaultSpecIdMatch {
                default_spec_id: table.default_partition_spec_id(),
            },
        ],
    )))
}

#[cfg(test)]
mod tests {
    use arrow_array::Int32Array;
    use iceberg::TableCreation;
    use iceberg::spec::{NullOrder, SortDirection, SortField, SortOrder, TableMetadataBuilder};
    use serde_json::{Value, json};

    use super::*;

    fn primitive(name: &str, spelling: &str) -> NestedFieldRef {
        let field_type = parse_type(spelling).unwrap();
        NestedField::optional(0, name, field_type).into()
    }

    /// The same fields with ids of their own, which a table then replaces.
    fn schema(fields: &[NestedFieldRef]) -> Schema {
        let mut last = 0;
        let fields = fields.iter().map(|f| numbered(f, &mut last));
        Schema::builder().with_fields(fields).build().unwrap()
    }

    /// A table with columns of every shape, partitioned by `code` and sorted by `price`.
    fn table(version: FormatVersion, properties: &[(&str, &str)]) -> TableMetadata {
        let within = |name: &str, field_type: Type| NestedField::optional(0, name, field_type);
        let lat_lon = StructType::new(vec![primitive("lat", "double"), primitive("lon", "double")]);
        let element = NestedField::list_element(0, Type::Primitive(PrimitiveType::Int), false);
        let key = NestedField::map_key_element(0, Type::Primitive(PrimitiveType::String));
        let points = StructType::new(vec![primitive("n", "int"), primitive("best", "float")]);
        let value = NestedField::map_value_element(0, Type::Struct(points), false);
        let columns = schema(&[
            NestedField::required(0, "id", Type::Primitive(PrimitiveType::Int)).into(),
            NestedField::required(0, "code", Type::Primitive(PrimitiveType::Int)).into(),
            primitive("price", "float"),
            primitive("amount", "decimal(9, 2)"),
            within("place", Type::Struct(lat_lon)).into(),
            within("tags", Type::List(ListType::new(element.into()))).into(),
            within("scores", Type::Map(MapType::new(key.into(), value.into()))).into(),
            Arc::new(
                primitive("note", "string")
                    .as_ref()
                    .clone()
                    .with_doc("free text"),
            ),
            primitive("Petal.Width", "double"),
        ]);
        let by = |name: &str| columns.field_id_by_name(name).unwrap();
        let spec: UnboundPartitionSpec = serde_json::from_value(json!({ "fields": [
            { "source-id": by("code"), "name": "code", "transform": "identity" }
        ]}))
        .unwrap();
        let mut order = SortOrder::builder();
        order.with_sort_field(
            SortField::builder()
                .source_id(by("price"))
                .direction(SortDirection::Ascending)
                .null_order(NullOrder::First)
                .transform(Transform::Identity)
                .build(),
        );
        let creation = TableCreation::builder()
            .name("t".to_string())
            .location("/wh/db/t".to_string())
            .schema(columns.clone())
            .partition_spec(spec)
            .sort_order(order.build_unbound().unwrap())
            .properties(
                properties
                    .iter()
                    .map(|(k, v)| (k.to_string(), v.to_string())),
            )
            .format_version(version)
            .build();
        let builder = TableMetadataBuilder::from_table_creation(creation).unwrap();
        builder.build().unwrap().metadata
    }

    fn applied(table: &TableMetadata, mut commit: ActionCommit) -> TableMetadata {
        for requirement in commit.take_requirements() {
            requirement.check(Some(table)).unwrap();
        }
        let updates = commit.take_updates().into_iter();
        updates
            .fold(table.clone().into_builder(None), |b, u| u.apply(b).unwrap())
            .build()
            .unwrap()
            .metadata
    }

    /// The table after a change of its columns, or what is wrong with that change.
    fn change(
        table: &TableMetadata,
        add: &[NestedFieldRef],
        changes: Value,
    ) -> Result<TableMetadata, String> {
        with_default(table, add, changes, None)
    }

    /// The same with a default for a column, as a number or as none.
    fn with_default(
        table: &TableMetadata,
        add: &[NestedFieldRef],
        changes: Value,
        default: Option<(&str, Option<i32>)>,
    ) -> Result<TableMetadata, String> {
        let mut changes: ColumnChanges = serde_json::from_value(changes).unwrap();
        changes.defaults = default.map(|(name, value)| {
            let value: ArrayRef = Arc::new(Int32Array::from(vec![value]));
            RecordBatch::try_from_iter_with_nullable([(name, value, true)]).unwrap()
        });
        match evolve_schema(table, add, &changes) {
            Ok(Some(evolved)) => {
                let new = applied(table, evolved.commit);
                assert_eq!(
                    new.current_schema().as_struct(),
                    evolved.schema.as_struct(),
                    "what the caller is told is what the table has"
                );
                Ok(new)
            }
            Ok(None) => Ok(table.clone()),
            Err(e) => Err(e.to_string()),
        }
    }

    fn columns(table: &TableMetadata) -> String {
        type_label(&Type::Struct(table.current_schema().as_struct().clone()))
    }

    fn id(table: &TableMetadata, name: &str) -> i32 {
        let id = table.current_schema().field_id_by_name(name);
        id.unwrap_or_else(|| panic!("no column {name}"))
    }

    const V2: FormatVersion = FormatVersion::V2;
    const V3: FormatVersion = FormatVersion::V3;

    #[test]
    fn columns_change_in_every_way_at_once() {
        let old = table(V2, &[]);
        let new = change(
            &old,
            &[primitive("extra", "int"), primitive("note", "date")],
            json!({
                "drop": ["amount", "note", "place.lat"],
                "rename": [["id", "price"], ["price", "id"], ["place.lon", "place.x"],
                           ["Petal.Width", "Petal.Length"]],
                "types": [["price", "long"], ["id", "double"], ["tags.element", "long"],
                          ["scores.value.best", "double"], ["extra", "long"]],
                "doc": [["note", "a day"], ["scores.value.n", "how often"], ["id", null]],
                "optional": ["code"],
                "identifier": ["price"],
                "move": [["note", "first", null], ["price", "after", "note"], ["id", "last", null],
                         ["scores.value.best", "before", "n"], ["tags", "before", "code"]],
            }),
        )
        .unwrap();
        assert_eq!(
            columns(&new),
            "struct<note: date, price: long, tags: list<long>, code: int, place: struct<x: \
             double>, scores: map<string, struct<best: double, n: int>>, Petal.Length: double, \
             extra: long, id: double>"
        );
        // It is the same column under another name, and a new one has a new number.
        assert_eq!(id(&new, "price"), id(&old, "id"));
        assert_eq!(id(&new, "id"), id(&old, "price"));
        assert_eq!(id(&new, "place.x"), id(&old, "place.lon"));
        assert_eq!(id(&new, "extra"), old.last_column_id() + 1);
        assert_eq!(id(&new, "note"), old.last_column_id() + 2);
        let schema = new.current_schema();
        let field = |name: &str| schema.field_by_name(name).unwrap();
        assert!(field("price").required && !field("code").required);
        assert_eq!(field("note").doc.as_deref(), Some("a day"));
        assert_eq!(field("scores.value.n").doc.as_deref(), Some("how often"));
        assert_eq!(
            schema.identifier_field_ids().collect::<Vec<_>>(),
            [id(&new, "price")]
        );
    }

    #[test]
    fn what_old_rows_have_stays_when_the_default_changes() {
        let defaults = |table: &TableMetadata| {
            let field = table.current_schema().field_by_name("n").unwrap();
            (field.initial_default.clone(), field.write_default.clone())
        };
        let (old, n) = (table(V3, &[]), [primitive("n", "int")]);
        let none = json!({});
        let new = with_default(&old, &n, none.clone(), Some(("n", Some(7)))).unwrap();
        assert_eq!(
            defaults(&new),
            (Some(Literal::int(7)), Some(Literal::int(7)))
        );

        // Both go with the column to a wider type.
        let wider = json!({ "types": [["n", "long"]] });
        let new = with_default(&new, &[], wider, Some(("n", Some(8)))).unwrap();
        let (seven, eight) = (Literal::long(7), Literal::long(8));
        assert_eq!(defaults(&new), (Some(seven.clone()), Some(eight)));
        let same = with_default(&new, &[], none.clone(), Some(("n", Some(8)))).unwrap();
        assert_eq!(same.current_schema_id(), new.current_schema_id());
        let gone = with_default(&new, &[], none.clone(), Some(("n", None))).unwrap();
        assert_eq!(defaults(&gone), (Some(seven), None));
        // A column that was there has nothing else for its old rows than what they have.
        let late = with_default(&old, &[], none.clone(), Some(("id", Some(1)))).unwrap();
        let id = late.current_schema().field_by_name("id").unwrap();
        assert_eq!((id.initial_default.clone(), id.required), (None, true));

        for (table, column, says) in [
            (&table(V2, &[]), "id", "from format version 3 on"),
            (&old, "place", "only a column of plain values"),
            (&old, "place.lat", "a field inside a column not yet"),
            (&old, "nope", "nope"),
        ] {
            let error =
                with_default(table, &[], none.clone(), Some((column, Some(1)))).unwrap_err();
            assert!(error.contains(says), "{error}");
        }
    }

    #[test]
    fn a_column_without_a_type_can_get_any() {
        let old = change(&table(V3, &[]), &[primitive("u", "unknown")], json!({})).unwrap();
        for spelling in ["string", "timestamp_ns", "variant", "decimal(38, 5)"] {
            let new = change(&old, &[], json!({ "types": [["u", spelling]] })).unwrap();
            let field = new.current_schema().field_by_name("u").unwrap();
            assert_eq!(field.field_type.as_ref(), &parse_type(spelling).unwrap());
            assert_eq!(field.id, id(&old, "u"));
        }
        let error = change(&old, &[], json!({ "types": [["note", "unknown"]] })).unwrap_err();
        assert!(error.contains("note"), "{error}");
        let error = change(
            &table(V2, &[]),
            &[],
            json!({ "types": [["note", "variant"]] }),
        );
        assert!(error.unwrap_err().contains("note"));
    }

    #[test]
    fn a_partition_field_keeps_its_name_when_its_column_gets_another() {
        let old = table(V2, &[]);
        let new = change(&old, &[], json!({ "rename": [["code", "region"]] })).unwrap();
        assert_eq!(partitions(&new), ["1000 code identity(region)"]);
    }

    #[test]
    fn columns_are_added_inside_a_struct_wherever_it_is() {
        let old = table(V2, &[]);
        for (parent, whole) in [
            ("place", "place.z"),
            ("scores", "scores.value.z"),
            ("scores.value", "scores.value.z"),
        ] {
            let changes = json!({
                "parent": parent, "move": [[whole, "first", null]], "doc": [[whole, "new"]]
            });
            let new = change(&old, &[primitive("z", "int")], changes).unwrap();
            assert_eq!(id(&new, whole), old.last_column_id() + 1);
            assert_eq!(new.current_schema().as_struct().fields().len(), 9);
            let (holder, _) = whole.rsplit_once('.').unwrap();
            let holder = new.current_schema().field_by_name(holder).unwrap();
            assert_eq!(inside(holder)[0].name, "z");
        }
        // What a new column holds has numbers of its own as well.
        let nested = StructType::new(vec![primitive("a", "int"), primitive("b", "int")]);
        let nested = NestedField::optional(0, "nested", Type::Struct(nested)).into();
        let new = change(&old, &[nested, primitive("z", "int")], json!({})).unwrap();
        let last = old.last_column_id();
        let ids = ["nested", "nested.a", "nested.b", "z"].map(|name| id(&new, name) - last);
        assert_eq!(ids, [1, 2, 3, 4]);
        assert_eq!(new.last_column_id(), last + 4);
    }

    #[test]
    fn a_change_that_changes_nothing_is_none() {
        let old = table(V2, &[]);
        for changes in [
            json!({}),
            json!({ "types": [["id", "int"], ["amount", "decimal(9, 2)"]] }),
            json!({ "doc": [["note", "free text"], ["id", null]] }),
            json!({ "optional": ["price"], "identifier": [] }),
            json!({ "move": [["id", "first", null], ["Petal.Width", "last", null]] }),
            json!({ "rename": [["id", "id"]] }),
        ] {
            let parsed = serde_json::from_value(changes.clone()).unwrap();
            let evolved = evolve_schema(&old, &[], &parsed).unwrap();
            assert!(evolved.is_none(), "{changes}");
        }
    }

    #[test]
    fn columns_that_come_with_rows_join_the_table_as_it_is_by_then() {
        let opened = table(V2, &[]);
        let schema = opened.current_schema();
        let last = opened.last_column_id();
        let new = [primitive("x", "int"), primitive("y", "string")];
        let ids = |schema: &Schema| ["x", "y"].map(|name| schema.field_id_by_name(name));
        let conflicts = |result: RResult<_>| matches!(result, Err(e) if e.kind() == Kind::Conflict && e.to_string().contains("changed the table's columns"));

        let written = with_new_columns(schema, &new, &opened).unwrap();
        assert_eq!(ids(&written), [Some(last + 1), Some(last + 2)]);
        let commit = join(&opened, &new, &written).unwrap().unwrap();
        let theirs = applied(&opened, commit);
        assert_eq!(ids(theirs.current_schema()), ids(&written));

        // Somebody has added the same columns since, or one of them.
        assert!(join(&theirs, &new, &written).unwrap().is_none());
        let half = change(&opened, &new[..1], json!({})).unwrap();
        let half = applied(&half, join(&half, &new, &written).unwrap().unwrap());
        assert_eq!(ids(half.current_schema()), ids(&written));

        // One of another type, or another column, which has the number.
        for other in [primitive("x", "string"), primitive("z", "int")] {
            let theirs = change(&opened, &[other], json!({})).unwrap();
            assert!(conflicts(join(&theirs, &new, &written).map(|_| ())));
            // Seen before the rows are written, it is taken as it is, and what the data
            // does not have is left out.
            let written = with_new_columns(schema, &new, &theirs).unwrap();
            assert!(written.field_by_name("z").is_none());
            assert_eq!(
                written.as_struct().fields().len(),
                schema.as_struct().fields().len() + 2
            );
            let commit = join(&theirs, &new, &written).unwrap().unwrap();
            assert_eq!(
                ids(applied(&theirs, commit).current_schema()),
                ids(&written)
            );
        }

        // The rows have a column that is called x by now, and another one of that name.
        let theirs = change(&opened, &[], json!({ "rename": [["note", "x"]] })).unwrap();
        assert!(conflicts(
            with_new_columns(schema, &new, &theirs).map(|_| ())
        ));
        assert!(conflicts(join(&theirs, &new, &written).map(|_| ())));
    }

    #[test]
    fn a_catalog_is_told_what_the_change_was_worked_out_from() {
        let old = table(V2, &[]);
        let requirements = |add: &[NestedFieldRef], changes: Value| {
            let changes = serde_json::from_value(changes).unwrap();
            let evolved = evolve_schema(&old, add, &changes).unwrap().unwrap();
            let mut commit = evolved.commit;
            commit.take_requirements()
        };
        let current = TableRequirement::CurrentSchemaIdMatch {
            current_schema_id: 0,
        };
        let last = TableRequirement::LastAssignedFieldIdMatch {
            last_assigned_field_id: old.last_column_id(),
        };
        assert_eq!(
            requirements(&[], json!({ "drop": ["note"] })),
            std::slice::from_ref(&current)
        );
        assert_eq!(
            requirements(&[primitive("z", "int")], json!({})),
            [current, last]
        );
    }

    #[test]
    fn what_iceberg_does_not_allow_is_refused_with_what_to_do() {
        let old = table(V2, &[]);
        for (changes, said) in [
            (json!({ "drop": ["nope"] }), "no such column"),
            (json!({ "drop": ["place.z"] }), "Its fields are: lat, lon"),
            (json!({ "drop": ["scores.z"] }), "Its fields are: n, best"),
            (json!({ "drop": ["note.z"] }), "Its type is string"),
            (json!({ "drop": ["tags.element"] }), "nothing without it"),
            (
                json!({ "drop": ["place.lat", "place.lon"] }),
                "no column left",
            ),
            (
                json!({ "drop": ["code"] }),
                "icebergr_update_partitions(tbl, drop = \"code\")",
            ),
            (json!({ "drop": ["price"] }), "icebergr_update_sort_order()"),
            (json!({ "rename": [["scores.key", "k"]] }), "keys of a map"),
            (
                json!({ "rename": [["scores.value", "v"]] }),
                "name that Iceberg gives it",
            ),
            (
                json!({ "rename": [["note", "_pos"]] }),
                "keeps that name for metadata",
            ),
            (
                json!({ "rename": [["note", "id"]] }),
                "there is a column of that name",
            ),
            (
                json!({ "rename": [["place.lat", "lon"]] }),
                "there is a column of that name",
            ),
            (json!({ "rename": [["note", "a"], ["note", "b"]] }), "twice"),
            (
                json!({ "rename": [["note", "a"]], "drop": ["note"] }),
                "and drop it",
            ),
            (
                json!({ "rename": [["code", "c"], ["id", "code"]] }),
                "a partition field of \"c\"",
            ),
            (json!({ "types": [["note", "int"]] }), "from string to int"),
            (json!({ "types": [["id", "double"]] }), "from int to double"),
            (
                json!({ "types": [["amount", "decimal(12, 3)"]] }),
                "from decimal(9, 2)",
            ),
            (
                json!({ "types": [["amount", "decimal(8, 2)"]] }),
                "with more digits",
            ),
            (
                json!({ "types": [["place", "long"]] }),
                "as in \"place.lon\"",
            ),
            (
                json!({ "types": [["scores.key", "long"]] }),
                "keys of a map",
            ),
            (
                json!({ "doc": [["tags.element", "x"]] }),
                "Document the column",
            ),
            (
                json!({ "doc": [["note", "x"]], "drop": ["note"] }),
                "the same call drops it",
            ),
            (
                json!({ "doc": [["note", "x"]], "rename": [["note", "b"]] }),
                "Call it \"b\" there",
            ),
            (
                json!({ "optional": ["nope"] }),
                "allow missing values in \"nope\"",
            ),
            (json!({ "identifier": ["note"] }), "it is optional"),
            (json!({ "identifier": ["place"] }), "it is optional"),
            (json!({ "identifier": ["tags.element"] }), "it is optional"),
            (
                json!({ "move": [["note", "after", "note"]] }),
                "only among the others",
            ),
            (
                json!({ "move": [["note", "after", "place.lat"]] }),
                "only among the others",
            ),
            (
                json!({ "move": [["scores.value", "first", null]] }),
                "has it where it is",
            ),
        ] {
            let error = change(&old, &[], changes.clone()).unwrap_err();
            assert!(error.contains(said), "{changes}: {error}");
        }
        for (parent, name, said) in [
            (None, "id", "the table already has \"id\""),
            (None, "_file", "keeps that name for metadata"),
            (None, "code", "the table already has \"code\""),
            (Some("place"), "lat", "\"place\" already has \"lat\""),
            (Some("note"), "z", "only a struct has columns"),
            (Some("tags"), "z", "its type is list<int>"),
            (Some("nope"), "z", "no such column"),
        ] {
            let changes = json!({ "parent": parent });
            let error = change(&old, &[primitive(name, "int")], changes).unwrap_err();
            assert!(error.contains(said), "{parent:?}, {name}: {error}");
        }
        // Inside a struct the name is free.
        change(
            &old,
            &[primitive("_file", "int")],
            json!({ "parent": "place" }),
        )
        .unwrap();
        let required = NestedField::required(0, "z", Type::Primitive(PrimitiveType::Int)).into();
        let error = change(&old, &[required], json!({})).unwrap_err();
        assert!(
            error.contains("the rows that are in the table have no value"),
            "{error}"
        );
    }

    #[test]
    fn what_identifies_a_row_stays_unless_it_is_said() {
        let old = change(
            &table(V2, &[]),
            &[],
            json!({ "identifier": ["id", "code"] }),
        )
        .unwrap();
        for changes in [json!({ "drop": ["id"] }), json!({ "optional": ["id"] })] {
            let error = change(&old, &[], changes.clone()).unwrap_err();
            assert!(error.contains("identifies the table's rows"), "{error}");
            let mut changes = changes;
            changes["identifier"] = json!(["code"]);
            let new = change(&old, &[], changes).unwrap();
            let identifier: Vec<i32> = new.current_schema().identifier_field_ids().collect();
            assert_eq!(identifier, [id(&old, "code")]);
        }
        let renamed = change(&old, &[], json!({ "rename": [["id", "key"]] })).unwrap();
        assert_eq!(renamed.current_schema().identifier_field_ids().count(), 2);
        let none = change(&old, &[], json!({ "identifier": [] })).unwrap();
        assert_eq!(none.current_schema().identifier_field_ids().count(), 0);
    }

    #[test]
    fn settings_of_a_column_follow_its_name() {
        let old = table(
            V2,
            &[
                ("write.metadata.metrics.column.note", "counts"),
                ("write.metadata.metrics.column.place.lat", "full"),
                ("write.metadata.metrics.column.price", "none"),
                ("write.parquet.bloom-filter-enabled.column.id", "true"),
                (
                    "write.parquet.bloom-filter-enabled.column.elsewhere",
                    "true",
                ),
                ("write.metadata.metrics.default", "full"),
            ],
        );
        let changes = json!({
            "drop": ["note"],
            "rename": [["id", "price"], ["price", "id"], ["place", "spot"]],
        });
        let new = change(&old, &[], changes).unwrap();
        let mut set: Vec<String> = new
            .properties()
            .iter()
            .map(|(k, v)| format!("{k}={v}"))
            .collect();
        set.sort();
        assert_eq!(
            set,
            [
                "write.metadata.metrics.column.id=none",
                "write.metadata.metrics.column.spot.lat=full",
                "write.metadata.metrics.default=full",
                "write.parquet.bloom-filter-enabled.column.elsewhere=true",
                "write.parquet.bloom-filter-enabled.column.price=true",
            ]
        );
    }

    #[test]
    fn a_name_mapping_keeps_the_names_that_files_have() {
        let plain = table(V2, &[]);
        let fields = plain.current_schema().as_struct().fields();
        let mapping = NameMapping::new(fields.iter().map(mapped).collect());
        let mapping = serde_json::to_string(&mapping).unwrap();
        let old = table(V2, &[(NAME_MAPPING, &mapping)]);
        let names = |table: &TableMetadata, id: i32| -> Vec<String> {
            fn find(fields: &[&MappedField], id: i32) -> Option<Vec<String>> {
                fields.iter().find_map(|f| {
                    if f.field_id() == Some(id) {
                        return Some(f.names().to_vec());
                    }
                    let within: Vec<&MappedField> = f.fields().iter().map(Arc::as_ref).collect();
                    find(&within, id)
                })
            }
            let mapping: NameMapping = table.properties()[NAME_MAPPING].parse().unwrap();
            let fields: Vec<&MappedField> = mapping.fields().iter().collect();
            find(&fields, id).unwrap_or_default()
        };
        let nested = StructType::new(vec![primitive("a", "int")]);
        let nested = NestedField::optional(0, "nested", Type::Struct(nested)).into();
        let changes = json!({
            "drop": ["note"], "rename": [["price", "cost"], ["place.lat", "place.y"]]
        });
        let new = change(&old, &[nested], changes).unwrap();
        assert_eq!(names(&new, id(&old, "price")), ["price", "cost"]);
        assert_eq!(names(&new, id(&old, "place.lat")), ["lat", "y"]);
        assert_eq!(names(&new, id(&old, "note")), ["note"]);
        assert_eq!(names(&new, id(&new, "nested")), ["nested"]);
        assert_eq!(names(&new, id(&new, "nested.a")), ["a"]);
        // A name that files have for another column would read that one's values.
        for changes in [
            json!({ "rename": [["amount", "note"]] }),
            json!({ "rename": [["amount", "price"]] }),
        ] {
            let error = change(&new, &[], changes).unwrap_err();
            assert!(
                error.contains("Choose a name that was not in use"),
                "{error}"
            );
        }
        let error = change(&new, &[primitive("note", "int")], json!({})).unwrap_err();
        assert!(
            error.contains("Choose a name that was not in use"),
            "{error}"
        );
        // A change of something else leaves the mapping as it is.
        let same = change(&new, &[], json!({ "doc": [["id", "x"]] })).unwrap();
        assert_eq!(same.properties(), new.properties());
        // Its old name is free for the column itself.
        let back = change(&new, &[], json!({ "rename": [["cost", "price"]] })).unwrap();
        assert_eq!(names(&back, id(&old, "price")), ["price", "cost"]);
    }

    /// The table after a change of its partitioning.
    fn repartition(
        table: &TableMetadata,
        add: &[(&str, &str, &str)],
        drop: &[&str],
    ) -> Result<TableMetadata, String> {
        let add: Vec<Value> = add
            .iter()
            .map(|(source, transform, name)| {
                let (name, named) = match name.strip_prefix('!') {
                    Some(name) => (name, true),
                    None => (*name, false),
                };
                json!({ "source": source, "transform": transform, "name": name, "named": named })
            })
            .collect();
        let changes = serde_json::from_value(json!({ "add": add, "drop": drop })).unwrap();
        match evolve_partitions(table, &changes) {
            Ok(Some(commit)) => Ok(applied(table, commit)),
            Ok(None) => Ok(table.clone()),
            Err(e) => Err(e.to_string()),
        }
    }

    fn partitions(table: &TableMetadata) -> Vec<String> {
        let fields = table.default_partition_spec().fields().iter();
        fields
            .map(|f| {
                let source = table.current_schema().name_by_field_id(f.source_id);
                let source = source.unwrap_or("?");
                format!("{} {} {}({source})", f.field_id, f.name, f.transform)
            })
            .collect()
    }

    #[test]
    fn partition_fields_come_and_go() {
        let old = table(V2, &[]);
        let one = repartition(&old, &[("id", "bucket[4]", "id_bucket_4")], &["code"]).unwrap();
        assert_eq!(partitions(&one), ["1001 id_bucket_4 bucket[4](id)"]);
        // The same column in other buckets, and a field that is back has the number it had.
        let two = repartition(
            &one,
            &[
                ("id", "bucket[8]", "id_bucket_8"),
                ("code", "identity", "code"),
            ],
            &["id_bucket_4"],
        )
        .unwrap();
        assert_eq!(
            partitions(&two),
            ["1002 id_bucket_8 bucket[8](id)", "1000 code identity(code)"]
        );
        // With the name it had, unless it is given another.
        let named = repartition(&old, &[("id", "bucket[4]", "!mine")], &[]).unwrap();
        let without = repartition(&named, &[], &["mine"]).unwrap();
        let add = |name| repartition(&without, &[("id", "bucket[4]", name)], &[]).unwrap();
        assert_eq!(
            partitions(&add("id_bucket_4"))[1],
            "1001 mine bucket[4](id)"
        );
        assert_eq!(partitions(&add("!yours"))[1], "1001 yours bucket[4](id)");
        let none = repartition(&two, &[], &["code", "id_bucket_8"]).unwrap();
        assert!(none.default_partition_spec().is_unpartitioned());
        // Two in one call that swap, and no change at all.
        let same = repartition(&old, &[("code", "identity", "code")], &["code"]).unwrap();
        assert_eq!(same, old);
    }

    #[test]
    fn a_dropped_partition_field_stays_in_format_version_1() {
        let old = table(FormatVersion::V1, &[]);
        let one = repartition(&old, &[("id", "bucket[4]", "id_bucket_4")], &["code"]).unwrap();
        assert_eq!(
            partitions(&one),
            ["1000 code void(code)", "1001 id_bucket_4 bucket[4](id)"]
        );
        let two = repartition(&one, &[("code", "identity", "code")], &[]).unwrap();
        assert_eq!(
            partitions(&two),
            [
                "1000 code_1000 void(code)",
                "1001 id_bucket_4 bucket[4](id)",
                "1002 code identity(code)"
            ]
        );
        // After an upgrade it gets its value back, or makes way for another of its name.
        let builder = one.clone().into_builder(None);
        let upgraded = builder.upgrade_format_version(V2).unwrap();
        let upgraded = upgraded.build().unwrap().metadata;
        let back = repartition(&upgraded, &[("code", "identity", "code")], &[]).unwrap();
        assert_eq!(
            partitions(&back),
            ["1000 code identity(code)", "1001 id_bucket_4 bucket[4](id)"]
        );
        let other = repartition(&upgraded, &[("code", "truncate[2]", "!code")], &[]).unwrap();
        assert_eq!(
            partitions(&other),
            [
                "1000 code_1000 void(code)",
                "1001 id_bucket_4 bucket[4](id)",
                "1002 code truncate[2](code)"
            ]
        );
        let gone = repartition(&upgraded, &[], &["code"]).unwrap();
        assert_eq!(partitions(&gone), ["1001 id_bucket_4 bucket[4](id)"]);
        // It is not there to be dropped again.
        let error = repartition(&one, &[], &["code"]).unwrap_err();
        assert!(
            error.contains("Its partition fields are: id_bucket_4"),
            "{error}"
        );
        let none = repartition(&one, &[], &["id_bucket_4"]).unwrap();
        let error = repartition(&none, &[], &["code"]).unwrap_err();
        assert!(error.contains("It is not partitioned"), "{error}");
        // Nor does it keep its column.
        let without = change(&none, &[], json!({ "drop": ["code"] })).unwrap();
        assert_eq!(
            partitions(&without),
            ["1000 code void(?)", "1001 id_bucket_4 void(id)"]
        );
        repartition(&without, &[("id", "identity", "id")], &[]).unwrap();
        // The metadata is what it was after a round through a file.
        let json = serde_json::to_string(&without).unwrap();
        assert_eq!(
            serde_json::from_str::<TableMetadata>(&json).unwrap(),
            without
        );
    }

    #[test]
    fn a_partitioning_that_cannot_be_is_refused() {
        let old = table(V2, &[]);
        let old = change(&old, &[primitive("at", "date")], json!({})).unwrap();
        for (add, drop, said) in [
            (vec![], vec!["nope"], "Its partition fields are: code"),
            (
                vec![("code", "identity", "code")],
                vec![],
                "already partitioned by code",
            ),
            (vec![("nope", "identity", "nope")], vec![], "no such column"),
            (
                vec![("note", "day", "note_day")],
                vec![],
                "does not apply to string columns",
            ),
            (
                vec![("id", "bucket[4]", "!note")],
                vec![],
                "the name of another column",
            ),
            (
                vec![("id", "bucket[4]", "!code")],
                vec![],
                "the name of another column",
            ),
            (
                vec![("at", "day", "!x"), ("at", "month", "!x")],
                vec![],
                "as in c(at_2 = \"month(at)\")",
            ),
        ] {
            let error = repartition(&old, &add, &drop).unwrap_err();
            assert!(error.contains(said), "{add:?}, {drop:?}: {error}");
        }
        // Two units of time of one column are redundant, and allowed later on.
        let both = [("at", "day", "at_day"), ("at", "month", "at_month")];
        let both = repartition(&old, &both, &["code"]).unwrap();
        assert_eq!(
            partitions(&both),
            ["1001 at_day day(at)", "1002 at_month month(at)"]
        );
    }

    #[test]
    fn a_column_that_partitions_can_go_once_it_does_not() {
        let old = table(V2, &[]);
        let free = repartition(&old, &[], &["code"]).unwrap();
        let new = change(&free, &[], json!({ "drop": ["code"] })).unwrap();
        assert!(new.current_schema().field_by_name("code").is_none());
        // The name is free again, since its source is gone.
        change(&new, &[primitive("code", "string")], json!({})).unwrap();
        // While the source is there, it is the name of its partition field.
        let renamed = change(&free, &[], json!({ "rename": [["code", "c"]] })).unwrap();
        let error = change(&renamed, &[primitive("code", "int")], json!({})).unwrap_err();
        assert!(error.contains("which the table has or had"), "{error}");
    }
}
