//! Taking in Parquet files that exist already, where they are.
//!
//! No row is read. What a table knows of a file is in the file's footer: which columns it has,
//! how many rows, and the smallest and largest value of each column. So the footer has to show
//! as well that every engine can read the file as a part of the table, and which partition its
//! rows are in. A file whose footer does not is refused.
//!
//! The files are somebody's data and not leftovers of this call. Whatever becomes of it, none
//! of them is deleted.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use arrow_schema::{DataType, Field, Fields, TimeUnit};
use extendr_api::prelude::*;
use futures::{StreamExt, TryStreamExt};
use iceberg::io::FileIO;
use iceberg::spec::geospatial::EdgeInterpolationAlgorithm as Edges;
use iceberg::spec::{
    DataFile, DataFileBuilder, Datum, GeographyType, GeometryType, ListType, Literal, MapType,
    MappedField, NameMapping, NestedField, NestedFieldRef, PartitionField, PrimitiveType, Schema,
    SchemaRef, Struct, StructType, TableMetadata, Transform, Type, VariantType,
};
use iceberg::table::Table;
use iceberg::transaction::{ActionCommit, ApplyTransactionAction, CustomAction};
use iceberg::transform::create_transform_function;
use iceberg::writer::file_writer::ParquetWriter;
use iceberg::{CommitErrorKind, ErrorKind, TableRequirement, TableUpdate};
use parquet::arrow::{PARQUET_FIELD_ID_META_KEY, parquet_to_arrow_schema};
use parquet::basic::{
    ConvertedType, EdgeInterpolationAlgorithm, LogicalType, Repetition, Type as PhysicalType,
};
use parquet::file::metadata::ParquetMetaData;
use parquet::schema::types::{ColumnDescPtr, ColumnDescriptor, Type as ParquetType};

use crate::check::footer;
use crate::commit::{commit, same_table, some_of};
use crate::errors::{Kind, RError, RResult, ctx, scrub};
use crate::evolve::{NAME_MAPPING, name_mapping_of, widens};
use crate::progress;
use crate::rewrite::{Scope, head};
use crate::runtime::block_on;
use crate::storage::{Backend, backend_for, is_gone, one_spelling};
use crate::table::{RTable, parse_json, type_label};
use crate::write::{Settings, check_writable};

/// How many footers are read at the same time.
const AT_ONCE: usize = 32;

/// How many files are looked at in one call of `block_on()`, whose time limit is then for these
/// and not for all of them, and before a file that does not fit is reported.
const PER_STEP: usize = 256;

/// What to do with a file that cannot be part of the table as it is.
const APPEND: &str = "icebergr_append() takes the rows of such a file, for example as \
                      arrow::read_parquet() returns them, and writes them as the table needs \
                      them.";

/// The value that Hive has in the name of a directory for rows without one.
const NO_VALUE: &str = "__HIVE_DEFAULT_PARTITION__";

/// Why a file cannot be part of the table, and what to do about it.
#[derive(Debug)]
struct Misfit {
    why: String,
    instead: String,
}

impl Misfit {
    fn new(why: impl Into<String>, instead: impl Into<String>) -> Self {
        Self {
            why: why.into(),
            instead: instead.into(),
        }
    }

    fn of(self, path: &str) -> RError {
        RError::new(format!("{path:?} cannot be added: {}", self.why)).with_line(self.instead)
    }
}

type Fits<T> = std::result::Result<T, Misfit>;

/// An error that no file should be able to cause.
fn internal(e: impl std::fmt::Display) -> Misfit {
    Misfit::new(scrub(e), APPEND)
}

/// The columns of a file.
struct InFile {
    /// Each with the id that it has in the table, and the name and type that it has in the file.
    fields: Vec<NestedFieldRef>,
    /// Whether the file says itself which id each has.
    numbered: bool,
}

/// A table that gets files, as the user's handle has it.
struct Target<'a> {
    table: &'a TableMetadata,
    /// The same without the settings that keep the table from knowing something of a file.
    knowing: Option<TableMetadata>,
    schema: &'a SchemaRef,
    /// The names that columns have in files that do not number them.
    names: NameMapping,
}

/// What a table gets to know of a file.
struct Found {
    file: DataFile,
    numbered: bool,
}

impl<'a> Target<'a> {
    fn new(table: &'a TableMetadata) -> RResult<Self> {
        let metrics = |key: &&String| key.starts_with("write.metadata.metrics.");
        let metrics: Vec<String> = table.properties().keys().filter(metrics).cloned().collect();
        let knowing = if metrics.is_empty() {
            None
        } else {
            let without = table.clone().into_builder(None).remove_properties(&metrics);
            let without = without
                .and_then(|without| without.build())
                .map_err(|e| ctx("internal error: could not leave out settings", e))?;
            Some(without.metadata)
        };
        Ok(Self {
            table,
            knowing,
            schema: table.current_schema(),
            names: name_mapping_of(table)?,
        })
    }

    /// What there is to know of the file at `path`, or `None` if it has no rows.
    async fn look(&self, io: &FileIO, path: &str) -> iceberg::Result<RResult<Option<Found>>> {
        let size = match io.new_input(path)?.metadata().await {
            Ok(found) => found.size,
            Err(_) if is_gone(io, path).await? => {
                let gone = RError::new(format!("there is no file {path:?}"));
                return Ok(Err(gone.with_kind(Kind::NotFound)));
            }
            Err(e) => return Err(e),
        };
        let footer = match footer(io, path, size).await? {
            Ok(footer) => footer,
            Err(e) => {
                let why = format!("it is not a Parquet file that can be read: {}", scrub(e));
                let instead = "Only Parquet files can be added.";
                return Ok(Err(Misfit::new(why, instead).of(path)));
            }
        };
        Ok(self
            .describe(path, size, footer)
            .map_err(|misfit| misfit.of(path)))
    }

    fn describe(&self, path: &str, size: u64, footer: ParquetMetaData) -> Fits<Option<Found>> {
        if footer.file_metadata().num_rows() == 0 {
            return Ok(None);
        }
        let encrypted =
            |c: &parquet::file::metadata::ColumnChunkMetaData| c.crypto_metadata().is_some();
        if footer
            .row_groups()
            .iter()
            .any(|group| group.columns().iter().any(encrypted))
        {
            return Err(Misfit::new(
                "it is encrypted",
                "icebergr reads and writes no encrypted files.",
            ));
        }
        let in_file = self.columns(footer.file_metadata().schema_descr())?;
        let given = self.given_by_directories(path, &in_file)?;
        self.check_missing(&in_file, &given)?;

        // Row groups start where their first column does. Not every writer has it right in the
        // field for that, and an engine that cuts a file there could miss one.
        let starts: Vec<i64> = footer
            .row_groups()
            .iter()
            .filter_map(|group| group.columns().first())
            .map(|column| column.byte_range().0 as i64)
            .collect();
        let starts = Some(starts).filter(|starts| starts.is_sorted_by(|a, b| a < b));

        let schema = Schema::builder().with_fields(in_file.fields.iter().cloned());
        let schema: SchemaRef = schema.build().map_err(internal)?.into();
        let footer = Arc::new(footer);
        let describe = |table: &TableMetadata| -> Fits<DataFileBuilder> {
            let mut file = ParquetWriter::describe_existing_file(
                table,
                schema.clone(),
                footer.clone(),
                self.spelled(path),
                size,
            )
            .map_err(internal)?;
            let found = file.build().map_err(internal)?;
            file.lower_bounds(self.widened(found.lower_bounds())?)
                .upper_bounds(self.widened(found.upper_bounds())?)
                .split_offsets(starts.clone());
            Ok(file)
        };
        let mut file = describe(self.table)?;
        let known = match &self.knowing {
            Some(table) => describe(table)?,
            None => file.clone(),
        };
        let known = known.build().map_err(internal)?;
        self.check_required(&known, &schema)?;
        file.partition(self.partition(&known, &schema, &given)?);
        Ok(Some(Found {
            file: file.build().map_err(internal)?,
            numbered: in_file.numbered,
        }))
    }

    /// The path as the table's own files have it: with a scheme if they do.
    fn spelled(&self, path: &str) -> String {
        let location = self.table.location();
        let is_plain =
            !path.starts_with("file:") && matches!(backend_for(path), Ok(Backend::Local));
        if !is_plain || !location.starts_with("file:") {
            return path.to_string();
        }
        let scheme = if location.starts_with("file://") {
            "file://"
        } else {
            "file:"
        };
        let slash = if path.starts_with('/') { "" } else { "/" };
        format!("{scheme}{slash}{path}")
    }

    /// Bounds in the types of the table, which may have widened them since.
    fn widened(&self, bounds: &HashMap<i32, Datum>) -> Fits<HashMap<i32, Datum>> {
        let widen = |(id, bound): (&i32, &Datum)| {
            let field = self.schema.field_by_id(*id);
            let ty = field.map(|field| field.field_type.as_ref());
            let bound = match ty {
                Some(ty) => bound.clone().to(ty).map_err(internal)?,
                None => bound.clone(),
            };
            Ok((*id, bound))
        };
        bounds.iter().map(widen).collect()
    }

    /// The columns of a file, each as the one of the table that it is.
    fn columns(&self, file: &parquet::schema::types::SchemaDescriptor) -> Fits<InFile> {
        if let Some(name) = repeats_outside_a_list(file.root_schema()) {
            return Err(Misfit::new(
                format!(
                    "its column {name:?} repeats and is not a list, which engines disagree about"
                ),
                APPEND,
            ));
        }
        // The types as Parquet has them, whatever the writer noted about its own. That is what
        // the other engines go by.
        let columns = parquet_to_arrow_schema(file, None)
            .map_err(|e| Misfit::new(format!("its columns cannot be read: {e}"), APPEND))?;
        let mut in_variants = HashMap::new();
        variants(file.root_schema(), 0, &mut in_variants);
        let mut walk = Walk {
            table: self.table,
            numbered: columns
                .fields()
                .iter()
                .any(|field| field_id(field).is_some()),
            leaves: file.columns(),
            next: 0,
            variants: in_variants,
        };
        let names: Vec<&MappedField> = self.names.fields().iter().collect();
        let of = self.schema.as_struct().fields();
        Ok(InFile {
            fields: walk.fields(columns.fields(), of, &names, None)?,
            numbered: walk.numbered,
        })
    }

    /// The columns whose value stands in the names of the directories that the file is in, as in
    /// `region=north/day=2026-12-01/part-0.parquet`, and not in the file.
    ///
    /// Readers take the value of such a column from the partition. So the table has to be
    /// partitioned by it.
    fn given_by_directories(
        &self,
        path: &str,
        in_file: &InFile,
    ) -> Fits<HashMap<i32, Option<Datum>>> {
        let mut given = HashMap::new();
        for (name, value) in directories(path) {
            let entry = self
                .names
                .fields()
                .iter()
                .find(|entry| entry.names().contains(&name));
            let id = entry.and_then(|entry| entry.field_id());
            let column = id.and_then(|id| self.schema.field_by_id(id));
            let Some(column) = column else {
                // The files of another Iceberg table have every column in them, and directories
                // that are named for something made of one, such as `at_day=2026-12-01`.
                if in_file.numbered {
                    continue;
                }
                return Err(Misfit::new(
                    format!(
                        "it is in a directory for one value of {name:?}, which is neither a column \
                         of the file nor of the table"
                    ),
                    format!(
                        "To have it in the table, add the column with icebergr_update_schema() and \
                         partition the table by it: icebergr_update_partitions(tbl, add = \
                         {name:?})."
                    ),
                ));
            };
            if in_file.fields.iter().any(|field| field.id == column.id) {
                continue;
            }
            let mut fields = self.table.default_partition_spec().fields().iter();
            if !fields.any(|f| f.source_id == column.id && f.transform == Transform::Identity) {
                return Err(Misfit::new(
                    format!(
                        "it has no column {name:?}, only a directory for one value of it, and the \
                         table is not partitioned by that column"
                    ),
                    format!(
                        "Then its rows would have no value there. To partition the table by it: \
                         tbl <- icebergr_update_partitions(tbl, add = {:?})",
                        column.name
                    ),
                ));
            }
            let value = match value.as_str() {
                NO_VALUE => None,
                value => Some(from_text(value, &column.field_type).ok_or_else(|| {
                    Misfit::new(
                        format!(
                            "the name of its directory has {value:?} for {name:?}, which is not \
                             {} that icebergr can read",
                            with_article(&type_label(&column.field_type))
                        ),
                        APPEND,
                    )
                })?),
            };
            given.insert(column.id, value);
        }
        Ok(given)
    }

    /// Refuse a file that lacks a column which may not be missing.
    fn check_missing(&self, in_file: &InFile, given: &HashMap<i32, Option<Datum>>) -> Fits<()> {
        for column in self.schema.as_struct().fields() {
            let is_there = in_file.fields.iter().any(|field| field.id == column.id)
                || matches!(given.get(&column.id), Some(Some(_)));
            if column.required && !is_there && column.initial_default.is_none() {
                return Err(Misfit::new(
                    format!(
                        "it has no column {:?}, and the table needs a value of it in every row",
                        column.name
                    ),
                    APPEND,
                ));
            }
        }
        Ok(())
    }

    /// Refuse a file that has, or could have, missing values where the table has none.
    fn check_required(&self, file: &DataFile, in_file: &Schema) -> Fits<()> {
        for column in in_file.as_struct().fields() {
            let of = self.schema.field_by_id(column.id);
            if column.required || !of.is_some_and(|of| of.required) {
                continue;
            }
            let has = match file.null_value_counts().get(&column.id) {
                Some(0) => continue,
                Some(_) => "has missing values",
                None => "does not say whether it has missing values",
            };
            return Err(Misfit::new(
                format!(
                    "it {has} in {:?}, and the table allows none there",
                    column.name
                ),
                "icebergr_update_schema() can allow them, with `optional`.",
            ));
        }
        Ok(())
    }

    /// The partition that every row of a file is in.
    fn partition(
        &self,
        file: &DataFile,
        in_file: &Schema,
        given: &HashMap<i32, Option<Datum>>,
    ) -> Fits<Struct> {
        let spec = self.table.default_partition_spec();
        let of = |field: &PartitionField| self.partition_value(field, file, in_file, given);
        spec.fields().iter().map(of).collect()
    }

    fn partition_value(
        &self,
        field: &PartitionField,
        file: &DataFile,
        in_file: &Schema,
        given: &HashMap<i32, Option<Datum>>,
    ) -> Fits<Option<Literal>> {
        let id = field.source_id;
        let name = self.schema.name_by_field_id(id).unwrap_or(&field.name);
        let doubt = |why: String| {
            Misfit::new(
                format!("every row of it has to be in the same partition of the table, and {why}"),
                "icebergr_append() takes the rows of such a file, for example as \
                 arrow::read_parquet() returns them, and puts each into its partition.",
            )
        };
        let (least, most) = match (given.get(&id), in_file.field_by_id(id)) {
            (_, _) if field.transform == Transform::Void => return Ok(None),
            (Some(None), _) | (None, None) => return Ok(None),
            (Some(Some(value)), _) => (value, value),
            (None, Some(column)) => {
                match file.null_value_counts().get(&id) {
                    Some(0) => {}
                    Some(nulls) if *nulls == file.record_count() => return Ok(None),
                    Some(_) => {
                        return Err(doubt(format!(
                            "some have a value in {name:?} and some do not"
                        )));
                    }
                    None if column.required && in_file.as_struct().field_by_id(id).is_some() => {}
                    None => {
                        let why = "it does not say whether values are missing in";
                        return Err(doubt(format!("{why} {name:?}")));
                    }
                }
                if matches!(
                    column.field_type.as_primitive_type(),
                    Some(PrimitiveType::Float | PrimitiveType::Double)
                ) {
                    return Err(doubt(format!(
                        "no file says whether it has NaN in {name:?}"
                    )));
                }
                match (file.lower_bounds().get(&id), file.upper_bounds().get(&id)) {
                    (Some(least), Some(most)) => (least, most),
                    _ => return Err(doubt(format!("it does not say which values {name:?} has"))),
                }
            }
        };
        let transform = create_transform_function(&field.transform).map_err(internal)?;
        let of = |value| transform.transform_literal(value).map_err(internal);
        let (first, last) = (of(least)?, of(most)?);
        // A transform that keeps the order has the same result for whatever lies between.
        if least != most && (!field.transform.preserves_order() || first != last) {
            return Err(doubt(format!(
                "its values of {name:?} are from {least} to {most}"
            )));
        }
        Ok(first.map(|value| Literal::Primitive(value.literal().clone())))
    }
}

/// `a` or `an` before the name of a type.
fn with_article(name: &str) -> String {
    let article = if name.starts_with(['a', 'e', 'i', 'o']) {
        "an"
    } else {
        "a"
    };
    format!("{article} {name}")
}

/// Goes through the columns of a file with those of the table.
struct Walk<'a> {
    table: &'a TableMetadata,
    numbered: bool,
    /// The columns that hold values, in the order in which the types have them.
    leaves: &'a [ColumnDescPtr],
    /// The one of them that comes next.
    next: usize,
    /// How many of them each variant consists of, by its first one.
    variants: HashMap<usize, usize>,
}

impl Walk<'_> {
    /// The columns of the file, or the fields of the struct `within`, each with the one in
    /// `table` that it is. `names` says which names files have for those.
    fn fields(
        &mut self,
        file: &Fields,
        table: &[NestedFieldRef],
        names: &[&MappedField],
        within: Option<&str>,
    ) -> Fits<Vec<NestedFieldRef>> {
        let mut same = Vec::with_capacity(file.len());
        let mut others = Vec::new();
        for field in file {
            match self.find(field, table, names, within)? {
                Some(of) => same.push((field, of)),
                None => others.push(format!("{:?}", join(within, field.name()))),
            }
        }
        if !others.is_empty() {
            return Err(Misfit::new(
                format!(
                    "it has {} that the table does not have: {}",
                    if others.len() == 1 {
                        "a column"
                    } else {
                        "columns"
                    },
                    others.join(", ")
                ),
                "icebergr_update_schema() adds a column to the table. To leave one out, append \
                 the rows without it.",
            ));
        }
        let mut seen = HashSet::new();
        if let Some((field, of)) = same.iter().find(|(_, of)| !seen.insert(of.id)) {
            return Err(Misfit::new(
                format!(
                    "two of its columns are {:?} in the table, and one of them is {:?}",
                    join(within, &of.name),
                    field.name()
                ),
                APPEND,
            ));
        }
        // For a whole column see `check_missing()`.
        let missing = |of: &&NestedFieldRef| {
            of.required && of.initial_default.is_none() && !seen.contains(&of.id)
        };
        if within.is_some()
            && let Some(missing) = table.iter().find(missing)
        {
            return Err(Misfit::new(
                format!(
                    "it has no {:?}, and the table needs a value of it",
                    join(within, &missing.name)
                ),
                APPEND,
            ));
        }
        same.into_iter()
            .map(|(field, of)| {
                let names = names.iter().find(|entry| entry.field_id() == Some(of.id));
                self.field(field, of, names.copied(), within, field.name())
            })
            .collect()
    }

    /// The field in `table` that one of the file is.
    fn find<'t>(
        &self,
        field: &Field,
        table: &'t [NestedFieldRef],
        names: &[&MappedField],
        within: Option<&str>,
    ) -> Fits<Option<&'t NestedFieldRef>> {
        if !self.numbered {
            let names = names.iter().find(|e| e.names().contains(field.name()));
            let id = names.and_then(|names| names.field_id());
            return Ok(table.iter().find(|of| Some(of.id) == id));
        }
        let misnumbered = || misnumbered(&join(within, field.name()));
        let id = field_id(field).ok_or_else(misnumbered)?;
        let of = table.iter().find(|of| of.id == id);
        // A writer that knows nothing of Iceberg may have counted the columns, and readers
        // believe the numbers.
        let namesake = table.iter().find(|of| of.name == *field.name());
        let agree = match (of, namesake) {
            (Some(of), Some(namesake)) => of.id == namesake.id,
            // It may have been renamed since.
            (Some(of), None) => self.table.schemas_iter().any(|schema| {
                let was = schema.field_by_id(of.id);
                was.is_some_and(|was| was.name == *field.name())
            }),
            (None, namesake) => namesake.is_none(),
        };
        if agree { Ok(of) } else { Err(misnumbered()) }
    }

    /// The field `of` of the table with the type that it has in the file, and with `name`.
    fn field(
        &mut self,
        field: &Field,
        of: &NestedField,
        names: Option<&MappedField>,
        within: Option<&str>,
        name: &str,
    ) -> Fits<NestedFieldRef> {
        let path = join(within, name);
        let inner: Vec<&MappedField> = names
            .map(|names| names.fields().iter().map(Arc::as_ref).collect())
            .unwrap_or_default();
        let ty =
            match (field.data_type(), of.field_type.as_ref()) {
                (DataType::Struct(parts), wanted) if self.is_variant(parts) => {
                    if !matches!(wanted, Type::Variant(_)) {
                        return Err(other_type(&path, "variant", wanted));
                    }
                    self.next += leaves_in(parts);
                    Type::Variant(VariantType)
                }
                (DataType::Struct(fields), Type::Struct(of)) => {
                    let fields = self.fields(fields, of.fields(), &inner, Some(&path))?;
                    Type::Struct(StructType::new(fields))
                }
                (DataType::List(element), Type::List(of)) => Type::List(ListType::new(
                    self.inner(element, &of.element_field, &inner, &path, "element")?,
                )),
                (DataType::Map(entries, _), Type::Map(of)) => {
                    let entries = match entries.data_type() {
                        DataType::Struct(fields) => &fields[..],
                        _ => &[],
                    };
                    let [key, value] = entries else {
                        return Err(internal("a map without keys and values"));
                    };
                    let key = self.inner(key, &of.key_field, &inner, &path, "key")?;
                    let value = self.inner(value, &of.value_field, &inner, &path, "value")?;
                    Type::Map(MapType::new(key, value))
                }
                (DataType::Struct(_), wanted) => return Err(other_type(&path, "struct", wanted)),
                (DataType::List(_), wanted) => return Err(other_type(&path, "list", wanted)),
                (DataType::Map(..), wanted) => return Err(other_type(&path, "map", wanted)),
                (found, wanted) => {
                    let column = self.leaves.get(self.next);
                    let column = column.ok_or_else(|| internal("a column without values"))?;
                    self.next += 1;
                    Type::Primitive(primitive(found, column, wanted, &path)?)
                }
            };
        // A footer counts the missing values of a column, and not those of what is in a list.
        if within.is_some() && of.required && field.is_nullable() {
            return Err(Misfit::new(
                format!("{path:?} can be missing in it, and the table allows that nowhere"),
                APPEND,
            ));
        }
        let field = NestedField::new(of.id, name, ty, !field.is_nullable());
        Ok(Arc::new(field))
    }

    /// Whether the struct of `parts`, which begins with the next column, is a variant. Parquet
    /// says so, and Arrow's types do not.
    fn is_variant(&self, parts: &Fields) -> bool {
        // What the variant is in may begin with the same column, and has more of them or lacks
        // this one.
        let is_its_own =
            |part: &Arc<Field>| part.name() == "metadata" && part.data_type() == &DataType::Binary;
        self.variants.get(&self.next) == Some(&leaves_in(parts)) && parts.iter().any(is_its_own)
    }

    /// The elements of a list, or the keys or values of a map. Which they are is clear from
    /// their place, whatever the file calls them.
    fn inner(
        &mut self,
        field: &Field,
        of: &NestedField,
        names: &[&MappedField],
        within: &str,
        name: &str,
    ) -> Fits<NestedFieldRef> {
        if self.numbered && field_id(field) != Some(of.id) {
            return Err(misnumbered(&join(Some(within), name)));
        }
        let names = names.iter().find(|entry| entry.field_id() == Some(of.id));
        self.field(field, of, names.copied(), Some(within), name)
    }
}

/// Finds the variants in a part of a file's schema whose first column is number `at`, and says
/// how many columns that part has. A variant has two, and more if some of what is in it was put
/// into columns of its own.
fn variants(of: &ParquetType, at: usize, found: &mut HashMap<usize, usize>) -> usize {
    if of.is_primitive() {
        return 1;
    }
    let mut columns = 0;
    for part in of.get_fields() {
        columns += variants(part, at + columns, found);
    }
    if let Some(LogicalType::Variant(_)) = of.get_basic_info().logical_type_ref() {
        found.insert(at, columns);
    }
    columns
}

/// How many columns hold the values of a struct.
fn leaves_in(parts: &Fields) -> usize {
    let mut leaves = 0;
    parts.filter_leaves(|_, _| {
        leaves += 1;
        false
    });
    leaves
}

fn join(within: Option<&str>, name: &str) -> String {
    match within {
        Some(within) => format!("{within}.{name}"),
        None => name.to_string(),
    }
}

fn field_id(field: &Field) -> Option<i32> {
    field
        .metadata()
        .get(PARQUET_FIELD_ID_META_KEY)?
        .parse()
        .ok()
}

fn misnumbered(name: &str) -> Misfit {
    Misfit::new(
        format!(
            "it numbers its columns, and {name:?} does not have the number that it has in the \
             table. Engines go by these numbers and would take one column for another"
        ),
        APPEND,
    )
}

fn other_type(path: &str, is: &str, wanted: &Type) -> Misfit {
    let instead = match wanted {
        Type::Primitive(PrimitiveType::Unknown) => {
            "A column of no known type has no values yet. icebergr_update_schema() gives it a \
             type, with `types`."
        }
        _ => APPEND,
    };
    Misfit::new(
        format!(
            "its column {path:?} is {is}, and the table's is {}",
            type_label(wanted)
        ),
        instead,
    )
}

/// The type of a column with places in it, if that is what `column` is. Without a word about
/// their coordinates or about what is between two points, Parquet means the same as Iceberg.
fn places(column: &ColumnDescriptor, path: &str) -> Fits<Option<PrimitiveType>> {
    let (crs, ty) = match column.logical_type_ref() {
        Some(LogicalType::Geometry(of)) => (
            &of.crs,
            GeometryType::new(of.crs.clone()).map(PrimitiveType::Geometry),
        ),
        Some(LogicalType::Geography(of)) => {
            let edges = match of.algorithm.unwrap_or_default() {
                EdgeInterpolationAlgorithm::SPHERICAL => Edges::Spherical,
                EdgeInterpolationAlgorithm::VINCENTY => Edges::Vincenty,
                EdgeInterpolationAlgorithm::THOMAS => Edges::Thomas,
                EdgeInterpolationAlgorithm::ANDOYER => Edges::Andoyer,
                EdgeInterpolationAlgorithm::KARNEY => Edges::Karney,
                other => {
                    return Err(Misfit::new(
                        format!(
                            "its column {path:?} has edges that icebergr does not know: {other}"
                        ),
                        APPEND,
                    ));
                }
            };
            (
                &of.crs,
                GeographyType::new(of.crs.clone(), edges).map(PrimitiveType::Geography),
            )
        }
        _ => return Ok(None),
    };
    // Some programs write all that is known about the coordinates there, as JSON.
    ty.map(Some).map_err(|_| {
        let crs = crs.as_deref().unwrap_or_default();
        let short: String = crs.chars().take(60).collect();
        let more = if short.len() < crs.len() { " ..." } else { "" };
        Misfit::new(
            format!(
                "its column {path:?} describes its coordinates in a way that no type of Iceberg \
                 can: {short}{more}"
            ),
            APPEND,
        )
    })
}

/// The type that a column has in the file, if the table's type `wanted` can hold it.
fn primitive(
    found: &DataType,
    column: &ColumnDescriptor,
    wanted: &Type,
    path: &str,
) -> Fits<PrimitiveType> {
    use PrimitiveType as P;
    let other_unit = |unit: &str| {
        Misfit::new(
            format!(
                "its column {path:?} has times in {unit}, and the table's are in {}",
                match wanted {
                    Type::Primitive(P::TimestampNs | P::TimestamptzNs) => "nanoseconds",
                    _ => "microseconds",
                }
            ),
            match wanted {
                Type::Primitive(P::Time) => APPEND,
                _ => {
                    "arrow::write_parquet() writes timestamps in microseconds with \
                     `coerce_timestamps = \"us\"`. icebergr_append() converts them when it takes \
                     the rows."
                }
            },
        )
    };
    let time = matches!(
        wanted,
        Type::Primitive(
            P::Time | P::Timestamp | P::Timestamptz | P::TimestampNs | P::TimestamptzNs
        )
    );
    let places = places(column, path)?;
    let is = match found {
        DataType::Binary if places.is_some() => places.unwrap_or(P::Binary),
        DataType::Boolean => P::Boolean,
        // The small unsigned ones all fit.
        DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::UInt8 | DataType::UInt16 => {
            P::Int
        }
        DataType::Int64 => P::Long,
        DataType::Float32 => P::Float,
        DataType::Float64 => P::Double,
        DataType::Decimal32(precision, scale)
        | DataType::Decimal64(precision, scale)
        | DataType::Decimal128(precision, scale)
            if *scale >= 0 =>
        {
            P::Decimal {
                precision: u32::from(*precision),
                scale: *scale as u32,
            }
        }
        DataType::Date32 => P::Date,
        DataType::Time64(TimeUnit::Microsecond) => P::Time,
        // An instant, as every engine reads it. It is the only type of that size.
        DataType::Timestamp(..) if column.physical_type() == PhysicalType::INT96 => P::Timestamptz,
        DataType::Timestamp(TimeUnit::Microsecond, None) => P::Timestamp,
        DataType::Timestamp(TimeUnit::Microsecond, Some(_)) => P::Timestamptz,
        DataType::Timestamp(TimeUnit::Nanosecond, None)
            if !matches!(wanted, Type::Primitive(P::Timestamp | P::Timestamptz)) =>
        {
            P::TimestampNs
        }
        DataType::Timestamp(TimeUnit::Nanosecond, Some(_))
            if !matches!(wanted, Type::Primitive(P::Timestamp | P::Timestamptz)) =>
        {
            P::TimestamptzNs
        }
        DataType::Timestamp(TimeUnit::Nanosecond, _) | DataType::Time64(TimeUnit::Nanosecond)
            if time =>
        {
            return Err(other_unit("nanoseconds"));
        }
        DataType::Timestamp(TimeUnit::Millisecond, _) | DataType::Time32(_) if time => {
            return Err(other_unit("milliseconds"));
        }
        DataType::Utf8 => P::String,
        DataType::Binary
            if column.logical_type_ref().is_none()
                && column.converted_type() == ConvertedType::NONE =>
        {
            P::Binary
        }
        DataType::FixedSizeBinary(16)
            if column.logical_type_ref() == Some(&LogicalType::Uuid)
                || matches!(wanted, Type::Primitive(P::Uuid)) =>
        {
            P::Uuid
        }
        DataType::FixedSizeBinary(n) => P::Fixed(*n as u64),
        DataType::UInt32 | DataType::UInt64 => {
            return Err(other_type(path, "an unsigned integer", wanted));
        }
        _ => {
            let is = match column.logical_type_ref() {
                Some(logical) => format!("{logical:?}"),
                None => format!("{found}"),
            };
            return Err(other_type(path, &is, wanted));
        }
    };
    match wanted {
        Type::Primitive(wanted) if is == *wanted || widens(&is, wanted) => Ok(is),
        _ => Err(other_type(path, &type_label(&Type::Primitive(is)), wanted)),
    }
}

/// A field that repeats and is not what a list or map consists of.
fn repeats_outside_a_list(group: &ParquetType) -> Option<&str> {
    let info = group.get_basic_info();
    let collection = matches!(
        info.converted_type(),
        ConvertedType::LIST | ConvertedType::MAP | ConvertedType::MAP_KEY_VALUE
    ) || matches!(
        info.logical_type_ref(),
        Some(LogicalType::List | LogicalType::Map)
    );
    group.get_fields().iter().find_map(|field| {
        let info = field.get_basic_info();
        if info.has_repetition() && info.repetition() == Repetition::REPEATED && !collection {
            return Some(field.name());
        }
        if field.is_group() {
            repeats_outside_a_list(field)
        } else {
            None
        }
    })
}

/// What the names of the directories right above a file say, as Hive has them: the name of a
/// column and the text of its value.
fn directories(path: &str) -> Vec<(String, String)> {
    let mut found: Vec<(String, String)> = path
        .rsplit('/')
        .skip(1)
        .map_while(|directory| {
            let (name, value) = directory.split_once('=')?;
            Some((decoded(name)?, decoded(value)?))
        })
        .take_while(|(name, _)| !name.is_empty())
        .collect();
    found.reverse();
    found
}

/// Text with the characters in it that stand there as `%` and two digits.
fn decoded(text: &str) -> Option<String> {
    let bytes = text.as_bytes();
    let digit = |at: usize| bytes.get(at).and_then(|b| char::from(*b).to_digit(16));
    let mut out = Vec::with_capacity(bytes.len());
    let mut at = 0;
    while at < bytes.len() {
        match (bytes[at], digit(at + 1), digit(at + 2)) {
            (b'%', Some(high), Some(low)) => {
                out.push((high * 16 + low) as u8);
                at += 3;
            }
            (byte, ..) => {
                out.push(byte);
                at += 1;
            }
        }
    }
    String::from_utf8(out).ok()
}

/// A value from the name of a directory, as Arrow, DuckDB and Spark write one there.
fn from_text(text: &str, ty: &Type) -> Option<Datum> {
    use PrimitiveType as P;
    Some(match ty.as_primitive_type()? {
        P::String => Datum::string(text),
        P::Int => Datum::int(text.parse::<i32>().ok()?),
        P::Long => Datum::long(text.parse::<i64>().ok()?),
        P::Float => Datum::float(text.parse::<f32>().ok()?),
        P::Double => Datum::double(text.parse::<f64>().ok()?),
        P::Date => Datum::date_from_str(text).ok()?,
        P::Boolean if text.eq_ignore_ascii_case("true") => Datum::bool(true),
        P::Boolean if text.eq_ignore_ascii_case("false") => Datum::bool(false),
        _ => return None,
    })
}

/// Those of the `files`, in one spelling each, that a table or its branch has already.
async fn there_already(
    table: &Table,
    branch: &Option<String>,
    files: &HashSet<String>,
) -> iceberg::Result<Vec<String>> {
    let there = Scope::everything(branch).files(table).await?;
    let mut there: Vec<String> = there
        .iter()
        .map(|file| one_spelling(file.data_file_path()))
        .filter(|path| files.contains(path))
        .collect();
    there.dedup();
    Ok(there)
}

/// Add Parquet files to the table without copying them.
#[extendr]
fn rs_table_add_files(
    tbl: ExternalPtr<RTable>,
    files: Vec<String>,
    settings: &str,
) -> RResult<List> {
    let what = "could not add the files";
    let settings: Settings = parse_json(settings, "settings")?;
    check_writable(&tbl, &settings, "add files to")?;
    let metadata = tbl.metadata();
    let is_local = |path: &str| backend_for(path).is_ok_and(|of| of == Backend::Local);
    if !is_local(metadata.location())
        && let Some(file) = files.iter().find(|file| is_local(file))
    {
        return Err(RError::new(format!(
            "{file:?} is on this computer, and the table is in {}. Nobody else could read it \
             there.",
            metadata.location()
        ))
        .with_line(
            "Copy the file to where the table can have it first, or append its rows with \
             icebergr_append().",
        ));
    }
    let mut seen = HashSet::new();
    let mut files = files;
    files.retain(|file| seen.insert(one_spelling(file)));

    // Ask before the work, and in each attempt to commit it.
    let now = same_table(&tbl, what)?;
    let target = Target::new(metadata)?;
    let base = Base {
        schema_id: metadata.current_schema_id(),
        names: target.names.clone(),
        branch: settings.branch.clone(),
        checked: head(now.metadata(), &settings.branch),
        files: seen,
    };
    base.holds_for(now.metadata()).map_err(|e| ctx(what, e))?;
    let there =
        block_on(there_already(&now, &base.branch, &base.files)).map_err(|e| ctx(what, e))?;
    if !there.is_empty() {
        let which = match there.len() {
            1 => "this file".to_string(),
            n => format!("{n} of these files"),
        };
        // As R has them: relative, or with the other slashes on Windows.
        let files = match is_local(&there[0]) {
            true => "normalizePath(files, \"/\")",
            false => "files",
        };
        return Err(RError::new(format!(
            "the table has {which} already: {}",
            some_of(&there)
        ))
        .with_line(format!(
            "Adding a file again would show its rows twice. To add only what is new: \
             setdiff({files}, icebergr_files(tbl)$file_path)"
        ))
        .with_kind(Kind::AlreadyExists));
    }

    let io = tbl.table.file_io();
    let mut added = Vec::with_capacity(files.len());
    let (mut empty, mut rows, mut by_name) = (0u64, 0u64, false);
    progress::will_look_at(files.len());
    for step in files.chunks(PER_STEP) {
        let looks = futures::stream::iter(step)
            .map(|path| target.look(io, path))
            .buffered(AT_ONCE)
            .inspect(|_| progress::looked_at());
        let looks: Vec<_> = block_on(looks.try_collect()).map_err(|e| ctx(what, e))?;
        for found in looks {
            match found? {
                None => empty += 1,
                Some(found) => {
                    rows += found.file.record_count();
                    by_name |= !found.numbered;
                    added.push(found.file);
                }
            }
        }
    }
    let count = |n: u64| Robj::from(n as f64);
    let report = |table: Robj, files: usize| {
        List::from_pairs([
            ("ptr", table),
            ("files", count(files as u64)),
            ("added", count(rows)),
            ("empty", count(empty)),
        ])
    };
    if added.is_empty() {
        return Ok(report(().into(), 0));
    }

    let n = added.len();
    let table = commit(&tbl, what, None, |tx| {
        let base = Arc::new(base);
        let names = target.names;
        let holds = CustomAction::with_table(move |now| {
            let (base, names) = (base.clone(), by_name.then(|| names.clone()));
            async move { base.changes(&now, names).await }
        });
        let tx = holds.apply(tx)?;
        let mut append = tx
            .overwrite()
            // Done above, for every way to spell a path.
            .with_check_duplicate(false)
            .add_data_files(added)
            .set_snapshot_properties(settings.properties);
        if let Some(branch) = settings.branch {
            append = append.to_branch(branch);
        }
        append.apply(tx)
    })?;
    Ok(report(table.into(), n))
}

/// What the files were found to fit.
struct Base {
    schema_id: i32,
    names: NameMapping,
    branch: Option<String>,
    /// The state of the table that none of the files is in.
    checked: Option<i64>,
    files: HashSet<String>,
}

impl Base {
    fn changed(what: impl std::fmt::Display) -> iceberg::Error {
        iceberg::Error::new(
            ErrorKind::Commit(CommitErrorKind::Conflict),
            format!(
                "{what} since the table was opened.\n\
                 icebergr_reload() has the table as it is now."
            ),
        )
    }

    fn holds_for(&self, now: &TableMetadata) -> iceberg::Result<()> {
        let names = name_mapping_of(now).map_err(RError::into_iceberg)?;
        if now.current_schema_id() != self.schema_id || names != self.names {
            return Err(Self::changed(
                "another writer has changed the table's columns",
            ));
        }
        Ok(())
    }

    /// What has to change in the table for the files besides the snapshot: `names`, if it has to
    /// say which column is which in files that do not.
    async fn changes(
        &self,
        now: &Table,
        names: Option<NameMapping>,
    ) -> iceberg::Result<ActionCommit> {
        let metadata = now.metadata();
        self.holds_for(metadata)?;
        if head(metadata, &self.branch) != self.checked {
            let there = there_already(now, &self.branch, &self.files).await?;
            if !there.is_empty() {
                return Err(Self::changed(format!(
                    "another writer has added {} to the table",
                    some_of(&there)
                )));
            }
        }
        let mut updates = Vec::new();
        if let Some(names) = names {
            let has = metadata.properties().get(NAME_MAPPING);
            let same = has.and_then(|json| json.parse::<NameMapping>().ok()) == Some(names.clone());
            if !same {
                let json = serde_json::to_string(&names).map_err(|e| {
                    iceberg::Error::new(ErrorKind::Unexpected, "could not write the name mapping")
                        .with_source(e)
                })?;
                updates.push(TableUpdate::SetProperties {
                    updates: HashMap::from([(NAME_MAPPING.to_string(), json)]),
                });
            }
        }
        let same_columns = TableRequirement::CurrentSchemaIdMatch {
            current_schema_id: self.schema_id,
        };
        Ok(ActionCommit::new(updates, vec![same_columns]))
    }
}

extendr_module! {
    mod add_files;
    fn rs_table_add_files;
}

#[cfg(test)]
mod tests {
    use parquet::schema::parser::parse_message_type;

    use super::*;

    #[test]
    fn only_the_directories_right_above_a_file_say_something_about_it() {
        let said = |path: &str| {
            let said = directories(path).into_iter();
            said.map(|(name, value)| format!("{name}: {value}"))
                .collect::<Vec<_>>()
                .join(", ")
        };
        assert_eq!(said("/wh/a=1/b=x/part-0.parquet"), "a: 1, b: x");
        assert_eq!(said("s3://bucket/run=7/export/a=1/part-0.parquet"), "a: 1");
        assert_eq!(said("/wh/a=1/b=2.parquet"), "a: 1");
        assert_eq!(said("/wh/a=/b=x=y/part-0.parquet"), "a: , b: x=y");
        assert_eq!(said("/wh/=1/part-0.parquet"), "");
        assert_eq!(said("a=1"), "");
        // Encoded, and what only looks as if it were.
        assert_eq!(said("/wh/a%20b=%2F%3d%C3%A9/f"), "a b: /=\u{e9}");
        assert_eq!(said("/wh/a=100%/b=%zz/c=%+1/f"), "a: 100%, b: %zz, c: %+1");
        // Not text.
        assert_eq!(said("/wh/a=%FF/f"), "");
    }

    #[test]
    fn the_name_of_a_directory_is_a_value_of_the_column() {
        let read = |text: &str, ty: PrimitiveType| from_text(text, &Type::Primitive(ty));
        assert_eq!(
            read("007", PrimitiveType::String),
            Some(Datum::string("007"))
        );
        assert_eq!(read("007", PrimitiveType::Int), Some(Datum::int(7)));
        assert_eq!(read("3000000000", PrimitiveType::Int), None);
        assert_eq!(
            read("3000000000", PrimitiveType::Long),
            Some(Datum::long(3_000_000_000i64))
        );
        assert_eq!(
            read("2026", PrimitiveType::Double),
            Some(Datum::double(2026.0))
        );
        assert_eq!(
            read("2026-12-01", PrimitiveType::Date),
            Some(Datum::date_from_str("2026-12-01").unwrap())
        );
        assert_eq!(read("12/01/2026", PrimitiveType::Date), None);
        assert_eq!(
            read("True", PrimitiveType::Boolean),
            Some(Datum::bool(true))
        );
        assert_eq!(read("1", PrimitiveType::Boolean), None);
        assert_eq!(read("x", PrimitiveType::Uuid), None);
    }

    #[test]
    fn what_repeats_is_a_list_or_a_map_only_if_it_says_so() {
        let found = |columns: &str| {
            let schema = parse_message_type(&format!("message m {{ {columns} }}")).unwrap();
            repeats_outside_a_list(&schema).map(str::to_string)
        };
        let list = "optional group l (LIST) { repeated group list { optional int32 element; } }";
        assert_eq!(found(list), None);
        assert_eq!(
            found("optional group l (LIST) { repeated int32 array; }"),
            None
        );
        let map = "repeated group key_value { required int32 key; optional int32 value; }";
        assert_eq!(found(&format!("optional group m (MAP) {{ {map} }}")), None);
        assert_eq!(found("repeated int32 n;").as_deref(), Some("n"));
        assert_eq!(
            found("optional group s { repeated group items { optional int32 n; } }").as_deref(),
            Some("items")
        );
        let inside = "repeated group list { optional group element { repeated int32 n; } }";
        assert_eq!(
            found(&format!("optional group l (LIST) {{ {inside} }}")).as_deref(),
            Some("n")
        );
    }
}
