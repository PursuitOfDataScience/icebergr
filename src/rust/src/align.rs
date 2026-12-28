//! Fitting data onto the table's schema, value by value.
//!
//! A data frame exported from R carries no Iceberg field ids, and the Parquet writer
//! needs them, so every column is rebuilt under the table's own Arrow field. Columns
//! are matched by name, at every depth, and cast where their types differ, which is
//! what lets a data frame land in a table that another engine made.
//!
//! A cast must not change a value without a word. Arrow's kernels report some of the
//! values that a type cannot hold, such as an integer that overflows, and quietly
//! alter others: 1.5 becomes 1 in an `int` column, 2 becomes TRUE in a `boolean` one,
//! a time of day is cut off in a `date` one. So the result of each cast is compared
//! with what went in, and the first value that did not come through is reported with
//! its column and row. `icebergr_append(cast = "lossy")` turns that comparison off.

use std::ops::Range;
use std::sync::Arc;

use arrow::compute::kernels::cmp::distinct;
use arrow_array::builder::FixedSizeBinaryBuilder;
use arrow_array::cast::AsArray;
use arrow_array::types::{Decimal128Type, Decimal256Type, Float64Type, Int64Type};
use arrow_array::{
    Array, ArrayRef, Float64Array, Int64Array, ListArray, MapArray, RecordBatch, StringArray,
    StructArray, new_null_array,
};
use arrow_cast::display::{ArrayFormatter, FormatOptions};
use arrow_cast::{CastOptions, cast, cast_with_options};
use arrow_schema::{ArrowError, DataType, Field, Schema as ArrowSchema, SchemaRef, TimeUnit};
use iceberg::arrow::{create_primitive_array_repeated, schema_to_arrow_schema};
use iceberg::spec::{Literal, NestedField, PrimitiveType, SchemaRef as IcebergSchemaRef, Type};

use crate::errors::{RError, RResult, ctx};
use crate::variant::{from_arrow, from_json};

/// Rebuilds batches under a table's schema.
pub struct Aligner {
    schema: IcebergSchemaRef,
    target: SchemaRef,
    /// Whether a value that the table's type cannot hold as it is may be altered.
    lossy: bool,
    /// Whether the data is a data frame, with R's own ways of saying `NA`.
    from_r: bool,
    /// The rows of the batches before this one, so that a message names a row of the
    /// data and not one of a batch.
    rows: usize,
}

/// A value that does not fit, or a column that cannot.
#[derive(Debug)]
struct Misfit {
    path: String,
    /// The row, in the array that was being looked at; an enclosing list turns it into
    /// a row of its own.
    row: Option<usize>,
    /// What is wrong, to follow the column's name.
    what: String,
    hint: String,
}

type Fitted<T> = std::result::Result<T, Misfit>;

const IN_UTF8: &str = "Convert it first, for example with iconv(x, \"latin1\", \"UTF-8\").";

const ROUND_FIRST: &str = "Round or convert the values first, or give `cast = \"lossy\"` to have \
     what does not fit cut off.";

/// The sorts of type that turn into one another.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    Bool,
    Int,
    Float,
    Decimal,
    Text,
    Bytes,
    Date,
    Time,
    Timestamp,
    Struct,
    List,
    Map,
    Other,
}

impl Kind {
    fn of(t: &DataType) -> Kind {
        match t {
            DataType::Boolean => Kind::Bool,
            t if t.is_integer() => Kind::Int,
            t if t.is_floating() => Kind::Float,
            DataType::Decimal32(..)
            | DataType::Decimal64(..)
            | DataType::Decimal128(..)
            | DataType::Decimal256(..) => Kind::Decimal,
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => Kind::Text,
            DataType::Binary
            | DataType::LargeBinary
            | DataType::BinaryView
            | DataType::FixedSizeBinary(_) => Kind::Bytes,
            DataType::Date32 | DataType::Date64 => Kind::Date,
            DataType::Time32(_) | DataType::Time64(_) => Kind::Time,
            DataType::Timestamp(..) => Kind::Timestamp,
            DataType::Struct(_) => Kind::Struct,
            DataType::List(_)
            | DataType::LargeList(_)
            | DataType::FixedSizeList(..)
            | DataType::ListView(_)
            | DataType::LargeListView(_) => Kind::List,
            DataType::Map(..) => Kind::Map,
            _ => Kind::Other,
        }
    }

    fn words(self, t: &DataType) -> String {
        match self {
            Kind::Bool => "TRUE and FALSE",
            Kind::Int => "whole numbers",
            Kind::Float => "numbers",
            Kind::Decimal => "decimal numbers",
            Kind::Text => "text",
            Kind::Bytes => "bytes",
            Kind::Date => "dates",
            Kind::Time => "times of day",
            Kind::Timestamp => "dates with a time",
            Kind::Struct => "a struct, which is a data frame in R",
            Kind::List => "lists",
            Kind::Map => "maps",
            Kind::Other => return format!("values of Arrow type {t}"),
        }
        .to_string()
    }

    fn how_to_make(self) -> &'static str {
        match self {
            Kind::Bool => "Convert it first, for example with as.logical().",
            Kind::Int => "Convert it first, for example with as.integer().",
            Kind::Float | Kind::Decimal => "Convert it first, for example with as.numeric().",
            Kind::Text => "Convert it first, for example with as.character().",
            Kind::Bytes => "In R, bytes are a list of raw vectors, or a blob::blob().",
            Kind::Date => "Convert it first, for example with as.Date().",
            Kind::Time => "Convert it first, for example with hms::as_hms().",
            Kind::Timestamp => "Convert it first, for example with as.POSIXct().",
            Kind::Struct => "In R, a struct is a column that is itself a data frame.",
            Kind::List => "In R, this is a list with one vector for each row.",
            Kind::Map => "In R, a map is a list of data frames with columns `key` and `value`.",
            Kind::Other => "See vignette(\"types\", package = \"icebergr\").",
        }
    }

    /// Whether a value of this kind says the same thing once it is of the other kind,
    /// if it can be of the other kind at all. A date and a number do not, whichever way
    /// round, though Arrow counts days since 1970 for either.
    fn becomes(self, to: Kind) -> bool {
        use Kind::*;
        let numbers = [Bool, Int, Float, Decimal];
        self == to
            || to == Text && !matches!(self, Struct | List | Map)
            || self == Text && !matches!(to, Struct | List | Map)
            || numbers.contains(&self) && numbers.contains(&to)
            || matches!((self, to), (Date, Timestamp) | (Timestamp, Date))
            || matches!(self, Other)
            || matches!(to, Other)
    }
}

fn hinted(said: String, hint: String) -> RError {
    let error = RError::new(said);
    if hint.is_empty() {
        error
    } else {
        error.with_line(hint)
    }
}

impl Aligner {
    pub fn new(schema: IcebergSchemaRef, lossy: bool, from_r: bool) -> RResult<Self> {
        let target = schema_to_arrow_schema(&schema)
            .map_err(|e| ctx("could not convert the table schema to Arrow", e))?;
        Ok(Self {
            schema,
            target: Arc::new(target),
            lossy,
            from_r,
            rows: 0,
        })
    }

    /// Check the incoming columns against the table before any batch is read.
    ///
    /// Every check that depends only on the names is made here, so a typo or a stale
    /// data frame is refused before a single file exists. `all` is whether the data needs
    /// every column of the table.
    pub fn check_columns(&self, incoming: &ArrowSchema, all: bool) -> RResult<()> {
        // Columns are looked up by name, and a name lookup finds the first of two
        // columns that share one: `data.frame(a = 1, a = 2, check.names = FALSE)`
        // appended the first `a` and dropped the second without a word.
        let repeated = repeated(incoming.fields().iter().map(|f| f.name().as_str()));
        if !repeated.is_empty() {
            return Err(RError::new(format!(
                "the data has more than one column named {}.\n\
                 Each column of the table has to be supplied exactly once.",
                quoted(&repeated)
            )));
        }

        // A column the table does not have is almost always a typo or a stale
        // data frame, and silently dropping it would lose data without a word.
        let mut unexpected: Vec<&str> = incoming
            .fields()
            .iter()
            .map(|f| f.name().as_str())
            .filter(|n| self.target.field_with_name(n).is_err())
            .collect();
        if !unexpected.is_empty() {
            unexpected.sort_unstable();
            let mut expected: Vec<&str> = self
                .target
                .fields()
                .iter()
                .map(|f| f.name().as_str())
                .collect();
            expected.sort_unstable();
            return Err(RError::new(format!(
                "the data has {} column(s) that the table does not: {}.\n\
                 Table columns are: {}.\n\
                 `evolve = TRUE` adds them to the table, and so does \
                 icebergr_update_schema().",
                unexpected.len(),
                unexpected.join(", "),
                expected.join(", ")
            )));
        }

        // Every column has to be present, because guessing that an absent one
        // meant NA turns a mistyped name into a silent column of nulls. For one with a
        // default the table says what it means.
        let types = self.schema.as_struct().fields();
        for (field, ty) in self.target.fields().iter().zip(types).filter(|_| all) {
            if incoming.index_of(field.name()).is_err() && ty.write_default.is_none() {
                return Err(RError::new(format!(
                    "the data is missing column {:?}, which the table has.\n\
                     Every column of the table must appear in the data; supply it as \
                     NA if there is no value for it.",
                    field.name()
                )));
            }
        }
        Ok(())
    }

    /// Reshape a batch onto the table's Arrow schema.
    pub fn align(&mut self, batch: &RecordBatch) -> RResult<RecordBatch> {
        let incoming = batch.schema();
        let types = self.schema.as_struct().fields();
        let mut columns = Vec::with_capacity(types.len());
        for (field, ty) in self.target.fields().iter().zip(types) {
            let Ok(index) = incoming.index_of(field.name()) else {
                let rows = batch.num_rows();
                let default = default_column(ty, field.data_type(), rows)?;
                columns.push(default.ok_or_else(|| {
                    RError::new(format!("the data is missing column {:?}", field.name()))
                })?);
                continue;
            };
            let column = self
                .fit(batch.column(index), field, &ty.field_type, field.name())
                .and_then(|column| required(column, field, |_| true, field.name()))
                .map_err(|e| self.refuse(e))?;
            columns.push(column);
        }
        self.rows += batch.num_rows();
        RecordBatch::try_new(self.target.clone(), columns)
            .map_err(|e| ctx("the data does not fit the table schema", e))
    }

    /// A single value as what the only column of this table holds.
    pub fn align_default(&self, value: &ArrayRef) -> RResult<ArrayRef> {
        let (field, ty) = (self.target.field(0), &self.schema.as_struct().fields()[0]);
        self.fit(value, field, &ty.field_type, field.name())
            .map_err(|e| {
                let said = format!("cannot set this default: column {:?} {}.", e.path, e.what);
                hinted(said, e.hint)
            })
    }

    fn refuse(&self, e: Misfit) -> RError {
        let at = e
            .row
            .map(|row| format!(" (row {})", self.rows + row + 1))
            .unwrap_or_default();
        hinted(format!("column {:?} {}{at}.", e.path, e.what), e.hint)
    }

    /// One column, or one field at any depth, as the table's type.
    fn fit(&self, from: &ArrayRef, field: &Field, ty: &Type, path: &str) -> Fitted<ArrayRef> {
        let to = field.data_type();
        // A factor is a dictionary, and a column that holds one value many times may
        // arrive as runs.
        let from = &match from.data_type() {
            DataType::Dictionary(_, values) => {
                cast(from, values).map_err(|e| unreadable(path, e))?
            }
            DataType::RunEndEncoded(_, values) => {
                cast(from, values.data_type()).map_err(|e| unreadable(path, e))?
            }
            _ if self.from_r => {
                // Where numbers may be cut short, NaN stays the NA that it was before.
                as_r_meant(from, !self.lossy || Kind::of(to) == Kind::Float)
            }
            _ => from.clone(),
        };
        // `NA` alone is a logical in R, whatever the column was meant to be.
        if from.logical_null_count() == from.len() {
            return Ok(new_null_array(to, from.len()));
        }

        let (source, target) = (Kind::of(from.data_type()), Kind::of(to));
        let unlike = || Misfit {
            path: path.to_string(),
            row: None,
            what: format!(
                "holds {} in the table and {} in the data",
                target.words(to),
                source.words(from.data_type())
            ),
            hint: target.how_to_make().to_string(),
        };

        match (to, ty) {
            (DataType::Struct(fields), Type::Struct(ty)) => {
                let Some(s) = from.as_struct_opt() else {
                    return Err(unlike());
                };
                check_fields(s, fields.iter().map(|f| f.name().as_str()), path)?;
                let mut columns = Vec::with_capacity(fields.len());
                for (field, ty) in fields.iter().zip(ty.fields()) {
                    let path = format!("{path}.{}", field.name());
                    let child = s.column_by_name(field.name()).ok_or_else(unlike)?;
                    let child = self.fit(child, field, &ty.field_type, &path)?;
                    columns.push(required(child, field, |i| s.is_valid(i), &path)?);
                }
                let nulls = s.nulls().cloned();
                StructArray::try_new(fields.clone(), columns, nulls)
                    .map(|a| Arc::new(a) as ArrayRef)
                    .map_err(|e| unreadable(path, e))
            }
            (DataType::List(element), Type::List(ty)) if source == Kind::List => {
                let list = as_list(from).map_err(|e| unreadable(path, e))?;
                let (offsets, values) = referenced(list.value_offsets(), list.values());
                let path = format!("{path}.{}", element.name());
                let present = |i| list.is_valid(row_of(&offsets, i));
                let values = self
                    .fit(&values, element, &ty.element_field.field_type, &path)
                    .and_then(|v| required(v, element, present, &path))
                    .map_err(|e| e.in_row_of(&offsets))?;
                ListArray::try_new(element.clone(), offsets, values, list.nulls().cloned())
                    .map(|a| Arc::new(a) as ArrayRef)
                    .map_err(|e| unreadable(&path, e))
            }
            (DataType::Map(entries, sorted), Type::Map(ty)) => {
                let DataType::Struct(pair) = entries.data_type() else {
                    return Err(unlike());
                };
                let Some((offsets, keys, values, nulls)) = pairs(from) else {
                    return Err(unlike());
                };
                let (offsets, keys, values) = {
                    let (kept, keys) = referenced(&offsets, &keys);
                    (kept, keys, referenced(&offsets, &values).1)
                };
                let part = |a: &ArrayRef, field: &Field, ty: &Type, name: &str| {
                    let path = format!("{path}.{name}");
                    self.fit(a, field, ty, &path)
                        .and_then(|a| required(a, field, |_| true, &path))
                        .map_err(|e| e.in_row_of(&offsets))
                };
                let keys = part(&keys, &pair[0], &ty.key_field.field_type, "key")?;
                let values = part(&values, &pair[1], &ty.value_field.field_type, "value")?;
                StructArray::try_new(pair.clone(), vec![keys, values], None)
                    .and_then(|kv| MapArray::try_new(entries.clone(), offsets, kv, nulls, *sorted))
                    .map(|a| Arc::new(a) as ArrayRef)
                    .map_err(|e| unreadable(path, e))
            }
            (_, Type::Variant(_)) => match source {
                Kind::Text => {
                    let text = cast(from, &DataType::Utf8).map_err(|e| unreadable(path, e))?;
                    in_utf8(&text, path)?;
                    from_json(&text, to).map_err(|(row, said)| Misfit {
                        path: path.to_string(),
                        row: Some(row),
                        hint: if said.starts_with("is not JSON") {
                            "A variant is JSON text in R, as jsonlite::toJSON(x, auto_unbox = \
                             TRUE) writes it. Text is JSON in double quotation marks."
                                .to_string()
                        } else {
                            String::new()
                        },
                        what: format!("holds {}, which {said}", show(&text, row)),
                    })
                }
                // As Arrow has it, from somewhere else than a data frame.
                Kind::Struct if from.as_struct().column_by_name("metadata").is_some() => {
                    from_arrow(from, to).map_err(|(row, said)| Misfit {
                        path: path.to_string(),
                        row: Some(row),
                        what: format!("holds what is not a variant: {said}"),
                        hint: String::new(),
                    })
                }
                _ => Err(Misfit {
                    what: format!(
                        "holds variants in the table and {} in the data",
                        source.words(from.data_type())
                    ),
                    hint: "A variant is JSON text in R, as jsonlite::toJSON(x, auto_unbox = TRUE) \
                           writes it."
                        .to_string(),
                    ..unlike()
                }),
            },
            (_, Type::Primitive(PrimitiveType::Uuid)) if source == Kind::Text => {
                strings_to_uuid(from).map_err(|row| cannot_hold(from, row, "uuid", path))
            }
            _ if !source.becomes(target) && !self.lossy => Err(unlike()),
            _ => self.fit_values(from, to, ty, path, unlike),
        }
    }

    /// The same for a column of plain values.
    fn fit_values(
        &self,
        from: &ArrayRef,
        to: &DataType,
        ty: &Type,
        path: &str,
        unlike: impl Fn() -> Misfit,
    ) -> Fitted<ArrayRef> {
        let from = &in_utc(from);
        let type_name = crate::table::type_label(ty);
        let fits = if from.data_type() == to {
            from.clone()
        } else {
            let strict = CastOptions {
                safe: false,
                ..CastOptions::default()
            };
            cast_with_options(from, to, &strict).map_err(|e| {
                // Which value it was: the same cast, giving up on that and not on the
                // whole column.
                let lenient = cast(from, to).ok();
                let row = lenient
                    .and_then(|a| (0..from.len()).find(|&i| from.is_valid(i) && a.is_null(i)));
                match row {
                    Some(row) => cannot_hold(from, row, &type_name, path),
                    None => {
                        let mut misfit = unlike();
                        misfit.what = format!("{}, and one does not become the other", misfit.what);
                        misfit.hint = format!("{} ({e})", misfit.hint);
                        misfit
                    }
                }
            })?
        };
        in_utf8(&fits, path)?;
        if !self.lossy && from.data_type() != to {
            let row = altered(from, &fits).map_err(|e| unreadable(path, e))?;
            if let Some(row) = row {
                let mut misfit = cannot_hold(from, row, &type_name, path);
                misfit.what += " exactly";
                misfit.hint = ROUND_FIRST.to_string();
                return Err(misfit);
            }
        }
        Ok(fits)
    }
}

/// So many rows of a column that nobody gave a value for: what the table says that it is then,
/// or `None` if it does not say.
pub fn default_column(
    column: &NestedField,
    data_type: &DataType,
    rows: usize,
) -> RResult<Option<ArrayRef>> {
    let Some(Literal::Primitive(value)) = &column.write_default else {
        return Ok(None);
    };
    create_primitive_array_repeated(data_type, Some(value), rows)
        .map(Some)
        .map_err(|e| {
            ctx(
                &format!("could not use the default of {:?}", column.name),
                e,
            )
        })
}

impl Misfit {
    /// The same misfit, found among the elements of a list, as one of the list's rows.
    fn in_row_of(mut self, offsets: &[i32]) -> Misfit {
        self.row = self.row.map(|i| row_of(offsets, i));
        self
    }
}

/// The row of a list that an element belongs to.
fn row_of(offsets: &[i32], element: usize) -> usize {
    let begun = offsets.partition_point(|&start| start as usize <= element);
    begun.saturating_sub(1)
}

fn unreadable(path: &str, e: ArrowError) -> Misfit {
    Misfit {
        path: path.to_string(),
        row: None,
        what: format!("could not be fitted to the table: {e}"),
        hint: String::new(),
    }
}

fn cannot_hold(from: &ArrayRef, row: usize, ty: &str, path: &str) -> Misfit {
    Misfit {
        path: path.to_string(),
        row: Some(row),
        what: format!(
            "is {ty} in the table, which cannot hold {}",
            show(from, row)
        ),
        hint: String::new(),
    }
}

/// A value for a message, not longer than fits in one.
pub fn show(from: &ArrayRef, row: usize) -> String {
    const MOST: usize = 60;
    let text = match ArrayFormatter::try_new(from, &FormatOptions::default()) {
        Ok(formatter) => formatter.value(row).try_to_string().unwrap_or_default(),
        Err(_) => String::new(),
    };
    let short: String = text.chars().take(MOST).collect();
    let more = if short.len() < text.len() { "..." } else { "" };
    match Kind::of(from.data_type()) {
        Kind::Text => format!("{short:?}{more}"),
        // As R writes a whole number.
        Kind::Float => short.strip_suffix(".0").unwrap_or(&short).to_string(),
        _ => format!("{short}{more}"),
    }
}

fn repeated<'a>(names: impl Iterator<Item = &'a str>) -> Vec<&'a str> {
    let mut seen = std::collections::HashSet::new();
    let mut repeated: Vec<&str> = names.filter(|n| !seen.insert(*n)).collect();
    repeated.sort_unstable();
    repeated.dedup();
    repeated
}

fn quoted(names: &[&str]) -> String {
    let names: Vec<String> = names.iter().map(|n| format!("{n:?}")).collect();
    names.join(", ")
}

/// Whether a struct has exactly the fields that the table's has, by name. Arrow's own
/// cast falls back to their positions, which puts values under names they do not have.
fn check_fields<'a>(
    from: &StructArray,
    wanted: impl Iterator<Item = &'a str>,
    path: &str,
) -> Fitted<()> {
    let have: Vec<&str> = from.fields().iter().map(|f| f.name().as_str()).collect();
    let wanted: Vec<&str> = wanted.collect();
    let refuse = |what: String| {
        Err(Misfit {
            path: path.to_string(),
            row: None,
            what,
            hint: format!("In the table its fields are {}.", quoted(&wanted)),
        })
    };
    let twice = repeated(have.iter().copied());
    if !twice.is_empty() {
        return refuse(format!("has more than one field named {}", quoted(&twice)));
    }
    let more: Vec<&str> = have
        .iter()
        .copied()
        .filter(|n| !wanted.contains(n))
        .collect();
    if !more.is_empty() {
        return refuse(format!(
            "has a field in the data that the table does not have: {}",
            quoted(&more)
        ));
    }
    let missing: Vec<&str> = wanted
        .iter()
        .copied()
        .filter(|n| !have.contains(n))
        .collect();
    if !missing.is_empty() {
        return refuse(format!(
            "lacks a field that the table has: {}",
            quoted(&missing)
        ));
    }
    Ok(())
}

/// Refuse a null in a field that may not hold one, with its row, rather than with
/// Arrow's "declared as non-nullable but contains null values".
fn required(
    column: ArrayRef,
    field: &Field,
    present: impl Fn(usize) -> bool,
    path: &str,
) -> Fitted<ArrayRef> {
    if field.is_nullable() || column.null_count() == 0 {
        return Ok(column);
    }
    match (0..column.len()).find(|&i| column.is_null(i) && present(i)) {
        None => Ok(column),
        Some(row) => Err(Misfit {
            path: path.to_string(),
            row: Some(row),
            what: "is required, and the data has NA in it".to_string(),
            hint: String::new(),
        }),
    }
}

/// Any of Arrow's list layouts as the one with 32-bit offsets that Iceberg's has.
fn as_list(from: &ArrayRef) -> Result<ListArray, ArrowError> {
    let element = match from.data_type() {
        DataType::List(_) => return Ok(from.as_list::<i32>().clone()),
        DataType::LargeList(f)
        | DataType::FixedSizeList(f, _)
        | DataType::ListView(f)
        | DataType::LargeListView(f) => f.clone(),
        other => {
            return Err(ArrowError::CastError(format!("{other} is not a list")));
        }
    };
    Ok(cast(from, &DataType::List(element))?
        .as_list::<i32>()
        .clone())
}

/// The part of a list's elements that its rows refer to. A slice of a list keeps all of
/// them, so a long batch cut into pieces would convert every element for each piece.
fn referenced(offsets: &[i32], values: &ArrayRef) -> (arrow::buffer::OffsetBuffer<i32>, ArrayRef) {
    let (first, last) = (offsets[0], offsets[offsets.len() - 1]);
    let kept: Vec<i32> = offsets.iter().map(|o| o - first).collect();
    (
        arrow::buffer::OffsetBuffer::new(kept.into()),
        values.slice(first as usize, (last - first) as usize),
    )
}

type Pairs = (
    Vec<i32>,
    ArrayRef,
    ArrayRef,
    Option<arrow::buffer::NullBuffer>,
);

/// The keys and values of a map, or of what a map is in R: a list of data frames with
/// the columns `key` and `value`, which Arrow lays out in the same way.
fn pairs(from: &ArrayRef) -> Option<Pairs> {
    if let Some(m) = from.as_map_opt() {
        let (keys, values) = (m.keys().clone(), m.values().clone());
        return Some((m.offsets().to_vec(), keys, values, m.nulls().cloned()));
    }
    let list = as_list(from).ok()?;
    let entries = list.values().as_struct_opt()?;
    if entries.num_columns() != 2 {
        return None;
    }
    let keys = entries.column_by_name("key")?.clone();
    let values = entries.column_by_name("value")?.clone();
    let nulls = list.nulls().cloned();
    Some((list.offsets().to_vec(), keys, values, nulls))
}

/// R's missing values where its vectors keep them.
///
/// `NA_real_` is a NaN with a payload of its own, and nanoarrow marks every NaN as null,
/// so a NaN that was computed was stored as a missing value. The buffer is still R's, so
/// the payload says which was which. bit64's NA is the smallest integer.
fn as_r_meant(from: &ArrayRef, keep_nan: bool) -> ArrayRef {
    const NA_REAL_LOW_WORD: u64 = 1954;
    if let Some(a) = from.as_primitive_opt::<Float64Type>().filter(|_| keep_nan) {
        let is_nan = |i: usize| {
            let v = a.value(i);
            v.is_nan() && v.to_bits() & 0xffff_ffff != NA_REAL_LOW_WORD
        };
        if (0..a.len()).any(|i| a.is_null(i) && is_nan(i)) {
            let valid = (0..a.len()).map(|i| a.is_valid(i) || is_nan(i)).collect();
            return Arc::new(Float64Array::new(a.values().clone(), Some(valid)));
        }
    } else if let Some(a) = from.as_primitive_opt::<Int64Type>()
        && a.values().contains(&i64::MIN)
    {
        let valid = (0..a.len())
            .map(|i| a.is_valid(i) && a.value(i) != i64::MIN)
            .collect();
        return Arc::new(Int64Array::new(a.values().clone(), Some(valid)));
    }
    from.clone()
}

/// An instant, labelled with the offset that iceberg-rust labels it with. The zone of an
/// Arrow timestamp says how to show it and not when it was, and Arrow's casts know only
/// zones that are offsets.
fn in_utc(from: &ArrayRef) -> ArrayRef {
    match from.data_type() {
        DataType::Timestamp(unit, Some(zone)) if zone.as_ref() != "+00:00" => {
            let utc = DataType::Timestamp(*unit, Some("+00:00".into()));
            let data = from.to_data().into_builder().data_type(utc);
            data.build()
                .map_or_else(|_| from.clone(), arrow_array::make_array)
        }
        _ => from.clone(),
    }
}

/// The first row whose value the cast altered.
fn altered(from: &ArrayRef, to: &ArrayRef) -> Result<Option<usize>, ArrowError> {
    use Kind::*;
    let first =
        |same: &dyn Fn(usize) -> bool| (0..from.len()).find(|&i| from.is_valid(i) && !same(i));
    let floats = |a: &ArrayRef| -> Result<Float64Array, ArrowError> {
        Ok(cast(a, &DataType::Float64)?.as_primitive().clone())
    };
    Ok(
        match (Kind::of(from.data_type()), Kind::of(to.data_type())) {
            (Int | Float | Decimal, Bool) => {
                let v = floats(from)?;
                first(&|i| v.value(i) == 0.0 || v.value(i) == 1.0)
            }
            (Float, Int) => {
                let v = floats(from)?;
                first(&|i| v.value(i).fract() == 0.0)
            }
            // A double is rounded to the nearest float, which is what the type means. It is
            // not made infinite.
            (Float, Float) => {
                let (v, w) = (floats(from)?, floats(to)?);
                first(&|i| w.value(i).is_finite() || !v.value(i).is_finite())
            }
            // An integer often is a name, and the next number is another one's.
            (Int, Float) => {
                let v = cast(from, &DataType::Decimal128(38, 0))?;
                let (v, w) = (v.as_primitive::<Decimal128Type>().clone(), floats(to)?);
                first(&|i| w.value(i) as i128 == v.value(i))
            }
            (Float, Decimal) => {
                let DataType::Decimal128(_, scale) = to.data_type() else {
                    return Ok(None);
                };
                let (v, w) = (floats(from)?, to.as_primitive::<Decimal128Type>());
                let unit = 10f64.powi(i32::from(*scale));
                first(&|i| nearly(v.value(i) * unit, w.value(i) as f64))
            }
            (Text, Float) => {
                let (v, w) = (cast(from, &DataType::Utf8)?, floats(to)?);
                let v = v.as_string::<i32>();
                first(&|i| {
                    w.value(i).is_finite() || !v.value(i).contains(|c: char| c.is_ascii_digit())
                })
            }
            // More decimal places than there are to be had are not read, so they are looked
            // for with as many as Arrow can count.
            (Text, Decimal) => {
                let wide = DataType::Decimal256(76, 38);
                let (v, w) = (cast(from, &wide)?, cast(to, &wide)?);
                let (v, w) = (
                    v.as_primitive::<Decimal256Type>().clone(),
                    w.as_primitive::<Decimal256Type>().clone(),
                );
                first(&|i| v.is_null(i) || w.is_null(i) || v.value(i) == w.value(i))
            }
            (Text, Date) => {
                let at = cast(from, &DataType::Timestamp(TimeUnit::Microsecond, None))?;
                let day = cast(to, at.data_type())?;
                first_distinct(&at, &day, &|i| at.is_valid(i))?
            }
            (Text, Timestamp | Time) => {
                let fine = match to.data_type() {
                    DataType::Timestamp(TimeUnit::Microsecond, zone) => {
                        DataType::Timestamp(TimeUnit::Nanosecond, zone.clone())
                    }
                    DataType::Time64(TimeUnit::Microsecond) => {
                        DataType::Time64(TimeUnit::Nanosecond)
                    }
                    _ => return Ok(None),
                };
                let v = cast(&cast(from, &fine)?, &DataType::Int64)?;
                let v = v.as_primitive::<Int64Type>();
                first(&|i| v.is_null(i) || v.value(i) % 1000 == 0)
            }
            // For these, a value that was altered does not come back.
            (Decimal, Int | Decimal)
            | (Timestamp, Timestamp | Date)
            | (Time, Time)
            | (Date, Date) => {
                let back = cast(to, from.data_type())?;
                first_distinct(from, &back, &|i| from.is_valid(i))?
            }
            _ => None,
        },
    )
}

/// Whether a double times a power of ten is a whole number but for what arithmetic
/// leaves behind: 0.1 + 0.2 is 0.3 to a `decimal(9, 2)`, and 1.239 is not 1.24.
fn nearly(scaled: f64, whole: f64) -> bool {
    let ulp = scaled.abs() * f64::EPSILON;
    (scaled - whole).abs() <= (16.0 * ulp).clamp(1e-6, 0.01).max(ulp)
}

fn first_distinct(
    a: &ArrayRef,
    b: &ArrayRef,
    counts: &dyn Fn(usize) -> bool,
) -> Result<Option<usize>, ArrowError> {
    let unlike = distinct(a, b)?;
    Ok((0..unlike.len()).find(|&i| unlike.value(i) && counts(i)))
}

/// Refuse a text column with other bytes than UTF-8.
fn in_utf8(column: &ArrayRef, path: &str) -> Fitted<()> {
    match column.as_string_opt::<i32>().and_then(not_utf8) {
        None => Ok(()),
        Some(row) => Err(Misfit {
            path: path.to_string(),
            row: Some(row),
            what: "holds text that is not UTF-8".to_string(),
            hint: IN_UTF8.to_string(),
        }),
    }
}

/// The first row of a text column whose bytes are not UTF-8.
///
/// Arrow takes that on trust from whoever filled the buffer. R does not check it, so text
/// in another encoding made files that nothing could read.
fn not_utf8(a: &StringArray) -> Option<usize> {
    let offsets = a.value_offsets();
    let bytes = a.value_data();
    let row = |i: usize| -> Range<usize> { offsets[i] as usize..offsets[i + 1] as usize };
    let all = offsets[0] as usize..offsets[a.len()] as usize;
    if let Ok(text) = std::str::from_utf8(&bytes[all.clone()])
        && offsets
            .iter()
            .all(|&o| text.is_char_boundary(o as usize - all.start))
    {
        return None;
    }
    (0..a.len()).find(|&i| a.is_valid(i) && std::str::from_utf8(&bytes[row(i)]).is_err())
}

/// Parse a string column into the 16-byte form of Iceberg's `uuid`, or say which row
/// is not one.
fn strings_to_uuid(array: &ArrayRef) -> std::result::Result<ArrayRef, usize> {
    let strings = cast(array, &DataType::Utf8).map_err(|_| 0usize)?;
    let strings = strings.as_string::<i32>();
    let mut builder = FixedSizeBinaryBuilder::with_capacity(strings.len(), 16);
    for i in 0..strings.len() {
        if strings.is_null(i) {
            builder.append_null();
            continue;
        }
        let parsed = uuid::Uuid::parse_str(strings.value(i).trim()).map_err(|_| i)?;
        builder.append_value(parsed.as_bytes()).map_err(|_| i)?;
    }
    Ok(Arc::new(builder.finish()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::buffer::{NullBuffer, OffsetBuffer};
    use arrow_array::types::Int32Type;
    use arrow_array::{
        BinaryArray, BooleanArray, Date32Array, DictionaryArray, FixedSizeListArray, Int32Array,
        LargeListArray, LargeStringArray, RunArray, StringViewArray, Time64NanosecondArray,
        TimestampMicrosecondArray, TimestampNanosecondArray, TimestampSecondArray,
    };
    use iceberg::spec::{ListType, MapType, NestedField, Schema, StructType};

    fn optional(id: i32, name: &str, ty: Type) -> Arc<NestedField> {
        Arc::new(NestedField::optional(id, name, ty))
    }

    fn list_of(ty: Type) -> Type {
        Type::List(ListType::new(optional(90, "element", ty)))
    }

    fn aligner(field: Arc<NestedField>, lossy: bool, from_r: bool) -> Aligner {
        let schema = Schema::builder().with_fields(vec![field]).build().unwrap();
        Aligner::new(Arc::new(schema), lossy, from_r).unwrap()
    }

    fn batch(column: ArrayRef) -> RecordBatch {
        RecordBatch::try_from_iter_with_nullable(vec![("x", column, true)]).unwrap()
    }

    /// The values of a column as text, with nulls as "-".
    fn shown(a: &ArrayRef) -> Vec<String> {
        let options = FormatOptions::default().with_null("-");
        let text = ArrayFormatter::try_new(a, &options).unwrap();
        (0..a.len()).map(|i| text.value(i).to_string()).collect()
    }

    /// What becomes of a column in a table where it has this type, or the message.
    fn aligned(column: impl Into<ArrayRef>, ty: Type, lossy: bool) -> Result<Vec<String>, String> {
        aligner(optional(1, "x", ty), lossy, false)
            .align(&batch(column.into()))
            .map(|b| shown(b.column(0)))
            .map_err(|e| e.to_string())
    }

    fn arc(a: impl Array + 'static) -> ArrayRef {
        Arc::new(a)
    }

    fn decimal(precision: u32, scale: u32) -> Type {
        Type::Primitive(PrimitiveType::Decimal { precision, scale })
    }

    fn plain(ty: PrimitiveType) -> Type {
        Type::Primitive(ty)
    }

    #[test]
    fn what_a_type_can_hold_is_cast_and_the_rest_named() {
        use PrimitiveType::*;
        let micros = |v: i64| {
            arc(TimestampMicrosecondArray::from(vec![
                Some(0),
                None,
                Some(v),
            ]))
        };
        let nanos = |v: i64| arc(TimestampNanosecondArray::from(vec![v]));
        let text = |v: &str| arc(StringArray::from(vec![v]));
        let doubles = |v: f64| arc(Float64Array::from(vec![Some(1.0), None, Some(v)]));
        // The type, what goes in, and what comes out, or what does not fit in which row.
        /// What the column holds, or the value that does not fit and its row.
        type Outcome = Result<&'static str, (&'static str, usize)>;
        let cases: Vec<(PrimitiveType, ArrayRef, Outcome)> = vec![
            (Int, doubles(-3.0), Ok("-3")),
            (Int, doubles(1.5), Err(("1.5 exactly", 3))),
            (Int, doubles(3e9), Err(("3000000000", 3))),
            (Int, doubles(f64::NAN), Err(("NaN", 3))),
            (Int, text("12"), Ok("12")),
            (Int, text("1.5"), Err(("\"1.5\"", 1))),
            (
                Long,
                doubles(9_007_199_254_740_992.0),
                Ok("9007199254740992"),
            ),
            (Long, arc(BooleanArray::from(vec![true])), Ok("1")),
            (Boolean, doubles(0.0), Ok("false")),
            (Boolean, doubles(2.0), Err(("2 exactly", 3))),
            (Boolean, text("true"), Ok("true")),
            // Rounding is what a float is, and becoming infinite is not.
            (Float, doubles(0.1), Ok("0.1")),
            (Float, doubles(1e300), Err(("1e300 exactly", 3))),
            (Float, doubles(f64::INFINITY), Ok("inf")),
            (
                Float,
                arc(Int32Array::from(vec![16_777_216])),
                Ok("16777216.0"),
            ),
            (
                Float,
                arc(Int32Array::from(vec![16_777_217])),
                Err(("16777217 exactly", 1)),
            ),
            (
                Double,
                arc(Int64Array::from(vec![9_007_199_254_740_993])),
                Err(("9007199254740993 exactly", 1)),
            ),
            (Double, text("0.1"), Ok("0.1")),
            (Double, text("1e999"), Err(("\"1e999\" exactly", 1))),
            (Double, text("inf"), Ok("inf")),
            (
                Decimal {
                    precision: 9,
                    scale: 2,
                },
                doubles(0.1 + 0.2),
                Ok("0.30"),
            ),
            (
                Decimal {
                    precision: 9,
                    scale: 2,
                },
                doubles(1.239),
                Err(("1.239 exactly", 3)),
            ),
            (
                Decimal {
                    precision: 9,
                    scale: 2,
                },
                doubles(1e9),
                Err(("1000000000", 3)),
            ),
            (
                Decimal {
                    precision: 9,
                    scale: 2,
                },
                text("1.2300"),
                Ok("1.23"),
            ),
            (
                Decimal {
                    precision: 9,
                    scale: 2,
                },
                text("1.239"),
                Err(("\"1.239\" exactly", 1)),
            ),
            (
                Decimal {
                    precision: 9,
                    scale: 0,
                },
                arc(Int32Array::from(vec![-7])),
                Ok("-7"),
            ),
            (Date, micros(86_400_000_000), Ok("1970-01-02")),
            (
                Date,
                micros(86_400_000_001),
                Err(("1970-01-02T00:00:00.000001 exactly", 3)),
            ),
            (Date, text("2026-01-02"), Ok("2026-01-02")),
            (
                Date,
                text("2026-01-02T03:04:05"),
                Err(("\"2026-01-02T03:04:05\" exactly", 1)),
            ),
            (Date, text("tomorrow"), Err(("\"tomorrow\"", 1))),
            (
                Timestamp,
                arc(Date32Array::from(vec![1])),
                Ok("1970-01-02T00:00:00"),
            ),
            (Timestamp, nanos(1_000), Ok("1970-01-01T00:00:00.000001")),
            (
                Timestamp,
                nanos(1_001),
                Err(("1970-01-01T00:00:00.000001001 exactly", 1)),
            ),
            (
                Timestamp,
                arc(TimestampSecondArray::from(vec![i64::MAX])),
                Err((&"9223372036854775807"[..0], 1)),
            ),
            (
                Time,
                arc(Time64NanosecondArray::from(vec![1_001])),
                Err(("00:00:00.000001001 exactly", 1)),
            ),
            (Time, text("12:30:00.5"), Ok("12:30:00.500")),
            (String, doubles(1.5), Ok("1.5")),
            (String, arc(Date32Array::from(vec![1])), Ok("1970-01-02")),
            (
                Uuid,
                text("F79C3E09-677C-4BBD-A479-3F349CB785E7"),
                Ok("f79c3e09677c4bbda4793f349cb785e7"),
            ),
            (Uuid, text("x"), Err(("\"x\"", 1))),
            (Binary, text("a"), Ok("61")),
            (
                Fixed(2),
                arc(BinaryArray::from(vec![&b"ab"[..]])),
                Ok("6162"),
            ),
        ];
        for (ty, column, want) in cases {
            let what = format!("{:?} as {ty}", shown(&column));
            let got = aligned(column, plain(ty), false);
            match (got, want) {
                (Ok(got), Ok(want)) => assert_eq!(got.last().unwrap(), want, "{what}"),
                (Err(got), Err((value, row))) => {
                    let end = format!("which cannot hold {value} (row {row}).");
                    // Where Arrow has no way to show a value, only its row is named.
                    let end = if value.is_empty() {
                        format!("(row {row}).")
                    } else {
                        end
                    };
                    assert!(got.contains(&end), "{what}: {got}");
                }
                (got, _) => panic!("{what}: {got:?}"),
            }
        }
    }

    #[test]
    fn a_lossy_cast_cuts_off_what_does_not_fit_and_no_more() {
        use PrimitiveType::*;
        let doubles = |v: f64| arc(Float64Array::from(vec![v]));
        assert_eq!(aligned(doubles(-1.5), plain(Int), true).unwrap(), ["-1"]);
        assert_eq!(
            aligned(doubles(1.239), decimal(9, 2), true).unwrap(),
            ["1.24"]
        );
        assert_eq!(
            aligned(doubles(2.0), plain(Boolean), true).unwrap(),
            ["true"]
        );
        let noon = arc(TimestampSecondArray::from(vec![43_200]));
        assert_eq!(aligned(noon, plain(Date), true).unwrap(), ["1970-01-01"]);
        // Out of range, or not a number at all.
        for (column, ty) in [
            (doubles(3e9), Int),
            (arc(StringArray::from(vec!["x"])), Int),
        ] {
            assert!(
                aligned(column, plain(ty), true)
                    .unwrap_err()
                    .contains("(row 1)")
            );
        }
    }

    #[test]
    fn values_of_another_kind_are_refused_with_what_to_do() {
        use PrimitiveType::*;
        let days = || arc(Date32Array::from(vec![Some(1), None]));
        for (column, ty, words) in [
            (
                days(),
                plain(Int),
                "holds whole numbers in the table and dates in the data",
            ),
            (arc(Int32Array::from(vec![1])), plain(Date), "as.Date()"),
            (
                arc(Int32Array::from(vec![1])),
                plain(Timestamptz),
                "as.POSIXct()",
            ),
            (
                arc(Float64Array::from(vec![1.0])),
                plain(Time),
                "hms::as_hms()",
            ),
            (
                days(),
                list_of(plain(Date)),
                "a list with one vector for each row",
            ),
            (days(), plain(Binary), "a list of raw vectors"),
        ] {
            let e = aligned(column, ty, false).unwrap_err();
            assert!(e.contains(words), "{e}");
        }
        // But nothing at all is of every kind.
        let none = || arc(BooleanArray::from(vec![None::<bool>, None]));
        assert_eq!(
            aligned(none(), list_of(plain(Date)), false).unwrap(),
            ["-", "-"]
        );
        assert_eq!(aligned(none(), plain(Uuid), false).unwrap(), ["-", "-"]);
    }

    #[test]
    fn every_layout_of_a_column_is_read() {
        use PrimitiveType::{Int, Long};
        let words: DictionaryArray<Int32Type> = vec![Some("b"), None, Some("a"), Some("b")]
            .into_iter()
            .collect();
        assert_eq!(
            aligned(arc(words), plain(PrimitiveType::String), false).unwrap(),
            ["b", "-", "a", "b"]
        );
        let runs = RunArray::<Int32Type>::try_new(
            &Int32Array::from(vec![2, 3]),
            &Int32Array::from(vec![Some(7), None]),
        )
        .unwrap();
        assert_eq!(
            aligned(arc(runs), plain(Long), false).unwrap(),
            ["7", "7", "-"]
        );
        for text in [
            arc(LargeStringArray::from(vec!["a", "\u{e9}"])),
            arc(StringViewArray::from(vec!["a", "\u{e9}"])),
        ] {
            assert_eq!(
                aligned(text, plain(PrimitiveType::String), false).unwrap(),
                ["a", "\u{e9}"]
            );
        }
        let element = Arc::new(Field::new("item", DataType::Int32, true));
        let ones = arc(Int32Array::from(vec![1, 2, 3, 4]));
        let large = LargeListArray::new(
            element.clone(),
            OffsetBuffer::new(vec![0i64, 1, 1, 4].into()),
            ones.clone(),
            Some(NullBuffer::from(vec![true, false, true])),
        );
        let large = aligned(arc(large), list_of(plain(Long)), false).unwrap();
        assert_eq!(large, ["[1]", "-", "[2, 3, 4]"]);
        let pairs = FixedSizeListArray::new(element, 2, ones, None);
        assert_eq!(
            aligned(arc(pairs), list_of(plain(Int)), false).unwrap(),
            ["[1, 2]", "[3, 4]"]
        );
    }

    fn struct_of(columns: Vec<(&str, ArrayRef)>) -> ArrayRef {
        let columns = columns
            .into_iter()
            .map(|(name, a)| (Arc::new(Field::new(name, a.data_type().clone(), true)), a));
        arc(StructArray::from(columns.collect::<Vec<_>>()))
    }

    #[test]
    fn the_fields_of_a_struct_are_matched_by_name() {
        let point = || {
            Type::Struct(StructType::new(vec![
                optional(2, "lat", plain(PrimitiveType::Double)),
                optional(3, "lon", plain(PrimitiveType::Int)),
            ]))
        };
        let of = |lat: f64, lon: f64| {
            struct_of(vec![
                ("lon", arc(Float64Array::from(vec![lon]))),
                ("lat", arc(Float64Array::from(vec![lat]))),
            ])
        };
        assert_eq!(
            aligned(of(1.5, 2.0), point(), false).unwrap(),
            ["{lat: 1.5, lon: 2}"]
        );
        let e = aligned(of(1.5, 2.5), point(), false).unwrap_err();
        assert!(
            e.contains("column \"x.lon\" is int in the table, which cannot hold 2.5"),
            "{e}"
        );
        let one = |name: &'static str| (name, arc(Float64Array::from(vec![1.0])));
        for (fields, words) in [
            (
                vec![one("lat")],
                "lacks a field that the table has: \"lon\"",
            ),
            (
                vec![one("lat"), one("lon"), one("alt")],
                "does not have: \"alt\"",
            ),
            (
                vec![one("lat"), one("lat")],
                "more than one field named \"lat\"",
            ),
        ] {
            let e = aligned(struct_of(fields), point(), false).unwrap_err();
            assert!(
                e.contains(words) && e.contains("its fields are \"lat\", \"lon\""),
                "{e}"
            );
        }
    }

    #[test]
    fn a_misfit_in_a_list_is_in_the_row_of_the_list() {
        let list = |values: Vec<f64>, ends: Vec<i32>| {
            arc(ListArray::new(
                Arc::new(Field::new("item", DataType::Float64, true)),
                OffsetBuffer::new(ends.into()),
                arc(Float64Array::from(values)),
                None,
            ))
        };
        let numbers = list(vec![1.0, 2.0, 3.0, 4.5], vec![0, 2, 2, 3, 4]);
        let mut aligner = aligner(
            optional(1, "x", list_of(plain(PrimitiveType::Int))),
            false,
            false,
        );
        // The rows before the fourth one are fine, and are counted.
        assert!(aligner.align(&batch(numbers.slice(0, 3))).is_ok());
        let e = aligner
            .align(&batch(numbers.slice(2, 2)))
            .unwrap_err()
            .to_string();
        assert!(
            e.contains("\"x.element\"") && e.contains("4.5 exactly (row 5)"),
            "{e}"
        );
    }

    #[test]
    fn a_map_can_be_a_list_of_pairs() {
        let ty = || {
            Type::Map(MapType::new(
                Arc::new(NestedField::required(
                    2,
                    "key",
                    plain(PrimitiveType::String),
                )),
                optional(3, "value", list_of(plain(PrimitiveType::Int))),
            ))
        };
        let pairs = |keys: Vec<Option<&str>>, names: (&'static str, &'static str)| {
            let n = keys.len() as i32;
            let ints = Arc::new(Field::new("item", DataType::Float64, true));
            let values = ListArray::new(
                ints,
                OffsetBuffer::new((0..=n).collect::<Vec<_>>().into()),
                arc(Float64Array::from(
                    (0..n).map(f64::from).collect::<Vec<_>>(),
                )),
                None,
            );
            let entries = struct_of(vec![
                (names.1, arc(values)),
                (names.0, arc(StringArray::from(keys))),
            ]);
            arc(ListArray::new(
                Arc::new(Field::new("item", entries.data_type().clone(), true)),
                OffsetBuffer::new(vec![0, 1, 1, n].into()),
                entries,
                Some(NullBuffer::from(vec![true, false, true])),
            ))
        };
        let good = pairs(vec![Some("a"), Some("b"), Some("c")], ("key", "value"));
        let mut to = aligner(optional(1, "x", ty()), false, false);
        let out = to.align(&batch(good.clone())).unwrap();
        assert_eq!(shown(out.column(0)), ["{a: [0]}", "-", "{b: [1], c: [2]}"]);
        // And what came out is a map, which goes in again, in part too.
        let again = to.align(&out.slice(2, 1)).unwrap();
        assert_eq!(shown(again.column(0)), ["{b: [1], c: [2]}"]);

        let e = aligned(
            pairs(vec![Some("a"), None, Some("c")], ("key", "value")),
            ty(),
            false,
        );
        let e = e.unwrap_err();
        assert!(
            e.contains("\"x.key\" is required") && e.contains("(row 3)"),
            "{e}"
        );
        let e = aligned(pairs(vec![Some("a"), Some("b")], ("k", "v")), ty(), false).unwrap_err();
        assert!(e.contains("columns `key` and `value`"), "{e}");
    }

    #[test]
    fn a_required_column_takes_no_null_unless_what_holds_it_is_null() {
        let field = Arc::new(NestedField::required(1, "x", plain(PrimitiveType::Int)));
        let gap = arc(Int32Array::from(vec![Some(1), None]));
        let e = aligner(field, false, false)
            .align(&batch(gap.clone()))
            .unwrap_err();
        assert!(
            e.to_string()
                .contains("\"x\" is required, and the data has NA in it (row 2)"),
            "{e}"
        );

        let inner = NestedField::required(2, "id", plain(PrimitiveType::Int));
        let ty = || Type::Struct(StructType::new(vec![Arc::new(inner.clone())]));
        let id = Arc::new(Field::new("id", DataType::Int32, true));
        let of = |valid: Vec<bool>| {
            arc(StructArray::new(
                vec![id.clone()].into(),
                vec![gap.clone()],
                Some(NullBuffer::from(valid)),
            ))
        };
        assert_eq!(
            aligned(of(vec![true, false]), ty(), false).unwrap(),
            ["{id: 1}", "-"]
        );
        let e = aligned(of(vec![true, true]), ty(), false).unwrap_err();
        assert!(e.contains("\"x.id\" is required"), "{e}");
    }

    #[test]
    fn a_zone_is_a_way_to_show_an_instant() {
        let chicago = TimestampMicrosecondArray::from(vec![0]).with_timezone("America/Chicago");
        assert_eq!(
            aligned(arc(chicago), plain(PrimitiveType::Timestamptz), false).unwrap(),
            ["1970-01-01T00:00:00Z"]
        );
    }

    #[test]
    fn the_missing_values_of_r_are_told_from_the_others() {
        const NA_REAL: u64 = 0x7ff0_0000_0000_07a2;
        let values = [
            1.0,
            f64::from_bits(NA_REAL),
            f64::NAN,
            f64::from_bits(NA_REAL | (1 << 51)),
        ];
        // As nanoarrow sends them, with every NaN marked as missing.
        let numbers = Float64Array::new(
            values.to_vec().into(),
            Some(NullBuffer::from(vec![true, false, false, false])),
        );
        let as_type = |column: ArrayRef, ty, lossy, from_r| {
            aligner(optional(1, "x", plain(ty)), lossy, from_r)
                .align(&batch(column))
                .map(|b| shown(b.column(0)))
                .map_err(|e| e.to_string())
        };
        use PrimitiveType::{Double, Float, Int, Long};
        let nan_kept = ["1.0", "-", "NaN", "-"];
        assert_eq!(
            as_type(arc(numbers.clone()), Double, false, true).unwrap(),
            nan_kept
        );
        assert_eq!(
            as_type(arc(numbers.clone()), Float, false, true).unwrap(),
            nan_kept
        );
        assert!(
            as_type(arc(numbers.clone()), Int, false, true)
                .unwrap_err()
                .contains("NaN (row 3)")
        );
        assert_eq!(
            as_type(arc(numbers.clone()), Int, true, true).unwrap(),
            ["1", "-", "-", "-"]
        );
        // A null of another Arrow producer is a null.
        assert_eq!(
            as_type(arc(numbers), Double, false, false).unwrap(),
            ["1.0", "-", "-", "-"]
        );

        let least = || arc(Int64Array::from(vec![1, i64::MIN]));
        assert_eq!(as_type(least(), Long, false, true).unwrap(), ["1", "-"]);
        assert_eq!(
            as_type(least(), Long, false, false).unwrap(),
            ["1", "-9223372036854775808"]
        );
    }

    #[test]
    fn text_that_is_not_utf8_is_refused() {
        let bytes = |values: Vec<&[u8]>| {
            let a = BinaryArray::from(values);
            let (offsets, data, nulls) = a.into_parts();
            // As a consumer of a C stream gets it: nobody has looked at the bytes.
            arc(unsafe { StringArray::new_unchecked(offsets, data, nulls) })
        };
        let string = || plain(PrimitiveType::String);
        assert!(aligned(bytes(vec![b"a", "\u{e9}".as_bytes()]), string(), false).is_ok());
        let e = aligned(bytes(vec![b"a", b"caf\xe9"]), string(), false).unwrap_err();
        assert!(e.contains("text that is not UTF-8 (row 2)"), "{e}");
        // Two halves of one character, each in a value of its own.
        let e = aligned(bytes(vec![b"\xc3", b"\xa9"]), string(), false).unwrap_err();
        assert!(e.contains("(row 1)"), "{e}");
    }
}
