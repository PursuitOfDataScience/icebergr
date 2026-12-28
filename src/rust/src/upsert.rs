//! Upserts: a row of the data takes the place of the one that has the same key, and is added
//! if there is none.
//!
//! The keys of the data are kept in memory, and each row that the table may have for them is
//! looked up there. A scan with the smallest and the largest key as its filter finds the
//! files to look in, of which only the columns of the key are read. The files that have such
//! rows are read once more, to compare the other columns: a row that is already as the data
//! has it is left alone, so the same upsert made twice changes nothing. A column that the data
//! does not have keeps its value, and so does the number that the row has from format version 3
//! on.

use std::collections::HashSet;
use std::hash::{BuildHasher, RandomState};
use std::sync::Arc;

use arrow::compute::{
    SortOptions, filter_record_batch, interleave, interleave_record_batch, not, sort_to_indices,
    take_record_batch,
};
use arrow::row::{RowConverter, Rows, SortField};
use arrow_array::cast::AsArray;
use arrow_array::types::{
    Date32Type, Decimal128Type, Float32Type, Float64Type, Int32Type, Int64Type,
    Time64MicrosecondType, TimestampMicrosecondType, TimestampNanosecondType,
};
use arrow_array::{
    Array, ArrayRef, BooleanArray, RecordBatch, RecordBatchOptions, UInt32Array, new_null_array,
};
use arrow_schema::{ArrowError, DataType, Schema as ArrowSchema, SchemaRef as ArrowSchemaRef};
use extendr_api::prelude::*;
use futures::{FutureExt, TryStreamExt};
use hashbrown::hash_table::{Entry, HashTable};
use iceberg::expr::{Predicate, Reference};
use iceberg::metadata_columns::RESERVED_FIELD_ID_LAST_UPDATED_SEQUENCE_NUMBER;
use iceberg::scan::FileScanTask;
use iceberg::spec::{Datum, PrimitiveType, Schema, SchemaRef, Type};
use roaring::RoaringTreemap;

use crate::align::{Aligner, default_column, show};
use crate::commit::{Written, same_table};
use crate::errors::{RError, RResult, ctx};
use crate::predicate::between;
use crate::rewrite::{
    Changed, FileReader, Goes, Rewrite, Scope, all_or_some, check_rewritable, with_places,
    with_row_ids,
};
use crate::runtime::{Progress, run_all};
use crate::table::{RTable, parse_json};
use crate::write::{Incoming, Joining, Output, Settings, write_all};

/// A row of the data: its batch, and its place in that.
type At = (u32, u32);

/// The columns that tell rows apart.
struct Key {
    /// Them alone.
    schema: SchemaRef,
    converter: RowConverter,
}

impl Key {
    fn new(schema: &Schema, by: &[String]) -> RResult<Self> {
        let fields: Vec<_> = by
            .iter()
            .filter_map(|name| schema.field_by_name(name).cloned())
            .collect();
        let schema = Schema::builder()
            .with_fields(fields)
            .build()
            .map_err(|e| ctx("could not look rows up by these columns", e))?;
        let types = iceberg::arrow::schema_to_arrow_schema(&schema)
            .map_err(|e| ctx("could not look rows up by these columns", e))?;
        let fields = types.fields().iter();
        let converter = RowConverter::new(
            fields
                .map(|f| SortField::new(f.data_type().clone()))
                .collect(),
        )
        .map_err(|e| ctx("could not look rows up by these columns", e))?;
        Ok(Self {
            schema: schema.into(),
            converter,
        })
    }

    /// Its columns in a batch that is as the table holds them.
    fn columns(&self, batch: &RecordBatch) -> Vec<ArrayRef> {
        let fields = self.schema.as_struct().fields().iter();
        fields
            .filter_map(|field| batch.column_by_name(&field.name))
            .map(one_zero)
            .collect()
    }

    fn rows(&self, columns: &[ArrayRef]) -> Result<Rows, ArrowError> {
        self.converter.convert_columns(columns)
    }

    /// The key of a row, for a message.
    fn show(&self, columns: &[ArrayRef], row: usize) -> String {
        let parts = self.schema.as_struct().fields().iter().zip(columns);
        parts
            .map(|(field, column)| format!("{} = {}", field.name, show(column, row)))
            .collect::<Vec<_>>()
            .join(", ")
    }
}

/// The same values with one zero, since 0 and -0 are the same key and not the same bytes.
fn one_zero(column: &ArrayRef) -> ArrayRef {
    match column.data_type() {
        DataType::Float32 => {
            let values = column.as_primitive::<Float32Type>();
            Arc::new(values.unary::<_, Float32Type>(|x| x + 0.0))
        }
        DataType::Float64 => {
            let values = column.as_primitive::<Float64Type>();
            Arc::new(values.unary::<_, Float64Type>(|x| x + 0.0))
        }
        _ => column.clone(),
    }
}

fn is_nan(column: &ArrayRef, row: usize) -> bool {
    match column.data_type() {
        DataType::Float32 => column.as_primitive::<Float32Type>().value(row).is_nan(),
        DataType::Float64 => column.as_primitive::<Float64Type>().value(row).is_nan(),
        _ => false,
    }
}

/// The rows of the data, to be found by their key.
struct Keyed {
    key: Key,
    batches: Vec<RecordBatch>,
    /// The keys of each batch.
    rows: Vec<Rows>,
    places: HashTable<At>,
    hasher: RandomState,
    /// The table's columns, without those that the data brings.
    own: SchemaRef,
    /// Makes whole rows of the data comparable, if every type of it can be compared.
    whole: Option<RowConverter>,
}

impl Keyed {
    /// `batches` are as the table holds them. A key has to have a value, and only one row.
    fn new(batches: Vec<RecordBatch>, own: &SchemaRef, by: &[String]) -> RResult<Self> {
        let key = Key::new(own, by)?;
        let hasher = RandomState::new();
        let mut rows: Vec<Rows> = Vec::with_capacity(batches.len());
        let mut places: HashTable<At> =
            HashTable::with_capacity(batches.iter().map(|b| b.num_rows()).sum());
        let mut before = vec![0usize];
        for (b, batch) in batches.iter().enumerate() {
            let columns = key.columns(batch);
            let start = before[b];
            for (column, field) in columns.iter().zip(key.schema.as_struct().fields()) {
                let missing = |row: &usize| column.is_null(*row) || is_nan(column, *row);
                if let Some(row) = (0..batch.num_rows()).find(missing) {
                    let what = if column.is_null(row) { "NA" } else { "NaN" };
                    return Err(RError::new(format!(
                        "column {:?} is {what} in row {} of the data.\nA row is found in the \
                         table by the values that it has there, so every row needs one.",
                        field.name,
                        start + row + 1
                    )));
                }
            }
            rows.push(
                key.rows(&columns)
                    .map_err(|e| ctx("could not look rows up by these columns", e))?,
            );
            let bytes = |at: &At| rows[at.0 as usize].row(at.1 as usize).data();
            for row in 0..batch.num_rows() {
                let at = (b as u32, row as u32);
                let new = bytes(&at);
                let entry = places.entry(
                    hasher.hash_one(new),
                    |at| bytes(at) == new,
                    |at| hasher.hash_one(bytes(at)),
                );
                match entry {
                    Entry::Vacant(entry) => {
                        entry.insert(at);
                    }
                    Entry::Occupied(entry) => {
                        let (first_batch, first_row) = *entry.get();
                        return Err(RError::new(format!(
                            "the data has more than one row with {}: rows {} and {}.\nOnly one \
                             of them can take the place of the table's.",
                            key.show(&columns, row),
                            before[first_batch as usize] + first_row as usize + 1,
                            start + row + 1
                        )));
                    }
                }
            }
            before.push(start + batch.num_rows());
        }
        let whole = batches.first().and_then(|batch| {
            let schema = batch.schema();
            let fields = schema.fields().iter();
            RowConverter::new(
                fields
                    .map(|f| SortField::new(f.data_type().clone()))
                    .collect(),
            )
            .ok()
        });
        Ok(Self {
            key,
            batches,
            rows,
            places,
            hasher,
            own: own.clone(),
            whole,
        })
    }

    /// Which row of the data each of these keys has, if there is one.
    fn find(&self, columns: &[ArrayRef]) -> Result<Vec<Option<At>>, ArrowError> {
        let bytes = |at: &At| self.rows[at.0 as usize].row(at.1 as usize).data();
        let keys = self.key.rows(columns)?;
        Ok((0..keys.num_rows())
            .map(|row| {
                let key = keys.row(row).data();
                let same = |at: &At| bytes(at) == key;
                self.places.find(self.hasher.hash_one(key), same).copied()
            })
            .collect())
    }

    /// What every row matches that has one of the keys, for a scan to skip files by.
    fn filter(&self) -> RResult<Predicate> {
        let batches: Vec<Vec<ArrayRef>> =
            self.batches.iter().map(|b| self.key.columns(b)).collect();
        let mut filter = Predicate::AlwaysTrue;
        for (i, field) in self.key.schema.as_struct().fields().iter().enumerate() {
            let columns: Vec<&ArrayRef> = batches.iter().map(|columns| &columns[i]).collect();
            if let Type::Primitive(ty) = field.field_type.as_ref()
                && let Some(part) = lies_in(&field.name, ty, &columns)
                    .map_err(|e| ctx("could not look rows up by these columns", e))?
            {
                filter = filter.and(part);
            }
        }
        Ok(filter)
    }

    /// The rows of a file whose key the data has, by their place.
    async fn matches(
        self: Arc<Self>,
        reader: FileReader,
        file: FileScanTask,
        progress: Progress,
    ) -> iceberg::Result<Vec<(u64, At)>> {
        let ids: Vec<i32> = self
            .key
            .schema
            .as_struct()
            .fields()
            .iter()
            .map(|f| f.id)
            .collect();
        let mut aligner =
            Aligner::new(self.key.schema.clone(), false, false).map_err(|e| e.into_iceberg())?;
        let mut found = Vec::new();
        let mut batches = reader.read(file, ids)?;
        while let Some(batch) = batches.try_next().await? {
            progress.made();
            let (batch, places) = with_places(batch)?;
            let batch = aligner.align(&batch).map_err(|e| e.into_iceberg())?;
            let rows = self.find(&self.key.columns(&batch))?;
            let here = places.into_iter().zip(rows);
            found.extend(here.filter_map(|(place, at)| Some((place, at?))));
        }
        Ok(found)
    }

    /// Compare the rows of a file at these places with those of the data.
    async fn compare(
        self: Arc<Self>,
        reader: FileReader,
        file: FileScanTask,
        rows: Vec<(u64, At)>,
        progress: Progress,
    ) -> iceberg::Result<Compared> {
        let given = self.batches[0].schema();
        let ids: Vec<i32> = self.own.as_struct().fields().iter().map(|f| f.id).collect();
        let mut aligner =
            Aligner::new(self.own.clone(), false, false).map_err(|e| e.into_iceberg())?;
        // In the order of the file, as the batches are.
        let mut rows = rows.into_iter().peekable();
        let mut compared = Compared::default();
        let mut batches = reader.read(file, ids)?;
        while let Some(batch) = batches.try_next().await? {
            progress.made();
            let (batch, places) = with_places(batch)?;
            let (mut here, mut there) = (Vec::new(), Vec::new());
            for (row, place) in (0u32..).zip(&places) {
                if let Some((_, at)) = rows.next_if(|(at, _)| at == place) {
                    here.push(row);
                    there.push(at);
                }
            }
            if here.is_empty() {
                continue;
            }
            let batch = aligner.align(&batch).map_err(|e| e.into_iceberg())?;
            let ours = take_record_batch(&batch, &UInt32Array::from(here))?;
            let same: BooleanArray = match &self.whole {
                None => vec![false; there.len()].into(),
                Some(whole) => {
                    let batches: Vec<&RecordBatch> = self.batches.iter().collect();
                    let picks: Vec<_> = there.iter().map(place).collect();
                    let theirs = interleave_record_batch(&batches, &picks)?;
                    let theirs = whole.convert_columns(theirs.columns())?;
                    let ours = with_nulls(&ours, given.clone())?;
                    let ours = whole.convert_columns(ours.columns())?;
                    let same = |row| Some(ours.row(row) == theirs.row(row));
                    (0..there.len()).map(same).collect()
                }
            };
            let of = |wanted: bool| {
                let rows = there.iter().zip(same.values().iter());
                rows.filter(move |(_, same)| *same == wanted)
                    .map(|(at, _)| *at)
            };
            compared.same.extend(of(true));
            if ours.num_columns() > 0 && same.true_count() < same.len() {
                let kept = filter_record_batch(&ours, &not(&same)?)?;
                let columns = kept.schema();
                let lacks = |i: &usize| given.index_of(columns.field(*i).name()).is_err();
                let lacks: Vec<usize> = (0..kept.num_columns()).filter(lacks).collect();
                if !lacks.is_empty() {
                    compared
                        .others
                        .push((of(false).collect(), kept.project(&lacks)?));
                }
            }
        }
        Ok(compared)
    }
}

fn place(at: &At) -> (usize, usize) {
    (at.0 as usize, at.1 as usize)
}

/// What a file has for some rows of the data.
#[derive(Default)]
struct Compared {
    /// Those that are the same there.
    same: Vec<At>,
    /// The others, with the columns that the data does not have.
    others: Vec<(Vec<At>, RecordBatch)>,
}

/// Whole rows for the table, of data that need not have every column.
struct Complete {
    /// The table's columns, and those that the data brings.
    columns: ArrowSchemaRef,
    /// The one of them that says which commit changed a row last. It is this one, which has no
    /// number yet, and null says so.
    changed: Option<usize>,
    /// What the table has in those that the data does not have. The first is a row of what they
    /// hold if nobody says, for rows that are new.
    pieces: Vec<RecordBatch>,
    /// The piece of each row of the data, and its row in that.
    at: Vec<Vec<(usize, usize)>>,
}

impl Complete {
    fn new(
        schema: &Schema,
        batches: &[RecordBatch],
        others: Vec<(Vec<At>, RecordBatch)>,
    ) -> RResult<Self> {
        let failed = |e| ctx("could not put the rows together", e);
        let columns = iceberg::arrow::schema_to_arrow_schema(schema)
            .map_err(|e| ctx("could not put the rows together", e))?;
        let types = schema.as_struct().fields();
        let changed = types
            .iter()
            .position(|column| column.id == RESERVED_FIELD_ID_LAST_UPDATED_SEQUENCE_NUMBER);
        let fields = columns.fields().iter().zip(types);
        let lacks = fields.filter(|(field, _)| batches[0].column_by_name(field.name()).is_none());
        let unsaid: Vec<_> = lacks
            .map(|(field, column)| {
                let default = default_column(column, field.data_type(), 1)?;
                let value = default.unwrap_or_else(|| new_null_array(field.data_type(), 1));
                // Nullable here, since every column can be missing in this row.
                Ok((field.name(), value, true))
            })
            .collect::<RResult<_>>()?;
        let unsaid = if unsaid.is_empty() {
            RecordBatch::new_empty(ArrowSchema::empty().into())
        } else {
            RecordBatch::try_from_iter_with_nullable(unsaid).map_err(failed)?
        };
        let mut pieces = vec![unsaid];
        let mut at: Vec<_> = batches
            .iter()
            .map(|batch| vec![(0, 0); batch.num_rows()])
            .collect();
        for (rows, piece) in others {
            for (row, (batch, place)) in rows.into_iter().enumerate() {
                at[batch as usize][place as usize] = (pieces.len(), row);
            }
            pieces.push(piece);
        }
        Ok(Self {
            columns: columns.into(),
            changed,
            pieces,
            at,
        })
    }

    /// Those rows of batch `b` that are to be written.
    fn rows(&self, b: usize, batch: &RecordBatch, written: &BooleanArray) -> RResult<RecordBatch> {
        let failed = |e| ctx("could not put the rows together", e);
        let given = filter_record_batch(batch, written).map_err(failed)?;
        let picks: Vec<_> = (written.values().iter().zip(&self.at[b]))
            .filter(|(written, _)| *written)
            .map(|(_, at)| *at)
            .collect();
        let columns = self.columns.fields().iter().enumerate().map(|(i, field)| {
            if let Some(column) = given.column_by_name(field.name()) {
                return Ok(column.clone());
            }
            if self.changed == Some(i) {
                return Ok(new_null_array(field.data_type(), given.num_rows()));
            }
            let pieces: Option<Vec<_>> = self
                .pieces
                .iter()
                .map(|piece| piece.column_by_name(field.name()).map(|c| c.as_ref()))
                .collect();
            let missing = || ArrowError::SchemaError(format!("no column {:?}", field.name()));
            interleave(&pieces.ok_or_else(missing)?, &picks)
        });
        let columns = columns.collect::<Result<_, _>>().map_err(failed)?;
        RecordBatch::try_new(self.columns.clone(), columns).map_err(failed)
    }
}

/// The batch with the columns of `schema`, null where it has none.
fn with_nulls(batch: &RecordBatch, schema: ArrowSchemaRef) -> Result<RecordBatch, ArrowError> {
    let rows = batch.num_rows();
    let columns = schema.fields().iter().map(|field| {
        let column = batch.column_by_name(field.name());
        column.map_or_else(|| new_null_array(field.data_type(), rows), Clone::clone)
    });
    let options = RecordBatchOptions::new().with_row_count(Some(rows));
    RecordBatch::try_new_with_options(schema.clone(), columns.collect(), &options)
}

/// How many values a filter lists. iceberg-rust compares each with every row, and with the
/// statistics of every file.
const LISTED: usize = 200;

/// `name` is one of the values in `columns` if these are few, and lies between the smallest
/// and the largest otherwise. `None` for a type that these say nothing about.
fn lies_in(
    name: &str,
    ty: &PrimitiveType,
    columns: &[&ArrayRef],
) -> Result<Option<Predicate>, ArrowError> {
    let mut listed = HashSet::new();
    'all: for column in columns {
        for row in 0..column.len() {
            let Some(value) = datum(ty, column, row) else {
                return Ok(None);
            };
            listed.insert(value);
            if listed.len() > LISTED {
                break 'all;
            }
        }
    }
    let float = matches!(ty, PrimitiveType::Float | PrimitiveType::Double);
    if listed.len() <= LISTED && !float {
        return Ok(Some(Reference::new(name).is_in(listed)));
    }
    let mut range: Option<(Datum, Datum)> = None;
    for column in columns.iter().filter(|column| !column.is_empty()) {
        let end = |descending| {
            let options = SortOptions {
                descending,
                nulls_first: false,
            };
            let first = sort_to_indices(column, Some(options), Some(1))?;
            Ok::<_, ArrowError>(datum(ty, column, first.value(0) as usize))
        };
        let (Some(low), Some(high)) = (end(false)?, end(true)?) else {
            return Ok(None);
        };
        range = Some(match range {
            None => (low, high),
            Some((lowest, highest)) => (
                if low < lowest { low } else { lowest },
                if high > highest { high } else { highest },
            ),
        });
    }
    Ok(range.map(|range| between(name, ty, range)))
}

/// A value of a column that is as the table holds it, for a filter. `None` for bytes, whose
/// order is not the same everywhere, and for TRUE and FALSE, by which no file is skipped.
fn datum(ty: &PrimitiveType, column: &ArrayRef, row: usize) -> Option<Datum> {
    use PrimitiveType as P;
    Some(match ty {
        P::Int => Datum::int(column.as_primitive::<Int32Type>().value(row)),
        P::Long => Datum::long(column.as_primitive::<Int64Type>().value(row)),
        P::Float => Datum::float(column.as_primitive::<Float32Type>().value(row)),
        P::Double => Datum::double(column.as_primitive::<Float64Type>().value(row)),
        P::Decimal { precision, scale } => {
            let digits = column.as_primitive::<Decimal128Type>().value(row);
            Datum::decimal_from_mantissa(digits, *precision, *scale).ok()?
        }
        P::Date => Datum::date(column.as_primitive::<Date32Type>().value(row)),
        P::Time => {
            Datum::time_micros(column.as_primitive::<Time64MicrosecondType>().value(row)).ok()?
        }
        P::Timestamp => {
            Datum::timestamp_micros(column.as_primitive::<TimestampMicrosecondType>().value(row))
        }
        P::Timestamptz => {
            Datum::timestamptz_micros(column.as_primitive::<TimestampMicrosecondType>().value(row))
        }
        P::TimestampNs => {
            Datum::timestamp_nanos(column.as_primitive::<TimestampNanosecondType>().value(row))
        }
        P::TimestamptzNs => {
            Datum::timestamptz_nanos(column.as_primitive::<TimestampNanosecondType>().value(row))
        }
        P::String => Datum::string(column.as_string::<i32>().value(row)),
        _ => return None,
    })
}

/// What the table has for a row of the data.
#[derive(Clone, Copy, PartialEq)]
enum Has {
    Nothing,
    /// A row with this key.
    One,
    /// The same row.
    Same,
    /// Several rows with this key.
    Several,
}

/// Put each row of a stream in the place of the row with the same values in `by`, if
/// `update`, and add those for whose there is none, if `insert`.
#[extendr]
fn rs_table_upsert(
    tbl: ExternalPtr<RTable>,
    stream_addr: &str,
    new_columns_addr: Nullable<String>,
    settings: &str,
    by: Vec<String>,
    update: bool,
    insert: bool,
) -> RResult<List> {
    let what = "could not upsert the rows";
    let settings: Settings = parse_json(settings, "settings")?;
    check_rewritable(&tbl, &settings, "upsert rows into")?;
    let now = same_table(&tbl, what)?;
    let joining = Joining::new(&tbl, &now, new_columns_addr)?;
    let mut rows = Incoming::in_part(stream_addr, &joining.schema, &settings)?;
    let batches = rows.batches().map(|batch| Ok(batch?.0));
    let batches = batches.collect::<RResult<Vec<RecordBatch>>>()?;
    let Some(first) = batches.first() else {
        return Ok(Changed::NOTHING.report(None));
    };
    let lacks = |name: &str| first.column_by_name(name).is_none();
    if let Some(name) = by.iter().find(|name| lacks(name)) {
        return Err(RError::new(format!(
            "the data is missing column {name:?}, by which its rows are to be found in the table."
        )));
    }
    // What the data does not say of a row: a column, and whether a new row needs it to.
    let fields = joining.schema.as_struct().fields().iter();
    let lacking = fields.filter(|field| lacks(&field.name));
    let lacking: Vec<_> = lacking
        .map(|f| (f.name.clone(), f.required && f.write_default.is_none()))
        .collect();
    let metadata = tbl.metadata();
    let own = with_row_ids(metadata, metadata.current_schema())?;
    let keyed = Arc::new(Keyed::new(batches, &own, &by)?);

    let scope = Scope {
        filter: Some(keyed.filter()?),
        ..Scope::everything(&settings.branch)
    };
    let written = Written::new(tbl.table.file_io().clone());
    let change = Rewrite::new(&tbl, &now, &settings, what, scope, &written)?;
    let reader = &change.reader;
    let found = run_all(change.files.clone(), |file, progress| {
        let (found, count) = (keyed.clone(), reader.clone());
        let found = found.matches(reader.clone(), file, progress);
        found.inspect(move |_| count.done_with_one())
    })
    .map_err(|e| ctx(what, e))?;

    let count = |batch: &RecordBatch| vec![Has::Nothing; batch.num_rows()];
    let mut has: Vec<Vec<Has>> = keyed.batches.iter().map(count).collect();
    for (_, (batch, row)) in found.iter().flatten() {
        let has = &mut has[*batch as usize][*row as usize];
        *has = match has {
            Has::Nothing => Has::One,
            _ => Has::Several,
        };
    }
    // The first row of the data for which the table has this.
    let first = |of: Has| {
        let places = has.iter().enumerate().flat_map(|(b, has)| {
            let rows = has.iter().enumerate();
            rows.filter(move |(_, has)| **has == of)
                .map(move |(r, _)| (b, r))
        });
        let (batch, row) = places.into_iter().next()?;
        let columns = keyed.key.columns(&keyed.batches[batch]);
        Some(keyed.key.show(&columns, row))
    };
    if let Some((name, _)) = lacking.first()
        && update
        && let Some(key) = first(Has::Several)
    {
        return Err(RError::new(format!(
            "the table has more than one row with {key}, and the data does not say what the one \
             has in column {name:?} that takes their place.\n\
             Give the data every column of the table."
        )));
    }
    if let Some((name, _)) = lacking.iter().find(|(_, required)| *required)
        && insert
        && let Some(key) = first(Has::Nothing)
    {
        return Err(RError::new(format!(
            "the data is missing column {name:?}, which every row of the table needs, and there \
             is no row with {key} yet."
        )));
    }

    let mut others = Vec::new();
    if update {
        let of = |(_, (batch, row)): &(u64, At)| has[*batch as usize][*row as usize];
        let once = change.files.iter().zip(&found).filter_map(|(file, rows)| {
            let rows: Vec<_> = rows
                .iter()
                .filter(|row| of(row) == Has::One)
                .copied()
                .collect();
            (!rows.is_empty()).then(|| (file.clone(), rows))
        });
        let compared = run_all(once.collect(), |(file, rows), progress| {
            keyed.clone().compare(reader.clone(), file, rows, progress)
        })
        .map_err(|e| ctx(what, e))?;
        for compared in compared {
            for (batch, row) in compared.same {
                has[batch as usize][row as usize] = Has::Same;
            }
            others.extend(compared.others);
        }
    }
    let columns = with_row_ids(metadata, &joining.schema)?;
    let complete = Complete::new(&columns, &keyed.batches, others)?;
    let goes = change.files.iter().zip(&found).map(|(file, rows)| {
        if !update {
            return Goes::Nothing;
        }
        let gone = rows
            .iter()
            .filter(|(_, (batch, row))| has[*batch as usize][*row as usize] != Has::Same)
            .map(|(place, _)| *place);
        let records = file.record_count().filter(|_| file.deletes().is_empty());
        all_or_some(RoaringTreemap::from_iter(gone), records)
    });
    let goes: Vec<Goes> = goes.collect();

    let written_rows = |has: Has| match has {
        Has::Nothing => insert,
        Has::Same => false,
        Has::One | Has::Several => update,
    };
    let output = Output::new(&tbl.table, columns, &settings, &written)?;
    let whole = keyed.batches.len() == 1;
    let rows = keyed.batches.iter().zip(&has).enumerate();
    let rows = rows.filter_map(|(b, (batch, has))| {
        let these: BooleanArray = has.iter().map(|has| Some(written_rows(*has))).collect();
        (these.true_count() > 0).then(|| Ok((complete.rows(b, batch, &these)?, whole)))
    });
    let new = write_all(rows, &output, &tbl.table, &settings).map_err(|e| written.remove(e))?;

    let total = |of: &[Has]| {
        let has = has.iter().flatten();
        has.filter(|has| of.contains(has)).count() as u64
    };
    let new_keys = total(&[Has::Nothing]);
    let known = total(&[Has::One, Has::Several]);
    Ok(change.commit(goes, new, Some(&joining))?.report([
        ("added", if insert { new_keys } else { 0 }),
        ("updated", if update { known } else { 0 }),
        ("unchanged", total(&[Has::Same])),
        (
            "ignored",
            if insert { 0 } else { new_keys } + if update { 0 } else { known },
        ),
    ]))
}

extendr_module! {
    mod upsert;
    fn rs_table_upsert;
}
