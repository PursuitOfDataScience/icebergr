//! Sorting rows by a table's sort order.
//!
//! The order says how the rows of each data file are meant to follow one another. Rows that
//! belong together are then in the same row groups, and a filter reads fewer of them. The
//! comparison is Iceberg's: text by its bytes, and `NaN` as the largest number.

use std::sync::Arc;

use arrow::buffer::NullBuffer;
use arrow::compute::{
    SortColumn, SortOptions, cast, concat, lexsort_to_indices, take_record_batch,
};
use arrow_array::cast::AsArray;
use arrow_array::types::{Float32Type, Float64Type};
use arrow_array::{Array, ArrayRef, RecordBatch, UInt32Array, make_array};
use arrow_schema::{DataType, Field};
use iceberg::spec::{NullOrder, SortDirection, SortOrder};
use iceberg::transform::create_transform_function;
use parquet::arrow::PARQUET_FIELD_ID_META_KEY;

use crate::errors::{RResult, ctx};

const WHAT: &str = "could not sort the data by the table's sort order";

/// The rows of `batch` in the order that `order` asks for, or `None` for an order by
/// something that these rows cannot be compared by, which a later version of Iceberg may
/// have. Rows that are equal keep their order.
pub fn sort_batch(batch: &RecordBatch, order: &SortOrder) -> RResult<Option<RecordBatch>> {
    let Some(keys) = keys(batch, order)? else {
        return Ok(None);
    };
    in_order(keys, batch.num_rows(), order)
        .and_then(|rows| take_record_batch(batch, &rows))
        .map(Some)
        .map_err(|e| ctx(WHAT, e))
}

/// Where to find the rows of `batches` one after another in this order: the number of the batch,
/// and of the row in it. The rows themselves stay where they are. Also returns whether this is
/// the order, for one that `sort_batch()` has nothing for leaves the rows as they are.
pub fn sorted_places(
    batches: &[RecordBatch],
    order: &SortOrder,
) -> RResult<(Vec<(usize, usize)>, bool)> {
    let places = batches.iter().enumerate();
    let places: Vec<(usize, usize)> = places
        .flat_map(|(i, batch)| (0..batch.num_rows()).map(move |row| (i, row)))
        .collect();
    let mut pieces: Vec<Vec<ArrayRef>> = vec![Vec::new(); order.fields.len()];
    for batch in batches {
        let Some(keys) = keys(batch, order)? else {
            return Ok((places, false));
        };
        for (pieces, key) in pieces.iter_mut().zip(keys) {
            // All of them together can have more text than 32 bits can count.
            let key = match key.data_type() {
                DataType::Utf8 => cast(&key, &DataType::Utf8View),
                DataType::Binary => cast(&key, &DataType::BinaryView),
                _ => Ok(key),
            };
            pieces.push(key.map_err(|e| ctx(WHAT, e))?);
        }
    }
    let whole = |pieces: Vec<ArrayRef>| {
        let pieces: Vec<&dyn Array> = pieces.iter().map(|piece| piece.as_ref()).collect();
        concat(&pieces)
    };
    let keys: Result<Vec<ArrayRef>, _> = pieces.into_iter().map(whole).collect();
    let rows = keys.and_then(|keys| in_order(keys, places.len(), order));
    let rows = rows.map_err(|e| ctx(WHAT, e))?;
    let rows = rows.values().iter();
    Ok((rows.map(|row| places[*row as usize]).collect(), true))
}

/// The numbers of `n` rows in the order that `order` asks for, by the values of its fields.
fn in_order(
    keys: Vec<ArrayRef>,
    n: usize,
    order: &SortOrder,
) -> Result<UInt32Array, arrow_schema::ArrowError> {
    let fields = order.fields.iter().zip(keys);
    let mut keys: Vec<SortColumn> = fields
        .map(|(field, values)| SortColumn {
            values,
            options: Some(SortOptions {
                descending: field.direction == SortDirection::Descending,
                nulls_first: field.null_order == NullOrder::First,
            }),
        })
        .collect();
    keys.push(SortColumn {
        values: Arc::new(UInt32Array::from_iter_values(0..n as u32)),
        options: None,
    });
    lexsort_to_indices(&keys, None)
}

/// The values that `order` sorts these rows by, one array for each of its fields.
fn keys(batch: &RecordBatch, order: &SortOrder) -> RResult<Option<Vec<ArrayRef>>> {
    let mut keys = Vec::with_capacity(order.fields.len());
    for field in &order.fields {
        let columns = batch.columns().iter().zip(batch.schema_ref().fields());
        let source = columns.fold(None, |found, (column, f)| {
            found.or_else(|| find(column, f, field.source_id))
        });
        let (Some(source), Ok(transform)) = (source, create_transform_function(&field.transform))
        else {
            return Ok(None);
        };
        let values = transform.transform(source).map_err(|e| ctx(WHAT, e))?;
        keys.push(one_nan(values));
    }
    Ok(Some(keys))
}

/// The same numbers with one sort of `NaN`. The one that R computes has its sign bit set, which
/// would make it the smallest number of all.
fn one_nan(values: ArrayRef) -> ArrayRef {
    match values.data_type() {
        DataType::Float32 => Arc::new(
            values
                .as_primitive::<Float32Type>()
                .unary::<_, Float32Type>(|x| if x.is_nan() { f32::NAN } else { x }),
        ),
        DataType::Float64 => Arc::new(
            values
                .as_primitive::<Float64Type>()
                .unary::<_, Float64Type>(|x| if x.is_nan() { f64::NAN } else { x }),
        ),
        _ => values,
    }
}

/// The column with this field id, or the field of a struct, which is null where the struct is.
fn find(column: &ArrayRef, field: &Field, id: i32) -> Option<ArrayRef> {
    let own = field.metadata().get(PARQUET_FIELD_ID_META_KEY);
    if own.is_some_and(|own| own.parse() == Ok(id)) {
        return Some(column.clone());
    }
    let parent = column.as_struct_opt()?;
    let fields = parent.columns().iter().zip(parent.fields());
    let found = fields.fold(None, |found, (column, f)| {
        found.or_else(|| find(column, f, id))
    })?;
    let nulls = NullBuffer::union(parent.nulls(), found.nulls());
    let found = found.to_data().into_builder().nulls(nulls);
    Some(make_array(found.build().ok()?))
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use arrow_array::types::Int32Type;
    use arrow_array::{Float64Array, Int32Array, StringArray, StructArray};
    use arrow_schema::Schema;
    use iceberg::spec::{SortField, Transform};

    use super::*;

    fn with_id(name: &str, data_type: DataType, id: i32) -> Field {
        let id = HashMap::from([(PARQUET_FIELD_ID_META_KEY.to_string(), id.to_string())]);
        Field::new(name, data_type, true).with_metadata(id)
    }

    fn by(fields: &[(i32, Transform, SortDirection, NullOrder)]) -> SortOrder {
        let mut order = SortOrder::builder();
        for (id, transform, direction, null_order) in fields {
            order.with_sort_field(
                SortField::builder()
                    .source_id(*id)
                    .transform(*transform)
                    .direction(*direction)
                    .null_order(*null_order)
                    .build(),
            );
        }
        order.build_unbound().unwrap()
    }

    /// The numbers of the rows in their new order, which is the same if they come in pieces.
    fn sorted(batch: &RecordBatch, order: &SortOrder) -> Vec<i32> {
        let numbers = |batch: &RecordBatch| {
            let rows = batch.column_by_name("row").unwrap();
            rows.as_primitive::<Int32Type>().values().to_vec()
        };
        let sorted = numbers(&sort_batch(batch, order).unwrap().unwrap());
        let n = batch.num_rows();
        for cut in 0..=n {
            let pieces = [batch.slice(0, cut), batch.slice(cut, n - cut)];
            let (places, known) = sorted_places(&pieces, order).unwrap();
            let places = places.iter().map(|(i, row)| numbers(&pieces[*i])[*row]);
            assert_eq!((places.collect(), known), (sorted.clone(), true));
        }
        sorted
    }

    #[test]
    fn rows_are_in_icebergs_order() {
        use NullOrder::{First, Last};
        use SortDirection::{Ascending, Descending};
        let inner = StructArray::new(
            vec![with_id("n", DataType::Int32, 5)].into(),
            vec![Arc::new(Int32Array::from(vec![4, 3, 2, 1, 0]))],
            Some(vec![true, true, true, false, true].into()),
        );
        let schema = Schema::new(vec![
            with_id("row", DataType::Int32, 1),
            with_id("x", DataType::Float64, 2),
            with_id("s", DataType::Utf8, 3),
            with_id("inner", inner.data_type().clone(), 4),
        ]);
        let batch = RecordBatch::try_new(
            Arc::new(schema),
            vec![
                Arc::new(Int32Array::from(vec![0, 1, 2, 3, 4])),
                Arc::new(Float64Array::from(vec![
                    Some(-f64::NAN),
                    None,
                    Some(-0.0),
                    Some(f64::INFINITY),
                    Some(0.0),
                ])),
                Arc::new(StringArray::from(vec!["b", "B", "\u{e9}", "ba", "b"])),
                Arc::new(inner),
            ],
        )
        .unwrap();
        let identity = Transform::Identity;
        let order = |id, transform, direction, nulls| {
            sorted(&batch, &by(&[(id, transform, direction, nulls)]))
        };
        assert_eq!(order(2, identity, Ascending, First), [1, 2, 4, 3, 0]);
        assert_eq!(order(2, identity, Descending, Last), [0, 3, 4, 2, 1]);
        // By bytes, and the first of two that are equal stays the first, either way.
        assert_eq!(order(3, identity, Ascending, First), [1, 0, 4, 3, 2]);
        assert_eq!(order(3, identity, Descending, First), [2, 3, 0, 4, 1]);
        // The field of a struct that is null is null, whatever is stored there.
        assert_eq!(order(5, identity, Ascending, Last), [4, 2, 1, 0, 3]);
        let truncated = Transform::Truncate(1);
        assert_eq!(order(3, truncated, Ascending, First), [1, 0, 3, 4, 2]);
        let two = by(&[
            (3, truncated, Ascending, First),
            (2, identity, Descending, Last),
        ]);
        assert_eq!(sorted(&batch, &two), [1, 0, 3, 4, 2]);

        let absent = by(&[(9, identity, Ascending, First)]);
        let unknown = by(&[(3, Transform::Unknown, Ascending, First)]);
        for order in [absent, unknown] {
            assert!(sort_batch(&batch, &order).unwrap().is_none());
            let pieces = [batch.slice(0, 2), batch.slice(2, 1)];
            let as_they_are = (vec![(0, 0), (0, 1), (1, 0)], false);
            assert_eq!(sorted_places(&pieces, &order).unwrap(), as_they_are);
        }
    }
}
