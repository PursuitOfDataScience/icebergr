//! Sorting rows by a table's sort order.
//!
//! The order says how the rows of each data file are meant to follow one another. Rows that
//! belong together are then in the same row groups, and a filter reads fewer of them. The
//! comparison is Iceberg's: text by its bytes, and `NaN` as the largest number.

use std::sync::Arc;

use arrow::buffer::NullBuffer;
use arrow::compute::{SortColumn, SortOptions, lexsort_to_indices, take_record_batch};
use arrow_array::cast::AsArray;
use arrow_array::types::{Float32Type, Float64Type};
use arrow_array::{Array, ArrayRef, RecordBatch, UInt32Array, make_array};
use arrow_schema::{DataType, Field};
use iceberg::spec::{NullOrder, SortDirection, SortOrder};
use iceberg::transform::create_transform_function;
use parquet::arrow::PARQUET_FIELD_ID_META_KEY;

use crate::errors::{RResult, ctx};

/// The rows of `batch` in the order that `order` asks for, or `None` for an order by
/// something that these rows cannot be compared by, which a later version of Iceberg may
/// have. Rows that are equal keep their order.
pub fn sort_batch(batch: &RecordBatch, order: &SortOrder) -> RResult<Option<RecordBatch>> {
    let mut keys = Vec::with_capacity(order.fields.len() + 1);
    for field in &order.fields {
        let columns = batch.columns().iter().zip(batch.schema_ref().fields());
        let source = columns.fold(None, |found, (column, f)| {
            found.or_else(|| find(column, f, field.source_id))
        });
        let (Some(source), Ok(transform)) = (source, create_transform_function(&field.transform))
        else {
            return Ok(None);
        };
        let values = transform
            .transform(source)
            .map_err(|e| ctx("could not sort the data by the table's sort order", e))?;
        keys.push(SortColumn {
            values: one_nan(values),
            options: Some(SortOptions {
                descending: field.direction == SortDirection::Descending,
                nulls_first: field.null_order == NullOrder::First,
            }),
        });
    }
    let rows = batch.num_rows() as u32;
    keys.push(SortColumn {
        values: Arc::new(UInt32Array::from_iter_values(0..rows)),
        options: None,
    });
    lexsort_to_indices(&keys, None)
        .and_then(|rows| take_record_batch(batch, &rows))
        .map(Some)
        .map_err(|e| ctx("could not sort the data by the table's sort order", e))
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

    /// The numbers of the rows in their new order.
    fn sorted(batch: &RecordBatch, order: &SortOrder) -> Vec<i32> {
        let sorted = sort_batch(batch, order).unwrap().unwrap();
        let rows = sorted.column_by_name("row").unwrap();
        rows.as_primitive::<Int32Type>().values().to_vec()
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
        assert!(sort_batch(&batch, &absent).unwrap().is_none());
        let unknown = by(&[(3, Transform::Unknown, Ascending, First)]);
        assert!(sort_batch(&batch, &unknown).unwrap().is_none());
    }
}
