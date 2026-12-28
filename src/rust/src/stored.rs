//! What of a row goes into a data file: all of it but what is of the type `unknown`, which
//! format version 3 has for columns that never held a value. Iceberg keeps those out of files,
//! so that such a column can take any type later.

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::{
    Array, ArrayRef, ListArray, MapArray, RecordBatch, RecordBatchOptions, StructArray,
};
use arrow_schema::{ArrowError, DataType, SchemaRef as ArrowSchemaRef};
use iceberg::arrow::schema_to_arrow_schema;
use iceberg::spec::{
    ListType, MapType, NestedField, NestedFieldRef, PrimitiveType, Schema, SchemaRef, StructType,
    Type,
};

use crate::errors::{RResult, ctx};

/// The columns of a table's data files.
#[derive(Clone)]
pub struct Stored {
    schema: SchemaRef,
    /// The same for Arrow, if the rows have more than these.
    fewer: Option<ArrowSchemaRef>,
}

impl Stored {
    /// Of rows that have the columns of `schema`.
    pub fn new(schema: &SchemaRef) -> RResult<Self> {
        let fields = known(schema.as_struct().fields());
        if fields == schema.as_struct().fields() {
            return Ok(Self {
                schema: schema.clone(),
                fewer: None,
            });
        }
        let stored = Schema::builder()
            .with_schema_id(schema.schema_id())
            .with_identifier_field_ids(schema.identifier_field_ids())
            .with_fields(fields)
            .build();
        let failed = |e| ctx("could not work out the columns of the data files", e);
        let stored = stored.map_err(failed)?;
        Ok(Self {
            fewer: Some(schema_to_arrow_schema(&stored).map_err(failed)?.into()),
            schema: stored.into(),
        })
    }

    pub fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    /// The part of these rows that goes into a file.
    pub fn part_of(&self, rows: RecordBatch) -> Result<RecordBatch, ArrowError> {
        let Some(schema) = &self.fewer else {
            return Ok(rows);
        };
        let columns = schema.fields().iter().map(|field| {
            let column = rows.schema_ref().index_of(field.name())?;
            only(rows.column(column), field.data_type())
        });
        let columns = columns.collect::<Result<Vec<_>, _>>()?;
        let options = RecordBatchOptions::new().with_row_count(Some(rows.num_rows()));
        RecordBatch::try_new_with_options(schema.clone(), columns, &options)
    }
}

/// The fields of which files hold something.
fn known(fields: &[NestedFieldRef]) -> Vec<NestedFieldRef> {
    let is_known = |f: &&NestedFieldRef| *f.field_type != Type::Primitive(PrimitiveType::Unknown);
    fields.iter().filter(is_known).map(within).collect()
}

/// A field with those of the fields inside it. What a list or a map is made of has to stay.
fn within(field: &NestedFieldRef) -> NestedFieldRef {
    let field_type = match field.field_type.as_ref() {
        Type::Struct(s) => Type::Struct(StructType::new(known(s.fields()))),
        Type::List(l) => Type::List(ListType::new(within(&l.element_field))),
        Type::Map(m) => Type::Map(MapType::new(within(&m.key_field), within(&m.value_field))),
        _ => return field.clone(),
    };
    Arc::new(NestedField {
        field_type: Box::new(field_type),
        ..field.as_ref().clone()
    })
}

/// A column with those of the fields inside it that the type `to` has.
fn only(column: &ArrayRef, to: &DataType) -> Result<ArrayRef, ArrowError> {
    if column.data_type() == to {
        return Ok(column.clone());
    }
    Ok(match to {
        DataType::Struct(fields) if column.as_struct_opt().is_some() => {
            let from = column.as_struct();
            let of = |name: &String| {
                let at = from.fields().iter().position(|f| f.name() == name);
                at.map(|at| from.column(at))
                    .ok_or_else(|| ArrowError::SchemaError(format!("there is no field {name:?}")))
            };
            let columns = fields.iter().map(|f| only(of(f.name())?, f.data_type()));
            let columns = columns.collect::<Result<Vec<_>, _>>()?;
            let nulls = from.nulls().cloned();
            Arc::new(StructArray::try_new(fields.clone(), columns, nulls)?)
        }
        DataType::List(element) if column.as_list_opt::<i32>().is_some() => {
            let from = column.as_list::<i32>();
            let values = only(from.values(), element.data_type())?;
            let (offsets, nulls) = (from.offsets().clone(), from.nulls().cloned());
            Arc::new(ListArray::try_new(element.clone(), offsets, values, nulls)?)
        }
        DataType::Map(entries, sorted) if column.as_map_opt().is_some() => {
            let from = column.as_map();
            let pairs: ArrayRef = Arc::new(from.entries().clone());
            let pairs = only(&pairs, entries.data_type())?.as_struct().clone();
            let (offsets, nulls) = (from.offsets().clone(), from.nulls().cloned());
            let map = MapArray::try_new(entries.clone(), offsets, pairs, nulls, *sorted)?;
            Arc::new(map)
        }
        _ => column.clone(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{Int32Array, NullArray, new_null_array};
    use iceberg::arrow::arrow_schema_to_schema_auto_assign_ids;

    #[test]
    fn a_column_without_a_type_is_not_in_the_files() {
        let int = |name| Arc::new(arrow_schema::Field::new(name, DataType::Int32, true));
        let none = |name| Arc::new(arrow_schema::Field::new(name, DataType::Null, true));
        let pair = DataType::Struct(vec![int("a"), none("u")].into());
        let list = DataType::List(Arc::new(arrow_schema::Field::new(
            "element",
            pair.clone(),
            true,
        )));
        let fields = [
            ("n", DataType::Int32),
            ("u", DataType::Null),
            ("s", pair),
            ("l", list),
        ];
        let fields = fields.map(|(name, ty)| arrow_schema::Field::new(name, ty, true));
        let arrow = arrow_schema::Schema::new(fields.to_vec());
        let schema: SchemaRef = arrow_schema_to_schema_auto_assign_ids(&arrow)
            .unwrap()
            .into();
        let arrow: ArrowSchemaRef = schema_to_arrow_schema(&schema).unwrap().into();
        let columns = arrow.fields().iter().map(|f| match f.data_type() {
            DataType::Int32 => Arc::new(Int32Array::from(vec![1, 2])) as ArrayRef,
            DataType::Null => Arc::new(NullArray::new(2)),
            ty => new_null_array(ty, 2),
        });
        let rows = RecordBatch::try_new(arrow.clone(), columns.collect()).unwrap();

        let stored = Stored::new(&schema).unwrap();
        let ids =
            |s: &SchemaRef| -> Vec<i32> { s.as_struct().fields().iter().map(|f| f.id).collect() };
        assert_eq!(ids(&schema), [1, 2, 3, 4]);
        assert_eq!(ids(stored.schema()), [1, 3, 4]);
        let part = stored.part_of(rows.clone()).unwrap();
        assert_eq!(part.num_rows(), 2);
        assert_eq!(
            part.schema().field(1).data_type(),
            schema_to_arrow_schema(stored.schema())
                .unwrap()
                .field(1)
                .data_type()
        );
        assert_eq!(part.column(1).as_struct().num_columns(), 1);
        assert_eq!(
            part.column(2)
                .as_list::<i32>()
                .values()
                .as_struct()
                .num_columns(),
            1
        );

        // And nothing is done to rows that have a type for everything.
        let plain = Stored::new(stored.schema()).unwrap();
        assert!(plain.fewer.is_none());
    }
}
