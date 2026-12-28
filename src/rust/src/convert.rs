//! Arrow types R cannot hold, converted to ones it can.
//!
//! iceberg-rust reads Iceberg `uuid` and `fixed[n]` columns as Arrow
//! `FixedSizeBinary`, and nanoarrow has no R conversion for that type at all:
//! a table with a uuid column, common in event data Spark and Flink write,
//! could not be collected unless the column was left out. So before a batch
//! reaches R, a uuid becomes its canonical hyphenated string and a `fixed[n]`
//! becomes plain binary (a `blob` in R), at every depth. A variant becomes JSON text;
//! see variant.rs. A column of the type `unknown` holds nothing but `NA`. The raw Arrow stream (`as_nanoarrow_array_stream()`) is left exactly
//! as Iceberg types it, for consumers such as arrow and DuckDB that read
//! `FixedSizeBinary` natively.
//!
//! Iceberg's metadata columns (`_file`, `_spec_id`) arrive run-end encoded,
//! since each holds one value per file. Neither nanoarrow's R conversion nor
//! every Arrow consumer reads that encoding, and it is an artefact of how
//! iceberg-rust builds a constant column rather than a type Iceberg defines, so
//! it is decoded to the plain values type on both paths.
//!
//! Two sorts of values have no counterpart in R: text with a NUL in it, which is an
//! error here because R would raise one that names no column, and the smallest `int`
//! and `long`, which are how R writes `NA`.

use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{ArrowPrimitiveType, Int32Type, Int64Type};
use arrow_array::{
    Array, ArrayRef, ArrowNativeTypeOp, GenericStringArray, LargeListArray, ListArray, MapArray,
    OffsetSizeTrait, PrimitiveArray, RecordBatch, StringArray, StructArray, new_null_array,
};
use arrow_schema::{
    ArrowError, DataType, Field, FieldRef, Fields, Schema as ArrowSchema, SchemaRef,
};
use iceberg::spec::{PrimitiveType, Schema, Type};

use crate::errors::{RError, RResult};
use crate::variant::{is_variant, to_json};

/// The Arrow metadata key carrying a field's Iceberg id.
const FIELD_ID: &str = "PARQUET:field_id";

/// Arrow's extension-type metadata keys. parquet-rs tags `_pos` as the
/// extension `parquet.virtual.row_number`, which nanoarrow does not know and
/// warns about on every read; R gets the storage type either way, so for R the
/// tag is dropped.
const EXTENSION_KEYS: [&str; 2] = ["ARROW:extension:name", "ARROW:extension:metadata"];

fn has_extension(field: &Field) -> bool {
    EXTENSION_KEYS
        .iter()
        .any(|k| field.metadata().contains_key(k))
}

fn field_id(field: &Field) -> Option<i32> {
    field.metadata().get(FIELD_ID)?.parse().ok()
}

/// Which fields, at any depth, need converting for R, by Iceberg field id.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    Uuid,
    Fixed,
    Variant,
    /// Has no type, and so no values. In R that is a column of `NA`.
    Unknown,
}

/// Converts batches from iceberg-rust's Arrow types to ones their consumer can
/// read: run-end encoding is always decoded, and with `for_r` the uuid, fixed and
/// variant columns nanoarrow cannot turn into R vectors are converted too.
#[derive(Debug, Clone)]
pub struct ForR {
    kinds: HashMap<i32, Kind>,
    for_r: bool,
}

fn collect_kinds(ty: &Type, id: i32, out: &mut HashMap<i32, Kind>) {
    match ty {
        Type::Primitive(PrimitiveType::Uuid) => {
            out.insert(id, Kind::Uuid);
        }
        Type::Primitive(PrimitiveType::Fixed(_)) => {
            out.insert(id, Kind::Fixed);
        }
        Type::Primitive(_) => {}
        Type::Struct(s) => {
            for f in s.fields() {
                collect_kinds(&f.field_type, f.id, out);
            }
        }
        Type::List(l) => collect_kinds(&l.element_field.field_type, l.element_field.id, out),
        Type::Map(m) => {
            collect_kinds(&m.key_field.field_type, m.key_field.id, out);
            collect_kinds(&m.value_field.field_type, m.value_field.id, out);
        }
        // Known by what Arrow says of it.
        Type::Variant(_) => {}
    }
}

impl ForR {
    /// A converter for batches read with `schema`. Checking a batch costs one
    /// pass over its top-level fields, and a batch with nothing to convert is
    /// passed through untouched.
    pub fn new(schema: &Schema, for_r: bool) -> Self {
        let mut kinds = HashMap::new();
        if for_r {
            for f in schema.as_struct().fields() {
                collect_kinds(&f.field_type, f.id, &mut kinds);
            }
        }
        Self { kinds, for_r }
    }

    fn kind_of(&self, field: &Field) -> Option<Kind> {
        match field.data_type() {
            // Only when converting for R: the raw stream keeps
            // FixedSizeBinary, which Arrow consumers read natively.
            DataType::FixedSizeBinary(_) if self.for_r => {
                Some(match field_id(field).and_then(|id| self.kinds.get(&id)) {
                    Some(k) => *k,
                    // No id to go by, as inside `_partition`: a fixed-width
                    // binary is at least bytes, and calling it a uuid could
                    // misreport a fixed[16] hash.
                    None => Kind::Fixed,
                })
            }
            DataType::Struct(_) if self.for_r && is_variant(field) => Some(Kind::Variant),
            DataType::Null if self.for_r => Some(Kind::Unknown),
            _ => None,
        }
    }

    /// The field as it will be after conversion.
    fn convert_field(&self, field: &Field) -> Field {
        let data_type = match (self.kind_of(field), field.data_type()) {
            (Some(Kind::Uuid | Kind::Variant), _) => DataType::Utf8,
            (Some(Kind::Fixed), _) => DataType::Binary,
            (Some(Kind::Unknown), _) => DataType::Boolean,
            (None, DataType::RunEndEncoded(_, values)) => {
                return self
                    .convert_field(&field.clone().with_data_type(values.data_type().clone()));
            }
            (None, DataType::Struct(children)) => DataType::Struct(self.convert_fields(children)),
            (None, DataType::List(child)) => DataType::List(Arc::new(self.convert_field(child))),
            (None, DataType::LargeList(child)) => {
                DataType::LargeList(Arc::new(self.convert_field(child)))
            }
            (None, DataType::Map(entries, sorted)) => {
                DataType::Map(Arc::new(self.convert_field(entries)), *sorted)
            }
            (None, other) => other.clone(),
        };
        let field = field.clone().with_data_type(data_type);
        if self.for_r && has_extension(&field) {
            let mut metadata = field.metadata().clone();
            for k in EXTENSION_KEYS {
                metadata.remove(k);
            }
            field.with_metadata(metadata)
        } else {
            field
        }
    }

    fn convert_fields(&self, fields: &Fields) -> Fields {
        fields
            .iter()
            .map(|f| Arc::new(self.convert_field(f)) as FieldRef)
            .collect()
    }

    pub fn convert_schema(&self, schema: &SchemaRef) -> SchemaRef {
        Arc::new(ArrowSchema::new_with_metadata(
            self.convert_fields(schema.fields()),
            schema.metadata().clone(),
        ))
    }

    fn convert_array(&self, array: &ArrayRef, field: &Field) -> Result<ArrayRef, ArrowError> {
        match (self.kind_of(field), field.data_type()) {
            (Some(Kind::Uuid), _) => uuid_to_strings(array),
            (Some(Kind::Variant), _) => to_json(array),
            (Some(Kind::Fixed), _) => arrow_cast::cast(array, &DataType::Binary),
            (Some(Kind::Unknown), _) => Ok(new_null_array(&DataType::Boolean, array.len())),
            (None, DataType::RunEndEncoded(_, values)) => {
                let plain = arrow_cast::cast(array, values.data_type())?;
                self.convert_array(
                    &plain,
                    &field.clone().with_data_type(values.data_type().clone()),
                )
            }
            (None, DataType::Struct(children)) => {
                let s = array.as_struct();
                let columns = s
                    .columns()
                    .iter()
                    .zip(children.iter())
                    .map(|(c, f)| self.convert_array(c, f))
                    .collect::<Result<Vec<_>, _>>()?;
                Ok(Arc::new(StructArray::try_new(
                    self.convert_fields(children),
                    columns,
                    s.nulls().cloned(),
                )?))
            }
            (None, DataType::List(child)) => {
                let l = array.as_list::<i32>();
                let values = self.convert_array(l.values(), child)?;
                Ok(Arc::new(ListArray::try_new(
                    Arc::new(self.convert_field(child)),
                    l.offsets().clone(),
                    values,
                    l.nulls().cloned(),
                )?))
            }
            (None, DataType::LargeList(child)) => {
                let l = array.as_list::<i64>();
                let values = self.convert_array(l.values(), child)?;
                Ok(Arc::new(LargeListArray::try_new(
                    Arc::new(self.convert_field(child)),
                    l.offsets().clone(),
                    values,
                    l.nulls().cloned(),
                )?))
            }
            (None, DataType::Map(entries_field, sorted)) => {
                let m = array.as_map();
                let entries: ArrayRef = Arc::new(m.entries().clone());
                let converted = self.convert_array(&entries, entries_field)?;
                Ok(Arc::new(MapArray::try_new(
                    Arc::new(self.convert_field(entries_field)),
                    m.offsets().clone(),
                    converted.as_struct().clone(),
                    m.nulls().cloned(),
                    *sorted,
                )?))
            }
            _ => Ok(array.clone()),
        }
    }

    /// Whether anything in a batch of this schema would change.
    fn touches(&self, field: &Field) -> bool {
        if self.kind_of(field).is_some() || (self.for_r && has_extension(field)) {
            return true;
        }
        match field.data_type() {
            DataType::RunEndEncoded(..) => true,
            DataType::Struct(children) => children.iter().any(|c| self.touches(c)),
            DataType::List(c) | DataType::LargeList(c) | DataType::Map(c, _) => self.touches(c),
            _ => false,
        }
    }

    pub fn convert_batch(&self, batch: RecordBatch) -> Result<RecordBatch, ArrowError> {
        let schema = batch.schema();
        if !schema.fields().iter().any(|f| self.touches(f)) {
            return Ok(batch);
        }
        let columns = batch
            .columns()
            .iter()
            .zip(schema.fields().iter())
            .map(|(c, f)| self.convert_array(c, f))
            .collect::<Result<Vec<_>, _>>()?;
        RecordBatch::try_new(self.convert_schema(&schema), columns)
    }

    /// Look for values that R has no way to write: an error for text, and for integers the
    /// names of their columns, each with its type.
    pub fn check(&self, batch: &RecordBatch) -> RResult<Vec<(String, &'static str)>> {
        let mut found = Vec::new();
        if self.for_r {
            for (column, field) in batch.columns().iter().zip(batch.schema_ref().fields()) {
                unwritable(column, field.name(), &mut found);
            }
        }
        if let Some((column, _)) = found.iter().find(|(_, ty)| *ty == "string") {
            return Err(RError::new(format!(
                "column {column:?} holds text with a NUL byte, which R has no way to store.\n\
                 Read the others, with the `select` of icebergr_scan(). An Arrow stream has \
                 the text as it is: nanoarrow::as_nanoarrow_array_stream(scan)."
            )));
        }
        Ok(found)
    }
}

/// Add the columns with a value that R has no way to write to `found`: `array`, which is
/// called `path`, or those inside it.
fn unwritable(array: &ArrayRef, path: &str, found: &mut Vec<(String, &'static str)>) {
    let mut inside = |name: &str, array: &ArrayRef| {
        unwritable(array, &format!("{path}.{name}"), found);
    };
    let (yes, ty) = match array.data_type() {
        DataType::Utf8 => (has_nul(array.as_string::<i32>()), "string"),
        DataType::LargeUtf8 => (has_nul(array.as_string::<i64>()), "string"),
        DataType::Int32 => (has_smallest(array.as_primitive::<Int32Type>()), "int"),
        DataType::Int64 => (has_smallest(array.as_primitive::<Int64Type>()), "long"),
        DataType::Struct(fields) => {
            for (field, column) in fields.iter().zip(array.as_struct().columns()) {
                inside(field.name(), column);
            }
            return;
        }
        // Only what the rows here hold: a scan's limit can have cut others off.
        DataType::List(_) => {
            let list = array.as_list::<i32>();
            let (first, last) = (list.offsets()[0], list.offsets()[list.len()]);
            let elements = list.values().slice(first as usize, (last - first) as usize);
            inside("element", &elements);
            return;
        }
        DataType::Map(..) => {
            let map = array.as_map();
            let (first, last) = (map.offsets()[0], map.offsets()[map.len()]);
            let pairs = map.entries().slice(first as usize, (last - first) as usize);
            inside("key", pairs.column(0));
            inside("value", pairs.column(1));
            return;
        }
        _ => return,
    };
    if yes {
        found.push((path.to_string(), ty));
    }
}

fn has_nul<O: OffsetSizeTrait>(text: &GenericStringArray<O>) -> bool {
    let offsets = text.value_offsets();
    let (first, last) = (offsets[0].as_usize(), offsets[text.len()].as_usize());
    // The bytes of all rows at once, which is nearly always the end of it.
    text.value_data()[first..last].contains(&0) && text.iter().flatten().any(|s| s.contains('\0'))
}

fn has_smallest<T: ArrowPrimitiveType>(numbers: &PrimitiveArray<T>) -> bool
where
    T::Native: PartialEq,
{
    let smallest = T::Native::MIN_TOTAL_ORDER;
    numbers.values().contains(&smallest) && numbers.iter().any(|n| n == Some(smallest))
}

/// A `FixedSizeBinary(16)` column of uuids as canonical lowercase strings.
fn uuid_to_strings(array: &ArrayRef) -> Result<ArrayRef, ArrowError> {
    let fixed = array.as_fixed_size_binary();
    let out: StringArray = (0..fixed.len())
        .map(|i| {
            if fixed.is_null(i) {
                Ok(None)
            } else {
                uuid::Uuid::from_slice(fixed.value(i))
                    .map(|u| Some(u.hyphenated().to_string()))
                    .map_err(|e| ArrowError::CastError(format!("not a uuid: {e}")))
            }
        })
        .collect::<Result<_, _>>()?;
    Ok(Arc::new(out))
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{FixedSizeBinaryArray, NullArray};
    use iceberg::spec::{NestedField, StructType};

    fn with_id(field: Field, id: i32) -> Field {
        field.with_metadata(HashMap::from([(FIELD_ID.to_string(), id.to_string())]))
    }

    #[test]
    fn a_uuid_reads_as_its_canonical_string_and_fixed_as_bytes() {
        let schema = Schema::builder()
            .with_fields(vec![
                Arc::new(NestedField::optional(
                    1,
                    "u",
                    Type::Primitive(PrimitiveType::Uuid),
                )),
                Arc::new(NestedField::optional(
                    2,
                    "f",
                    Type::Primitive(PrimitiveType::Fixed(16)),
                )),
            ])
            .build()
            .unwrap();
        let conv = ForR::new(&schema, true);
        let id = uuid::Uuid::parse_str("F79C3E09-677C-4BBD-A479-3F349CB785E7").unwrap();
        let col: ArrayRef = Arc::new(
            FixedSizeBinaryArray::try_from_sparse_iter_with_size(
                vec![Some(id.as_bytes().to_vec()), None].into_iter(),
                16,
            )
            .unwrap(),
        );
        let arrow = Arc::new(ArrowSchema::new(vec![
            with_id(Field::new("u", DataType::FixedSizeBinary(16), true), 1),
            with_id(Field::new("f", DataType::FixedSizeBinary(16), true), 2),
        ]));
        let batch = RecordBatch::try_new(arrow, vec![col.clone(), col]).unwrap();
        let out = conv.convert_batch(batch).unwrap();
        let u = out.column(0).as_string::<i32>();
        assert_eq!(u.value(0), "f79c3e09-677c-4bbd-a479-3f349cb785e7");
        assert!(u.is_null(1));
        assert_eq!(out.column(1).data_type(), &DataType::Binary);
        assert_eq!(out.column(1).as_binary::<i32>().value(0), id.as_bytes());
    }

    #[test]
    fn nested_uuids_are_converted_too() {
        let inner = StructType::new(vec![Arc::new(NestedField::optional(
            3,
            "id",
            Type::Primitive(PrimitiveType::Uuid),
        ))]);
        let schema = Schema::builder()
            .with_fields(vec![Arc::new(NestedField::optional(
                1,
                "s",
                Type::Struct(inner),
            ))])
            .build()
            .unwrap();
        let conv = ForR::new(&schema, true);
        let child = with_id(Field::new("id", DataType::FixedSizeBinary(16), true), 3);
        let fixed: ArrayRef =
            Arc::new(FixedSizeBinaryArray::try_from_iter(vec![[7u8; 16]].into_iter()).unwrap());
        let s: ArrayRef = Arc::new(
            StructArray::try_new(Fields::from(vec![child.clone()]), vec![fixed], None).unwrap(),
        );
        let arrow = Arc::new(ArrowSchema::new(vec![with_id(
            Field::new("s", DataType::Struct(Fields::from(vec![child])), true),
            1,
        )]));
        let out = conv
            .convert_batch(RecordBatch::try_new(arrow, vec![s]).unwrap())
            .unwrap();
        let inner = out
            .column(0)
            .as_struct()
            .column(0)
            .as_string::<i32>()
            .value(0)
            .to_string();
        assert_eq!(inner, "07070707-0707-0707-0707-070707070707");
    }

    #[test]
    fn a_column_without_a_type_is_one_of_na() {
        let none = || Field::new("u", DataType::Null, true);
        let inner = StructArray::from(vec![(
            Arc::new(none()) as FieldRef,
            Arc::new(NullArray::new(2)) as ArrayRef,
        )]);
        let fields = vec![
            none(),
            Field::new("st", DataType::Struct(vec![none()].into()), true),
        ];
        let columns: Vec<ArrayRef> = vec![Arc::new(NullArray::new(2)), Arc::new(inner)];
        let batch = RecordBatch::try_new(Arc::new(ArrowSchema::new(fields)), columns).unwrap();
        let schema = Schema::builder().build().unwrap();
        let out = ForR::new(&schema, true)
            .convert_batch(batch.clone())
            .unwrap();
        let given = [out.column(0), out.column(1).as_struct().column(0)];
        for column in given {
            assert_eq!(column.data_type(), &DataType::Boolean);
            assert_eq!(column.null_count(), 2);
        }
        let raw = ForR::new(&schema, false).convert_batch(batch).unwrap();
        assert_eq!(raw.column(0).data_type(), &DataType::Null);
    }

    #[test]
    fn the_raw_stream_keeps_fixed_width_binary() {
        let schema = Schema::builder()
            .with_fields(vec![Arc::new(NestedField::optional(
                1,
                "u",
                Type::Primitive(PrimitiveType::Uuid),
            ))])
            .build()
            .unwrap();
        let conv = ForR::new(&schema, false);
        let col: ArrayRef =
            Arc::new(FixedSizeBinaryArray::try_from_iter(vec![[1u8; 16]].into_iter()).unwrap());
        let arrow = Arc::new(ArrowSchema::new(vec![with_id(
            Field::new("u", DataType::FixedSizeBinary(16), true),
            1,
        )]));
        let out = conv
            .convert_batch(RecordBatch::try_new(arrow, vec![col]).unwrap())
            .unwrap();
        assert_eq!(out.column(0).data_type(), &DataType::FixedSizeBinary(16));
    }

    #[test]
    fn what_r_has_no_way_to_write_is_found_in_the_rows_that_are_read() {
        use arrow_array::{Int32Array, Int64Array};
        let conv = ForR::new(&Schema::builder().build().unwrap(), true);
        let text: ArrayRef = Arc::new(StringArray::from(vec!["a", "b\0c", "d"]));
        let int: ArrayRef = Arc::new(Int32Array::from(vec![Some(i32::MIN), None, Some(1)]));
        let batch = RecordBatch::try_from_iter(vec![("s", text), ("n", int.clone())]).unwrap();
        let said = conv.check(&batch).unwrap_err().to_string();
        assert!(
            said.starts_with("column \"s\" holds text with a NUL byte"),
            "{said}"
        );
        let n = |batch: &RecordBatch| conv.check(batch).unwrap();
        assert_eq!(n(&batch.slice(0, 1)), [("n".to_string(), "int")]);
        assert_eq!(n(&batch.slice(2, 1)), []);
        // For another consumer, both are values like any other.
        let raw = ForR::new(&Schema::builder().build().unwrap(), false);
        assert_eq!(raw.check(&batch).unwrap(), []);

        // A null is one whatever lies beneath it, and a list has only the rows it shows.
        let hidden = Int64Array::new(vec![i64::MIN, 7].into(), Some(vec![false, true].into()));
        let of = |ty| Arc::new(Field::new("element", ty, true));
        let longs = ListArray::new(
            of(DataType::Int64),
            arrow::buffer::OffsetBuffer::new(vec![0, 1, 2].into()),
            Arc::new(hidden),
            None,
        );
        let ints = ListArray::new(
            of(DataType::Int32),
            arrow::buffer::OffsetBuffer::new(vec![0, 1, 3].into()),
            int,
            None,
        );
        let columns: Vec<(&str, ArrayRef)> = vec![("l", Arc::new(longs)), ("i", Arc::new(ints))];
        let batch = RecordBatch::try_from_iter(columns).unwrap();
        assert_eq!(n(&batch), [("i.element".to_string(), "int")]);
        assert_eq!(n(&batch.slice(1, 1)), []);
    }

    #[test]
    fn run_end_encoding_is_decoded_on_both_paths() {
        use arrow_array::{Int32Array, RunArray};
        let schema = Schema::builder().build().unwrap();
        let values = StringArray::from(vec!["a.parquet", "b.parquet"]);
        let ree = RunArray::<Int32Type>::try_new(&Int32Array::from(vec![2, 5]), &values).unwrap();
        let col: ArrayRef = Arc::new(ree);
        let arrow = Arc::new(ArrowSchema::new(vec![Field::new(
            "_file",
            col.data_type().clone(),
            false,
        )]));
        for for_r in [true, false] {
            let out = ForR::new(&schema, for_r)
                .convert_batch(RecordBatch::try_new(arrow.clone(), vec![col.clone()]).unwrap())
                .unwrap();
            let files = out.column(0).as_string::<i32>();
            assert_eq!(files.len(), 5);
            assert_eq!(files.value(1), "a.parquet");
            assert_eq!(files.value(4), "b.parquet");
            assert_eq!(out.schema().field(0).data_type(), &DataType::Utf8);
        }
    }
}
