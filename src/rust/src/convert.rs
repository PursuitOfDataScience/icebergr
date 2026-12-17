//! Arrow types R cannot hold, converted to ones it can, and back.
//!
//! iceberg-rust reads Iceberg `uuid` and `fixed[n]` columns as Arrow
//! `FixedSizeBinary`, and nanoarrow has no R conversion for that type at all:
//! a table with a uuid column, common in event data Spark and Flink write,
//! could not be collected unless the column was left out. So before a batch
//! reaches R, a uuid becomes its canonical hyphenated string and a `fixed[n]`
//! becomes plain binary (a `blob` in R), at every depth. The raw Arrow stream
//! (`as_nanoarrow_array_stream()`) is left exactly as Iceberg types it, for
//! consumers such as arrow and DuckDB that read `FixedSizeBinary` natively.
//!
//! Iceberg's metadata columns (`_file`, `_spec_id`) arrive run-end encoded,
//! since each holds one value per file. Neither nanoarrow's R conversion nor
//! every Arrow consumer reads that encoding, and it is an artefact of how
//! iceberg-rust builds a constant column rather than a type Iceberg defines, so
//! it is decoded to the plain values type on both paths.
//!
//! On the way in, a character column bound for a `uuid` column is parsed, and a
//! malformed value refuses the append before anything is written.

use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::builder::FixedSizeBinaryBuilder;
use arrow_array::cast::AsArray;
use arrow_array::{
    Array, ArrayRef, LargeListArray, ListArray, MapArray, RecordBatch, StringArray, StructArray,
};
use arrow_schema::{
    ArrowError, DataType, Field, FieldRef, Fields, Schema as ArrowSchema, SchemaRef,
};
use iceberg::spec::{PrimitiveType, Schema, Type};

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
        .any(|k| field.metadata().contains_key(*k))
}

fn field_id(field: &Field) -> Option<i32> {
    field.metadata().get(FIELD_ID)?.parse().ok()
}

/// Which fields, at any depth, need converting for R, by Iceberg field id.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    Uuid,
    Fixed,
}

/// Converts batches from iceberg-rust's Arrow types to ones their consumer can
/// read: run-end encoding is always decoded, and with `for_r` the uuid and
/// fixed columns nanoarrow cannot turn into R vectors are converted too.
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
        // A variant arrives as its own Arrow encoding, which nanoarrow reads
        // as a struct of binaries; there is nothing to rewrite here.
        _ => {}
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
            _ => None,
        }
    }

    /// The field as it will be after conversion.
    fn convert_field(&self, field: &Field) -> Field {
        let data_type = match (self.kind_of(field), field.data_type()) {
            (Some(Kind::Uuid), _) => DataType::Utf8,
            (Some(Kind::Fixed), _) => DataType::Binary,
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
            (Some(Kind::Fixed), _) => arrow_cast::cast(array, &DataType::Binary),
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

/// Parse a string column into the 16-byte form of Iceberg's `uuid`.
///
/// Every value is checked, and the first that is not a uuid is reported with
/// its row, so a typo refuses the append rather than writing garbage bytes.
pub fn strings_to_uuid(array: &ArrayRef, column: &str) -> Result<ArrayRef, String> {
    let strings = arrow_cast::cast(array, &DataType::Utf8).map_err(|e| e.to_string())?;
    let strings = strings.as_string::<i32>();
    let mut builder = FixedSizeBinaryBuilder::with_capacity(strings.len(), 16);
    for i in 0..strings.len() {
        if strings.is_null(i) {
            builder.append_null();
            continue;
        }
        let text = strings.value(i);
        let parsed = uuid::Uuid::parse_str(text.trim()).map_err(|_| {
            format!(
                "column {column:?} is a uuid column, and row {} holds {text:?}, which is \
                 not a uuid",
                i + 1
            )
        })?;
        builder
            .append_value(parsed.as_bytes())
            .map_err(|e| e.to_string())?;
    }
    Ok(Arc::new(builder.finish()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::FixedSizeBinaryArray;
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
    fn run_end_encoding_is_decoded_on_both_paths() {
        use arrow_array::types::Int32Type;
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

    #[test]
    fn a_malformed_uuid_names_its_row() {
        let col: ArrayRef = Arc::new(StringArray::from(vec![
            Some("f79c3e09-677c-4bbd-a479-3f349cb785e7"),
            None,
            Some("not-a-uuid"),
        ]));
        let err = strings_to_uuid(&col, "id").unwrap_err();
        assert!(err.contains("row 3"), "{err}");
        let ok: ArrayRef = Arc::new(StringArray::from(vec![Some(
            "F79C3E09677C4BBDA4793F349CB785E7",
        )]));
        let parsed = strings_to_uuid(&ok, "id").unwrap();
        assert_eq!(parsed.as_fixed_size_binary().value(0)[0], 0xf7);
    }
}
