//! A checksum of the rows of a scan that does not depend on their order, for a citation.
//!
//! Every later version of this package has to find the same one, whatever arrow-rs does by
//! then, and others have to be able to work it out as well. So it is made of the way in which
//! Iceberg's specification writes single values, and `?icebergr_cite` says how.
//! tests/engines/read_back.py does it in Python. Another way to do it needs another name.

use std::collections::VecDeque;

use arrow::datatypes::{
    ArrowPrimitiveType, Date32Type, Decimal128Type, Float32Type, Float64Type, Int32Type, Int64Type,
    Time64MicrosecondType, TimestampMicrosecondType, TimestampNanosecondType,
};
use arrow_array::cast::AsArray;
use arrow_array::{Array, GenericListArray, OffsetSizeTrait, RecordBatch};
use arrow_schema::{DataType, TimeUnit};
use extendr_api::prelude::*;
use ring::digest::{SHA256, digest};

use crate::arrow_bridge::{RReader, go_on, panic_message};
use crate::errors::{RError, RResult, ctx};
use crate::runtime::{Stopped, threads, wait};

/// The name of this checksum, which stands before it.
const NAME: &str = "icebergr-1";

/// Puts the value that a column has in one row after what is there already.
type Writer<'a> = Box<dyn Fn(usize, &mut Vec<u8>) + 'a>;

/// How many bytes, fields or elements follow. A missing value is a number of its own.
fn count(n: usize) -> [u8; 4] {
    (n as i32).to_le_bytes()
}

const MISSING: [u8; 4] = (-1i32).to_le_bytes();

fn bytes<'a, B: AsRef<[u8]>>(of: impl Fn(usize) -> B + 'a) -> Writer<'a> {
    Box::new(move |row, out| {
        let value = of(row);
        out.extend(count(value.as_ref().len()));
        out.extend(value.as_ref());
    })
}

fn numbers<'a, T: ArrowPrimitiveType, B: AsRef<[u8]>>(
    column: &'a dyn Array,
    of: impl Fn(T::Native) -> B + 'a,
) -> Writer<'a> {
    let values = column.as_primitive::<T>().values();
    bytes(move |row| of(values[row]))
}

fn lists<O: OffsetSizeTrait>(column: &GenericListArray<O>) -> RResult<Writer<'_>> {
    let element = writer(column.values())?;
    let ends = column.value_offsets();
    Ok(Box::new(move |row, out| {
        let within = ends[row].as_usize()..ends[row + 1].as_usize();
        out.extend(count(within.len()));
        within.for_each(|i| element(i, out));
    }))
}

fn writer(column: &dyn Array) -> RResult<Writer<'_>> {
    use DataType::*;
    let value: Writer = match column.data_type() {
        // Without a value, so this is not asked for one.
        Null => Box::new(|_, _| {}),
        Boolean => {
            let values = column.as_boolean().values();
            bytes(|row| [u8::from(values.value(row))])
        }
        Int32 => numbers::<Int32Type, _>(column, i32::to_le_bytes),
        Date32 => numbers::<Date32Type, _>(column, i32::to_le_bytes),
        Int64 => numbers::<Int64Type, _>(column, i64::to_le_bytes),
        Time64(TimeUnit::Microsecond) => {
            numbers::<Time64MicrosecondType, _>(column, i64::to_le_bytes)
        }
        Timestamp(TimeUnit::Microsecond, _) => {
            numbers::<TimestampMicrosecondType, _>(column, i64::to_le_bytes)
        }
        Timestamp(TimeUnit::Nanosecond, _) => {
            numbers::<TimestampNanosecondType, _>(column, i64::to_le_bytes)
        }
        // There are many NaN, which nobody tells apart.
        Float32 => numbers::<Float32Type, _>(column, |v| {
            if v.is_nan() { f32::NAN } else { v }.to_le_bytes()
        }),
        Float64 => numbers::<Float64Type, _>(column, |v| {
            if v.is_nan() { f64::NAN } else { v }.to_le_bytes()
        }),
        Decimal128(..) => numbers::<Decimal128Type, _>(column, shortest),
        Utf8 => {
            let values = column.as_string::<i32>();
            bytes(|row| values.value(row))
        }
        LargeUtf8 => {
            let values = column.as_string::<i64>();
            bytes(|row| values.value(row))
        }
        Binary => {
            let values = column.as_binary::<i32>();
            bytes(|row| values.value(row))
        }
        LargeBinary => {
            let values = column.as_binary::<i64>();
            bytes(|row| values.value(row))
        }
        FixedSizeBinary(_) => {
            let values = column.as_fixed_size_binary();
            bytes(|row| values.value(row))
        }
        List(_) => lists(column.as_list::<i32>())?,
        LargeList(_) => lists(column.as_list::<i64>())?,
        Map(..) => {
            let map = column.as_map();
            let (key, value) = (writer(map.keys())?, writer(map.values())?);
            let ends = map.value_offsets();
            Box::new(move |row, out| {
                let within = ends[row] as usize..ends[row + 1] as usize;
                out.extend(count(within.len()));
                for i in within {
                    key(i, out);
                    value(i, out);
                }
            })
        }
        Struct(_) => {
            let fields = column.as_struct().columns().iter();
            let fields = fields.map(|field| writer(field));
            let fields: Vec<Writer> = fields.collect::<RResult<_>>()?;
            Box::new(move |row, out| {
                out.extend(count(fields.len()));
                fields.iter().for_each(|field| field(row, out));
            })
        }
        other => {
            return Err(RError::new(format!(
                "internal error: there is no checksum for a column of type {other}"
            )));
        }
    };
    Ok(match column.logical_nulls() {
        None => value,
        Some(nulls) => Box::new(move |row, out| {
            if nulls.is_null(row) {
                out.extend(MISSING);
            } else {
                value(row, out);
            }
        }),
    })
}

/// The digits of a decimal as a number, in as few bytes as it takes and the largest first.
fn shortest(digits: i128) -> Vec<u8> {
    let bytes = digits.to_be_bytes();
    // A byte says nothing if it only repeats the sign, which is the first bit of the next.
    let sign = if digits < 0 { 0xff } else { 0 };
    let spare = |i: &usize| bytes[*i] == sign && (bytes[i + 1] ^ sign) < 0x80;
    let first = (0..15).take_while(spare).count();
    bytes[first..].to_vec()
}

/// The checksums of the rows, added up.
fn of_rows(batch: &RecordBatch) -> RResult<u128> {
    let columns = batch.columns().iter().map(|column| writer(column));
    let columns: Vec<Writer> = columns.collect::<RResult<_>>()?;
    let (mut row, mut sum) = (Vec::new(), 0u128);
    for i in 0..batch.num_rows() {
        row.clear();
        columns.iter().for_each(|column| column(i, &mut row));
        let hash = digest(&SHA256, &row);
        let half = hash.as_ref().first_chunk().copied().unwrap_or_default();
        sum = sum.wrapping_add(u128::from_be_bytes(half));
    }
    Ok(sum)
}

/// Read a scan to its end, for how many rows it has and their checksum.
#[extendr]
fn rs_reader_checksum(reader: ExternalPtr<RReader>) -> RResult<List> {
    let mut reader = reader.take()?;
    let failed = |e: Stopped| ctx("could not work out the checksum", e);
    let (on, most) = threads().map_err(failed)?;
    let (mut rows, mut sum) = (0, 0u128);
    let mut at_work = VecDeque::new();
    loop {
        go_on()?;
        let batch = reader.guarded_next().transpose()?;
        let ended = batch.is_none();
        if let Some(batch) = batch {
            rows += batch.num_rows();
            at_work.push_back(on.spawn(async move { of_rows(&batch) }));
        }
        while at_work.len() > if ended { 0 } else { most }
            && let Some(task) = at_work.pop_front()
        {
            let part = wait(task).map_err(failed)?.unwrap_or_else(|e| {
                let why = match e.try_into_panic() {
                    Ok(payload) => panic_message(&*payload),
                    Err(e) => e.to_string(),
                };
                Err(RError::new(format!("internal error: no checksum: {why}")))
            })?;
            sum = sum.wrapping_add(part);
        }
        if ended {
            break;
        }
    }
    Ok(list!(
        rows = rows as f64,
        checksum = format!("{NAME}:{sum:032x}")
    ))
}

extendr_module! {
    mod digest;
    fn rs_reader_checksum;
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::builder::{Int32Builder, ListBuilder, MapBuilder, StringBuilder};
    use arrow_array::{
        ArrayRef, BinaryArray, BooleanArray, Decimal128Array, Float64Array, Int32Array, Int64Array,
        NullArray, StringArray, StructArray,
    };
    use arrow_schema::Field;

    use super::*;

    fn written(column: &dyn Array, row: usize) -> Vec<u8> {
        let mut out = Vec::new();
        writer(column).unwrap()(row, &mut out);
        out
    }

    fn rows(columns: Vec<ArrayRef>) -> RecordBatch {
        let names = ["a", "b", "c"].into_iter();
        RecordBatch::try_from_iter_with_nullable(names.zip(columns).map(|(n, c)| (n, c, true)))
            .unwrap()
    }

    #[test]
    fn a_value_is_written_as_the_specification_has_it() {
        assert_eq!(
            written(&Int32Array::from(vec![Some(258), None]), 0),
            [4, 0, 0, 0, 2, 1, 0, 0]
        );
        assert_eq!(
            written(&Int32Array::from(vec![Some(258), None]), 1),
            [0xff; 4]
        );
        assert_eq!(
            written(&Int64Array::from(vec![-1]), 0),
            [&[8u8, 0, 0, 0][..], &[0xff; 8]].concat()
        );
        assert_eq!(written(&BooleanArray::from(vec![true]), 0), [1, 0, 0, 0, 1]);
        assert_eq!(
            written(&StringArray::from(vec!["", "é"]), 1),
            [2, 0, 0, 0, 0xc3, 0xa9]
        );
        assert_eq!(written(&StringArray::from(vec!["", "é"]), 0), [0, 0, 0, 0]);
        assert_eq!(written(&NullArray::new(1), 0), [0xff; 4]);
        // Whatever NaN it is.
        let nan = Float64Array::from(vec![f64::NAN, f64::from_bits(0xfff8_0000_0000_07a2)]);
        assert_eq!(written(&nan, 0), written(&nan, 1));
        assert_eq!(written(&nan, 0)[4..], [0, 0, 0, 0, 0, 0, 0xf8, 0x7f]);
    }

    #[test]
    fn a_decimal_takes_as_few_bytes_as_it_can() {
        for (digits, bytes) in [
            (0, vec![0]),
            (127, vec![0x7f]),
            (128, vec![0, 0x80]),
            (-1, vec![0xff]),
            (-128, vec![0x80]),
            (-129, vec![0xff, 0x7f]),
            (12345, vec![0x30, 0x39]),
            (i128::MAX, i128::MAX.to_be_bytes().to_vec()),
            (i128::MIN, i128::MIN.to_be_bytes().to_vec()),
        ] {
            assert_eq!(shortest(digits), bytes, "{digits}");
        }
        let column = Decimal128Array::from(vec![-129])
            .with_precision_and_scale(9, 2)
            .unwrap();
        assert_eq!(written(&column, 0), [2, 0, 0, 0, 0xff, 0x7f]);
    }

    #[test]
    fn what_is_nested_says_how_much_there_is_of_it() {
        let mut lists = ListBuilder::new(Int32Builder::new());
        lists.append_value([Some(1), None]);
        lists.append_value([]);
        lists.append_null();
        let lists = lists.finish();
        assert_eq!(
            written(&lists, 0),
            [2, 0, 0, 0, 4, 0, 0, 0, 1, 0, 0, 0, 0xff, 0xff, 0xff, 0xff]
        );
        assert_eq!(written(&lists, 1), [0; 4]);
        assert_eq!(written(&lists, 2), [0xff; 4]);
        // Of a part of the column as well.
        assert_eq!(written(&lists.slice(1, 1), 0), [0; 4]);

        let mut maps = MapBuilder::new(None, StringBuilder::new(), Int32Builder::new());
        maps.keys().append_value("k");
        maps.values().append_value(1);
        maps.append(true).unwrap();
        assert_eq!(
            written(&maps.finish(), 0),
            [1, 0, 0, 0, 1, 0, 0, 0, b'k', 4, 0, 0, 0, 1, 0, 0, 0]
        );

        let field = Arc::new(Field::new("x", DataType::Binary, true));
        let inside: ArrayRef = Arc::new(BinaryArray::from(vec![None, Some(&b"z"[..])]));
        let structs = StructArray::from(vec![(field, inside)]);
        assert_eq!(written(&structs, 0), [1, 0, 0, 0, 0xff, 0xff, 0xff, 0xff]);
        assert_eq!(written(&structs, 1), [1, 0, 0, 0, 1, 0, 0, 0, b'z']);
    }

    #[test]
    fn the_order_of_rows_does_not_count_and_everything_else_does() {
        let numbers = |v: Vec<Option<i32>>| Arc::new(Int32Array::from(v)) as ArrayRef;
        let sum = |a: Vec<Option<i32>>, b: Vec<Option<i32>>| {
            of_rows(&rows(vec![numbers(a), numbers(b)])).unwrap()
        };
        let one = sum(
            vec![Some(1), Some(2), Some(2)],
            vec![None, Some(3), Some(3)],
        );
        assert_eq!(
            one,
            sum(
                vec![Some(2), Some(1), Some(2)],
                vec![Some(3), None, Some(3)]
            )
        );
        // Another value, values of the other column, and one row less of two that are the same.
        for (a, b) in [
            (
                vec![Some(1), Some(2), Some(2)],
                vec![Some(0), Some(3), Some(3)],
            ),
            (
                vec![None, Some(3), Some(3)],
                vec![Some(1), Some(2), Some(2)],
            ),
            (vec![Some(1), Some(2)], vec![None, Some(3)]),
            (vec![Some(1), Some(2), Some(1)], vec![None, Some(3), None]),
        ] {
            assert_ne!(one, sum(a, b));
        }
        // In one batch or in several.
        let all = rows(vec![numbers((0..100).map(Some).collect())]);
        let parts = of_rows(&all.slice(0, 30))
            .unwrap()
            .wrapping_add(of_rows(&all.slice(30, 70)).unwrap());
        assert_eq!(of_rows(&all).unwrap(), parts);
        assert_eq!(of_rows(&all.slice(0, 0)).unwrap(), 0);
    }

    #[test]
    fn it_stays_as_it_is() {
        // As Python has it: int.from_bytes(sha256(row).digest()[:16], "big") for the rows
        // (1, "a") and (None, "b"), added up.
        let batch = rows(vec![
            Arc::new(Int32Array::from(vec![Some(1), None])),
            Arc::new(StringArray::from(vec!["a", "b"])),
        ]);
        assert_eq!(
            format!("{:032x}", of_rows(&batch).unwrap()),
            "1c80a6fe07987c4d8033bbc20c58e715"
        );
    }
}
