//! Variants, which tables have from format version 3 on: a column of values that each have a
//! shape of their own. Arrow and Parquet hold one as two pieces of bytes that say nothing to R,
//! so R gets JSON text for it, and gives JSON text.
//!
//! JSON has fewer types than a variant. As in Spark, what it has none for is text: a date or a
//! time, bytes in base64, and a number that is not finite.

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::builder::StringBuilder;
use arrow_array::cast::AsArray;
use arrow_array::{Array, ArrayRef};
use arrow_cast::cast;
use arrow_schema::{ArrowError, DataType, Field};
use parquet_variant::{
    ObjectFieldBuilder, Variant, VariantBuilderExt, VariantDecimal16, VariantDecimalType,
};
use parquet_variant_compute::{
    VariantArray, VariantArrayBuilder, json_to_variant, unshred_variant,
};
use parquet_variant_json::{JsonToVariant, VariantToJson};
use serde::Deserialize;
use serde_json::Value;
use serde_json::value::RawValue;

/// Whether a column holds variants. To Arrow it is a struct with a name for what it means.
pub fn is_variant(field: &Field) -> bool {
    field.extension_type_name() == Some("arrow.parquet.variant")
}

/// Variants as JSON text. One that is missing stays so, and a `null` in one is JSON's.
pub fn to_json(variants: &ArrayRef) -> Result<ArrayRef, ArrowError> {
    let variants = VariantArray::try_new(variants)?;
    let (mut rows, mut row, mut size) = (StringBuilder::new(), Vec::new(), 0);
    for i in 0..variants.len() {
        if variants.is_null(i) {
            rows.append_null();
            continue;
        }
        row.clear();
        write(variants.try_value(i)?, &mut row)?;
        size += row.len();
        if size > i32::MAX as usize {
            return Err(wrong("the JSON text of these rows is over 2 GB long"));
        }
        rows.append_value(std::str::from_utf8(&row)?);
    }
    Ok(Arc::new(rows.finish()))
}

fn wrong(said: impl Into<String>) -> ArrowError {
    ArrowError::InvalidArgumentError(said.into())
}

/// Adds a variant to `json`. All that arrow-rs does not do is the quotation marks of a number
/// that is not finite, and to go into what is nested very deeply: that takes no stack here, for
/// a file can have anything in it.
fn write<'m, 'v>(variant: Variant<'m, 'v>, json: &mut Vec<u8>) -> Result<(), ArrowError> {
    let not_finite = |x: f64| match x {
        x if x.is_nan() => "NaN",
        x if x > 0.0 => "Infinity",
        _ => "-Infinity",
    };
    // The objects and lists around the next value, each with the number of values it has given.
    let mut around: Vec<(Variant<'m, 'v>, usize)> = Vec::new();
    let mut next = Some(variant);
    loop {
        match next.take() {
            Some(object @ Variant::Object(_)) => {
                json.push(b'{');
                around.push((object, 0));
            }
            Some(list @ Variant::List(_)) => {
                json.push(b'[');
                around.push((list, 0));
            }
            Some(Variant::Double(x)) if !x.is_finite() => {
                Variant::from(not_finite(x)).to_json(json)?;
            }
            Some(Variant::Float(x)) if !x.is_finite() => {
                Variant::from(not_finite(f64::from(x))).to_json(json)?;
            }
            Some(value) => value.to_json(json)?,
            None => {}
        }
        let Some((container, given)) = around.last_mut() else {
            return Ok(());
        };
        let (name, value, end) = match container {
            Variant::Object(o) => (o.field_name(*given), o.field(*given), b'}'),
            Variant::List(l) => (None, l.get(*given), b']'),
            _ => unreachable!("only these two have values in them"),
        };
        if value.is_none() {
            json.push(end);
            around.pop();
            continue;
        }
        if *given > 0 {
            json.push(b',');
        }
        if let Some(name) = name {
            Variant::from(name).to_json(json)?;
            json.push(b':');
        }
        *given += 1;
        next = value;
    }
}

/// JSON text as variants of the Arrow type `to`. If a row cannot be one, which, and what it does
/// wrong: "is not JSON: ..".
pub fn from_json(text: &ArrayRef, to: &DataType) -> Result<ArrayRef, (usize, String)> {
    let parse = |text: &ArrayRef| cast(&ArrayRef::from(variants(text)?), to);
    parse(text).map_err(|e| {
        let of = |row| parse(&text.slice(row, 1)).err().map(|e| (row, e));
        let (row, e) = (0..text.len()).find_map(of).unwrap_or((0, e));
        let said = match e {
            ArrowError::InvalidArgumentError(said) => said,
            e => e.to_string(),
        };
        let said = match said.strip_prefix(NOT_JSON) {
            Some(said) if said.starts_with("number out of range") => TOO_LARGE.to_string(),
            Some(said) if said.starts_with("recursion limit") => TOO_DEEP.to_string(),
            Some(said) => format!("is not JSON: {said}"),
            None => said,
        };
        (row, said)
    })
}

/// Variants that come as Arrow has them, from somewhere else than a data frame, as its type `to`.
/// A value that has a column of its own joins the bytes of the others. If a row is not a
/// variant, which, and why: a table is not to get what nobody can read.
pub fn from_arrow(variants: &ArrayRef, to: &DataType) -> Result<ArrayRef, (usize, String)> {
    let first = |e: ArrowError| (0, e.to_string());
    let whole = VariantArray::try_new(variants)
        .and_then(|v| unshred_variant(&v))
        .map_err(first)?;
    let bytes = |column| cast(column, &DataType::LargeBinary).map_err(first);
    let (metadata, value) = (
        bytes(whole.metadata_column())?,
        bytes(whole.value_column())?,
    );
    let (metadata, value) = (metadata.as_binary::<i64>(), value.as_binary::<i64>());
    for row in (0..whole.len()).filter(|&row| whole.is_valid(row)) {
        Variant::try_new(metadata.value(row), value.value(row)).map_err(|e| (row, first(e).1))?;
    }
    cast(&ArrayRef::from(whole), to).map_err(first)
}

/// What arrow-rs says before serde_json's words.
const NOT_JSON: &str = "JSON format error: ";
const TOO_LARGE: &str = "has a number that is too large for a variant";
const TOO_DEEP: &str = "is nested more than 127 levels deep";

/// arrow-rs takes a number that is not a whole one of 64 bits for a double, and with that its
/// digits after the 17th go. Here a number that a double does not hold is a decimal, as in Spark.
fn variants(text: &ArrayRef) -> Result<VariantArray, ArrowError> {
    let rows = text.as_string::<i32>();
    if !rows.iter().flatten().any(has_long_number) {
        return json_to_variant(text);
    }
    let mut variants = VariantArrayBuilder::new(rows.len());
    for json in rows {
        let Some(json) = json else {
            variants.append_null();
            continue;
        };
        // This one looks how deep it goes, and what is raw does not.
        read::<Value>(json)?;
        append(read(json)?, &mut variants)?;
    }
    Ok(variants.build())
}

fn read<'a, T: Deserialize<'a>>(json: &'a str) -> Result<T, ArrowError> {
    serde_json::from_str(json).map_err(|e| wrong(format!("{NOT_JSON}{e}")))
}

/// Whether a number in JSON text may not fit in a double: it has more than 15 digits, or a power.
fn has_long_number(json: &str) -> bool {
    let (mut in_text, mut escaped, mut digits) = (false, false, 0);
    json.bytes().any(|byte| {
        if in_text {
            in_text = escaped || byte != b'"';
            escaped = !escaped && byte == b'\\';
            return false;
        }
        match byte {
            b'0'..=b'9' => digits += 1,
            b'e' | b'E' if digits > 0 => return true,
            b'.' => {}
            _ => (in_text, digits) = (byte == b'"', 0),
        }
        digits > 15
    })
}

/// Adds a JSON value to `to`, with each number as it is written.
fn append(json: &RawValue, to: &mut impl VariantBuilderExt) -> Result<(), ArrowError> {
    let json = json.get();
    match json.as_bytes()[0] {
        b'{' => {
            let fields: BTreeMap<String, &RawValue> = read(json)?;
            let mut object = to.try_new_object()?;
            for (name, value) in &fields {
                append(value, &mut ObjectFieldBuilder::new(name, &mut object))?;
            }
            object.finish();
        }
        b'[' => {
            let items: Vec<&RawValue> = read(json)?;
            let mut list = to.try_new_list()?;
            for item in items {
                append(item, &mut list)?;
            }
            list.finish();
        }
        b'-' | b'0'..=b'9' => match beyond_double(json)? {
            Some(decimal) => to.append_value(decimal),
            None => to.append_json(json)?,
        },
        _ => to.append_json(json)?,
    }
    Ok(())
}

/// A number as a decimal, unless a whole number of 64 bits or a double is the same.
fn beyond_double(number: &str) -> Result<Option<VariantDecimal16>, ArrowError> {
    let (digits, power) = parts(number);
    let double: f64 = number.parse().unwrap_or(f64::NAN);
    if number.parse::<i64>().is_ok() || parts(&format!("{double:e}")) == (digits.clone(), power) {
        return Ok(None);
    }
    let scale = i8::try_from(-power).ok();
    digits
        .parse()
        .ok()
        .zip(scale)
        .and_then(|(n, scale)| VariantDecimal16::try_new_with_signed_scale(n, scale).ok())
        .map(Some)
        .ok_or_else(|| {
            wrong(format!(
                "has the number {number}, and a variant holds 38 digits"
            ))
        })
}

/// The digits of a number, with its sign and without the zeros around them, and the power of
/// ten that they are to be multiplied by.
fn parts(number: &str) -> (String, i64) {
    let (digits, power) = number.split_once(['e', 'E']).unwrap_or((number, "0"));
    let (sign, digits) = digits.strip_prefix('-').map_or(("", digits), |d| ("-", d));
    let (whole, rest) = digits.split_once('.').unwrap_or((digits, ""));
    let all = format!("{whole}{rest}");
    let kept = all.trim_end_matches('0');
    if kept.is_empty() {
        return (sign.to_string(), 0);
    }
    // A power that is no 64-bit number is as good as this one.
    let power = power.parse::<i32>().unwrap_or(i32::MAX);
    let power = i64::from(power) - rest.len() as i64 + (all.len() - kept.len()) as i64;
    (format!("{sign}{}", kept.trim_start_matches('0')), power)
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{BinaryArray, StringArray, StructArray};
    use iceberg::arrow::type_to_arrow_type;
    use iceberg::spec::{Type, VariantType};
    use parquet_variant_compute::shred_variant;

    fn there_and_back(rows: &[Option<&str>]) -> Vec<Option<String>> {
        let to = type_to_arrow_type(&Type::Variant(VariantType)).unwrap();
        let text: ArrayRef = Arc::new(StringArray::from(rows.to_vec()));
        let variants = from_json(&text, &to).unwrap();
        assert_eq!(variants.data_type(), &to);
        let back = to_json(&variants).unwrap();
        back.as_string::<i32>()
            .iter()
            .map(|row| row.map(str::to_string))
            .collect()
    }

    fn refused(rows: &[Option<&str>]) -> (usize, String) {
        let to = type_to_arrow_type(&Type::Variant(VariantType)).unwrap();
        let text: ArrayRef = Arc::new(StringArray::from(rows.to_vec()));
        from_json(&text, &to).unwrap_err()
    }

    #[test]
    fn json_comes_back_as_it_was_given() {
        let short = [
            Some(r#"{"a":1,"b":[true,null,"x\u0000y"]}"#),
            None,
            Some("null"),
            Some(r#""12345678901234567890 \"1e5\"""#),
            Some("0.1"),
            Some("[]"),
        ];
        assert_eq!(
            there_and_back(&short),
            short.map(|row| row.map(str::to_string))
        );
        // Beside numbers that a double does not hold, and those themselves.
        let long = [
            Some("12345678901234567890.25"),
            Some("9007199254740993"),
            Some("-0.10000000000000000001"),
            Some(r#"{"a":[18446744073709551617,{"b":3.141592653589793238}],"c":-0.0}"#),
            Some("99999999999999999999999999999999999999"),
            Some("0.30000000000000004"),
        ];
        let rows: Vec<_> = short.into_iter().chain(long).collect();
        let want: Vec<_> = rows.iter().map(|row| row.map(str::to_string)).collect();
        assert_eq!(there_and_back(&rows), want);
        // The same numbers in other words.
        let others = [
            Some("1e2"),
            Some("12345678901234567890.250"),
            Some("1.0000000000000000000"),
        ];
        let want = ["100.0", "12345678901234567890.25", "1.0"].map(|row| Some(row.to_string()));
        assert_eq!(there_and_back(&others), want);
    }

    #[test]
    fn what_cannot_be_a_variant_is_found() {
        let says = |row: &str| refused(&[Some("1"), None, Some(row)]);
        assert_eq!(
            says("abc"),
            (
                2,
                "is not JSON: expected value at line 1 column 1".to_string()
            )
        );
        assert_eq!(says("1e400"), (2, TOO_LARGE.to_string()));
        let long = "1".repeat(39);
        let (row, said) = says(&format!("[{long}]"));
        assert_eq!((row, said.contains(&long)), (2, true), "{said}");
        assert!(says("1e-400").1.contains("the number 1e-400"));
        // Deeper than serde_json goes, with a number that has it read another way.
        let deep = |n| format!("{}1.0e-7{}", "[".repeat(n), "]".repeat(n));
        assert_eq!(says(&deep(100_000)), (2, TOO_DEEP.to_string()));
        assert_eq!(says(&deep(128)), (2, TOO_DEEP.to_string()));
        assert_eq!(
            there_and_back(&[Some(&deep(127))]),
            [Some(deep(127).replace("1.0e", "1e"))]
        );
    }

    #[test]
    fn variants_come_from_arrow_whole_and_whole_ones_only() {
        let to = type_to_arrow_type(&Type::Variant(VariantType)).unwrap();
        let rows = [Some(r#"{"a":1,"b":"x"}"#), None, Some("2")];
        let text: ArrayRef = Arc::new(StringArray::from(rows.to_vec()));
        let plain = json_to_variant(&text).unwrap();
        // With the values of one field in a column of their own.
        let field = Field::new("a", DataType::Int64, true);
        let shape = DataType::Struct(vec![field].into());
        let shredded = shred_variant(&plain, &shape).unwrap();
        for variants in [plain, shredded] {
            let variants = from_arrow(&ArrayRef::from(variants), &to).unwrap();
            let back = to_json(&variants).unwrap();
            assert_eq!(back.as_string::<i32>().iter().collect::<Vec<_>>(), rows);
        }

        let metadata: ArrayRef = Arc::new(BinaryArray::from(vec![&[1u8, 0, 0][..]; 2]));
        let value: ArrayRef = Arc::new(BinaryArray::from(vec![&[0u8][..], &[2, 1]]));
        let broken: ArrayRef = Arc::new(StructArray::from(vec![
            (
                Arc::new(Field::new("metadata", DataType::Binary, false)),
                metadata,
            ),
            (Arc::new(Field::new("value", DataType::Binary, true)), value),
        ]));
        assert_eq!(from_arrow(&broken, &to).unwrap_err().0, 1);
        assert!(from_arrow(&text, &to).is_err());
    }

    #[test]
    fn numbers_that_are_not_finite_are_text() {
        let mut variants = VariantArrayBuilder::new(1);
        let mut list = variants.new_list();
        for x in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY, 1.5] {
            list.append_value(x);
        }
        list.append_value(f32::NAN);
        list.finish();
        let text = to_json(&ArrayRef::from(variants.build())).unwrap();
        let want = r#"["NaN","Infinity","-Infinity",1.5,"NaN"]"#;
        assert_eq!(text.as_string::<i32>().value(0), want);
    }

    #[test]
    fn a_variant_can_be_as_deep_as_it_likes() {
        // Lists of one item: what it is, how many items, and where they begin and end.
        let (depth, mut value) = (10_000, vec![0u8]);
        for _ in 0..depth {
            let size = (value.len() as u32).to_le_bytes();
            value = [&[0b0000_1111, 1, 0, 0, 0, 0], &size[..], &value[..]].concat();
        }
        let mut json = Vec::new();
        write(Variant::new(&[1, 0, 0], &value), &mut json).unwrap();
        let want = format!("{}null{}", "[".repeat(depth), "]".repeat(depth));
        assert!(json == want.as_bytes());
    }
}
