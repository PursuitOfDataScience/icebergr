//! Translating R filter expressions into Iceberg predicates.
//!
//! iceberg-rust has no expression parser -- predicates are built
//! programmatically -- so the R side walks the quoted filter expression and
//! emits a small JSON tree, which is reassembled here into a `Predicate`.
//!
//! A value is given the *column's* declared Iceberg type rather than one guessed from
//! the JSON. That is what makes `x > 5` work against a `long` column and
//! `d > "2024-01-01"` against a `date` column, and it turns a type error into a clear
//! message here instead of an obscure failure during scan planning.

use chrono::{DateTime, NaiveDate, NaiveDateTime, TimeDelta, Utc};
use extendr_api::prelude::*;
use iceberg::expr::{Predicate, Reference};
use iceberg::spec::{Datum, PrimitiveLiteral, PrimitiveType, Schema, Type};
use serde::Deserialize;
use serde_json::Value as Json;

use crate::errors::{RError, RResult, ctx};

#[derive(Debug, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
enum Node {
    And {
        args: Vec<Node>,
    },
    Or {
        args: Vec<Node>,
    },
    Not {
        arg: Box<Node>,
    },
    /// Whether the condition is TRUE: FALSE where it is NA, as in R's `grepl()`.
    IsTrue {
        arg: Box<Node>,
    },
    AlwaysTrue,
    AlwaysFalse,
    Eq {
        col: String,
        value: Json,
    },
    Ne {
        col: String,
        value: Json,
    },
    Lt {
        col: String,
        value: Json,
    },
    Lte {
        col: String,
        value: Json,
    },
    Gt {
        col: String,
        value: Json,
    },
    Gte {
        col: String,
        value: Json,
    },
    StartsWith {
        col: String,
        value: Json,
    },
    IsNull {
        col: String,
    },
    IsNotNull {
        col: String,
    },
    IsNan {
        col: String,
    },
    IsNotNan {
        col: String,
    },
    In {
        col: String,
        values: Vec<Json>,
        /// Whether NA and NaN are among the values, which are none of `values`.
        #[serde(default)]
        na: bool,
        #[serde(default)]
        nan: bool,
    },
}

/// Build a predicate from the JSON tree produced by the R translator.
pub fn build_predicate(json: &str, schema: &Schema, case_sensitive: bool) -> RResult<Predicate> {
    let node: Node =
        serde_json::from_str(json).map_err(|e| ctx("could not read the filter expression", e))?;
    Columns {
        schema,
        case_sensitive,
    }
    .build(&node, Rows::True)
}

/// Which rows a predicate is to match: those where an R expression has this answer.
///
/// R's logic has three values, and a filter keeps only the rows where the
/// expression is TRUE. Iceberg evaluates predicates with three values too (a
/// comparison with a null is null), but its values do not line up with R's:
///
/// * R's `%in%` is never NA. `NA %in% c(1, 2)` is FALSE, so `!(x %in% c(1, 2))`
///   keeps the rows where `x` is NA; Iceberg's `NOT IN` of a null is null, and
///   dropped them.
/// * A comparison with NaN is NA in R. The Arrow kernels iceberg-rust evaluates
///   rows with order floats totally, NaN above every number, so `x > 1` matched
///   NaN rows, and only in the files the scan read: file statistics leave NaN
///   out of their bounds, so a NaN in a file pruned for `x > 1` was not returned
///   while an identical one in a file that was read was. And `is.na()` is TRUE
///   for NaN in R, where Iceberg's `IS NULL` is not.
/// * The same total order puts -0.0 below 0.0, so `x == 0` missed a stored
///   -0.0, which R counts as zero.
///
/// So a predicate is built that matches exactly the rows where R's answer is the wanted
/// one, and what is wanted of a condition says what is wanted of its parts, as R combines
/// them: `!` swaps TRUE and FALSE, `a & b` is TRUE where both are and FALSE where either
/// is, and `|` is the reverse. Negation is resolved here and never handed to Iceberg,
/// which is what keeps Iceberg's own rules about nulls out of it.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Rows {
    True,
    False,
    /// FALSE or NA.
    NotTrue,
    /// TRUE or NA.
    NotFalse,
}

impl Rows {
    /// The answers that `!` makes these of.
    fn negated(self) -> Self {
        match self {
            Rows::True => Rows::False,
            Rows::False => Rows::True,
            Rows::NotTrue => Rows::NotFalse,
            Rows::NotFalse => Rows::NotTrue,
        }
    }

    /// Whether TRUE is one of them, and so FALSE is not.
    fn with_true(self) -> bool {
        matches!(self, Rows::True | Rows::NotFalse)
    }

    fn with_na(self) -> bool {
        matches!(self, Rows::NotTrue | Rows::NotFalse)
    }

    /// Of an answer that is TRUE or FALSE for every row and never NA.
    fn of(self, answer: bool) -> Predicate {
        if self.with_true() == answer {
            Predicate::AlwaysTrue
        } else {
            Predicate::AlwaysFalse
        }
    }
}

/// The columns that a filter can name.
struct Columns<'a> {
    schema: &'a Schema,
    case_sensitive: bool,
}

impl Columns<'_> {
    fn build(&self, node: &Node, rows: Rows) -> RResult<Predicate> {
        // Iceberg's And/Or are strictly binary, so an n-ary one is folded.
        // Predicate::and and ::or drop an AlwaysTrue or AlwaysFalse operand, so
        // the seeds add nothing to the result.
        let all = |args: &[Node]| {
            args.iter().try_fold(Predicate::AlwaysTrue, |all, arg| {
                Ok(all.and(self.build(arg, rows)?))
            })
        };
        let any = |args: &[Node]| {
            args.iter().try_fold(Predicate::AlwaysFalse, |any, arg| {
                Ok(any.or(self.build(arg, rows)?))
            })
        };
        match node {
            // `a & b` is TRUE where both are, and not FALSE where neither is.
            Node::And { args } if rows.with_true() => all(args),
            Node::And { args } => any(args),
            Node::Or { args } if rows.with_true() => any(args),
            Node::Or { args } => all(args),
            Node::Not { arg } => self.build(arg, rows.negated()),
            Node::IsTrue { arg } if rows.with_true() => self.build(arg, Rows::True),
            Node::IsTrue { arg } => self.build(arg, Rows::NotTrue),
            Node::AlwaysTrue => Ok(rows.of(true)),
            Node::AlwaysFalse => Ok(rows.of(false)),

            Node::IsNull { col } => self.missing(col, rows),
            Node::IsNotNull { col } => self.missing(col, rows.negated()),
            Node::IsNan { col } => self.nan(col, rows),
            Node::IsNotNan { col } => self.nan(col, rows.negated()),

            Node::Eq { col, value } => self.compare(Cmp::Eq, col, value, rows),
            Node::Ne { col, value } => self.compare(Cmp::Ne, col, value, rows),
            Node::Lt { col, value } => self.compare(Cmp::Lt, col, value, rows),
            Node::Lte { col, value } => self.compare(Cmp::Lte, col, value, rows),
            Node::Gt { col, value } => self.compare(Cmp::Gt, col, value, rows),
            Node::Gte { col, value } => self.compare(Cmp::Gte, col, value, rows),
            Node::StartsWith { col, value } => self.prefix(col, value, rows),

            Node::In {
                col,
                values,
                na,
                nan,
            } => self.membership(col, values, (*na, *nan), rows),
        }
    }

    /// `col <op> value`, which is NA for a missing value, and for a NaN too.
    fn compare(&self, op: Cmp, col: &str, value: &Json, rows: Rows) -> RResult<Predicate> {
        let (r, ty) = self.reference(col)?;
        let op = if rows.with_true() { op } else { op.negate() };
        let holds = |op: Cmp, d: &Datum| {
            if is_float(&ty) {
                float_compare(op, &r, d, &ty)
            } else {
                op.apply(r.clone(), d.clone())
            }
        };
        let holds = match place(value, &ty, col)? {
            Place::At(d) => holds(op, &d),
            Place::Between(below, above) => {
                let side =
                    |op, d: Option<Datum>| d.map_or(Predicate::AlwaysFalse, |d| holds(op, &d));
                match op {
                    Cmp::Lt | Cmp::Lte => side(Cmp::Lte, below),
                    Cmp::Gt | Cmp::Gte => side(Cmp::Gte, above),
                    Cmp::Eq => Predicate::AlwaysFalse,
                    Cmp::Ne => Predicate::AlwaysTrue,
                }
            }
        };
        Ok(among_comparable(holds, &r, &ty, rows))
    }

    /// `is.na(col)`, which R makes TRUE for NaN as well as for a missing value.
    fn missing(&self, col: &str, rows: Rows) -> RResult<Predicate> {
        let (r, ty) = self.reference(col)?;
        Ok(if rows.with_true() {
            incomparable(&r, &ty)
        } else {
            comparable(&r, &ty)
        })
    }

    /// `is.nan(col)`, which is FALSE for a missing value. So Iceberg's `NOT NAN`, which is
    /// true of a null, needs nothing added.
    fn nan(&self, col: &str, rows: Rows) -> RResult<Predicate> {
        let (r, ty) = self.reference(col)?;
        Ok(match (is_float(&ty), rows.with_true()) {
            (true, true) => r.is_nan(),
            (true, false) => r.is_not_nan(),
            // No other type has one.
            (false, _) => rows.of(false),
        })
    }

    /// `col %in% values`, which in R is TRUE or FALSE and never NA: a missing
    /// value, or a NaN, is in the set only if the set has one.
    ///
    /// Unlike `compare()`, this needs no guard for a file that lacks the column, as long as
    /// it says what a missing value is. iceberg-rust's constants for one agree: `IN` and the
    /// zero range are FALSE, and `NOT IN` is TRUE.
    fn membership(
        &self,
        col: &str,
        values: &[Json],
        (na, nan): (bool, bool),
        rows: Rows,
    ) -> RResult<Predicate> {
        let (r, ty) = self.reference(col)?;
        let float = is_float(&ty);
        // What the column cannot hold is not in it.
        let mut others = Vec::with_capacity(values.len());
        // A zero in the set stands for both zeros, and cannot be looked up as one:
        // -0.0 and 0.0 compare unequal row by row, while the set, keyed on the
        // literal, holds only one of them. So it becomes a range test instead.
        let mut zero = None;
        for value in values {
            match place(value, &ty, col)? {
                Place::At(d) if float && is_zero(&d) => zero = Some(d),
                Place::At(d) => others.push(d),
                Place::Between(..) => {}
            }
        }
        let zero = |op| zero.as_ref().map(|zero| float_compare(op, &r, zero, &ty));

        // An empty set matches nothing, and says so directly rather than letting an
        // empty IN list turn into a scan of everything.
        Ok(if rows.with_true() {
            let mut found = if others.is_empty() {
                Predicate::AlwaysFalse
            } else {
                r.clone().is_in(others)
            };
            found = found.or(zero(Cmp::Eq).unwrap_or(Predicate::AlwaysFalse));
            if na {
                found = found.or(r.clone().is_null());
            }
            if float && nan {
                found = found.or(r.is_nan());
            }
            found
        } else {
            let mut absent = if others.is_empty() {
                Predicate::AlwaysTrue
            } else {
                r.clone().is_not_in(others)
            };
            absent = absent.and(zero(Cmp::Ne).unwrap_or(Predicate::AlwaysTrue));
            absent = if na {
                absent.and(r.clone().is_not_null())
            } else {
                absent.or(r.clone().is_null())
            };
            match (float, nan) {
                (true, true) => absent.and(r.is_not_nan()),
                (true, false) => absent.or(r.is_nan()),
                (false, _) => absent,
            }
        })
    }

    /// A prefix comparison, which Iceberg defines only over string columns, and which is NA
    /// for a missing value.
    ///
    /// `startsWith(id, "1")` against an `int` column parses cleanly on both sides:
    /// R sees a column and a single string, and the prefix `"1"` converts to the
    /// integer `1` here. So without this check the scan is planned against the
    /// nonsense predicate `id STARTS WITH 1`. iceberg-rust does reject that, but only
    /// from inside the statistics evaluators, and only for files that carry bounds:
    /// a data file written without them would be read and its rows returned as
    /// though the filter had been applied. The column and the operator are both in
    /// hand here, so say so here instead.
    fn prefix(&self, col: &str, value: &Json, rows: Rows) -> RResult<Predicate> {
        let (r, ty) = self.reference(col)?;
        if !matches!(ty, PrimitiveType::String) {
            return Err(RError::new(format!(
                "cannot compare the start of column {col:?}: it has Iceberg type {ty}, and only \
                 a string has one."
            )));
        }
        let Value::Text(start) = Value::of(value, &ty, col)? else {
            return Err(mismatch(&ty, col, "a string"));
        };
        let start = Datum::string(start);
        let holds = if rows.with_true() {
            r.clone().starts_with(start)
        } else {
            r.clone().not_starts_with(start)
        };
        Ok(among_comparable(holds, &r, &ty, rows))
    }

    /// Resolve a column name to a reference plus the primitive type of its literals. The
    /// name of a field inside a struct is the whole path to it, `place.lat`.
    fn reference(&self, col: &str) -> RResult<(Reference, PrimitiveType)> {
        let schema = self.schema;
        let field = if self.case_sensitive {
            schema.field_by_name(col)
        } else {
            // An exact match first, even here. Iceberg column names are
            // case-sensitive, so a schema may hold both `id` and `ID`, and a name that
            // *is* one of them means that one. iceberg-rust's case-insensitive index
            // finds neither. R refuses a name that matches two columns and no column
            // exactly before it reaches here.
            schema
                .field_by_name(col)
                .or_else(|| schema.field_by_name_case_insensitive(col))
        };

        let Some(field) = field else {
            // Column names are not secrets, so listing them is the most helpful
            // thing we can do here.
            let mut names: Vec<&str> = schema
                .as_struct()
                .fields()
                .iter()
                .map(|f| f.name.as_str())
                .collect();
            names.sort_unstable();
            return Err(RError::new(format!(
                "cannot filter on {col:?}: no such column in the table schema.\n\
                 Available columns: {}",
                names.join(", ")
            )));
        };
        let Type::Primitive(ty) = field.field_type.as_ref() else {
            return Err(RError::new(format!(
                "cannot filter on {col:?}: it has type {}, and Iceberg compares single values \
                 only.",
                crate::table::type_label(&field.field_type)
            )));
        };
        // iceberg-rust gives a column that a file lacks its default before it evaluates a
        // filter, but takes such a field inside a struct for missing.
        let inside = schema.as_struct().field_by_id(field.id).is_none();
        if inside && field.initial_default.is_some() {
            return Err(RError::new(format!(
                "cannot filter on {col:?}: older files of the table lack this field and have \
                 its default instead, which iceberg-rust cannot compare inside a struct."
            )));
        }
        let name = schema.name_by_field_id(field.id).unwrap_or(&field.name);
        Ok((Reference::new(name), ty.clone()))
    }
}

/// A comparison operator, kept symbolic until the column type is known.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Cmp {
    Eq,
    Ne,
    Lt,
    Lte,
    Gt,
    Gte,
}

impl Cmp {
    /// The comparison that holds exactly where this one does not, for a value
    /// that is neither null nor NaN.
    fn negate(self) -> Cmp {
        match self {
            Cmp::Eq => Cmp::Ne,
            Cmp::Ne => Cmp::Eq,
            Cmp::Lt => Cmp::Gte,
            Cmp::Gte => Cmp::Lt,
            Cmp::Lte => Cmp::Gt,
            Cmp::Gt => Cmp::Lte,
        }
    }

    fn apply(self, r: Reference, d: Datum) -> Predicate {
        match self {
            Cmp::Eq => r.equal_to(d),
            Cmp::Ne => r.not_equal_to(d),
            Cmp::Lt => r.less_than(d),
            Cmp::Lte => r.less_than_or_equal_to(d),
            Cmp::Gt => r.greater_than(d),
            Cmp::Gte => r.greater_than_or_equal_to(d),
        }
    }
}

fn is_float(ty: &PrimitiveType) -> bool {
    matches!(ty, PrimitiveType::Float | PrimitiveType::Double)
}

/// Whether a literal is zero, of either sign.
fn is_zero(d: &Datum) -> bool {
    match d.literal() {
        PrimitiveLiteral::Float(v) => v.0 == 0.0,
        PrimitiveLiteral::Double(v) => v.0 == 0.0,
        _ => false,
    }
}

/// Negative and positive zero, as literals of the column's own type.
fn zeros(ty: &PrimitiveType) -> (Datum, Datum) {
    match ty {
        PrimitiveType::Float => (Datum::float(-0.0_f32), Datum::float(0.0_f32)),
        _ => (Datum::double(-0.0), Datum::double(0.0)),
    }
}

/// A comparison on a float or double column, where a zero literal means both
/// zeros, as it does in R.
///
/// Rows are compared in IEEE 754's total order, which puts -0.0 strictly below
/// 0.0. Each comparison against zero is therefore restated so that the two
/// zeros fall on the same side of it: `x >= 0` becomes `x >= -0.0`, `x == 0`
/// becomes the range from -0.0 to 0.0, and so on.
fn float_compare(op: Cmp, r: &Reference, d: &Datum, ty: &PrimitiveType) -> Predicate {
    if !is_zero(d) {
        return op.apply(r.clone(), d.clone());
    }
    let (neg, pos) = zeros(ty);
    match op {
        Cmp::Eq => r
            .clone()
            .greater_than_or_equal_to(neg)
            .and(r.clone().less_than_or_equal_to(pos)),
        Cmp::Ne => r.clone().less_than(neg).or(r.clone().greater_than(pos)),
        Cmp::Lt => r.clone().less_than(neg),
        Cmp::Lte => r.clone().less_than_or_equal_to(pos),
        Cmp::Gt => r.clone().greater_than(pos),
        Cmp::Gte => r.clone().greater_than_or_equal_to(neg),
    }
}

/// The rows where a column holds a value R can compare: not null, and for a float
/// not NaN either, since a comparison with NaN is NA in R.
fn comparable(r: &Reference, ty: &PrimitiveType) -> Predicate {
    let present = r.clone().is_not_null();
    if is_float(ty) {
        present.and(r.clone().is_not_nan())
    } else {
        present
    }
}

/// The other rows.
fn incomparable(r: &Reference, ty: &PrimitiveType) -> Predicate {
    let absent = r.clone().is_null();
    if is_float(ty) {
        absent.or(r.clone().is_nan())
    } else {
        absent
    }
}

/// The rows where a comparison `holds`, and as R would have it, not those that have nothing
/// to compare, unless NA is an answer that is wanted.
///
/// `IS NOT NULL` looks redundant beside a comparison, which is already null for
/// a null row, and in a file that has the column it is. It is there for a file
/// that does not. A column added after a file was written is absent from that
/// file, and iceberg-rust's row filter reads an absent column as "treat it as
/// null" by answering each predicate outright, from a table of constants in
/// `predicate_visitor.rs` that disagrees with itself: `<`, `<=`, `NOT STARTS
/// WITH`, `NOT IN` and `NOT NAN` answer TRUE, the rest FALSE. So `b < 15` returned every
/// row of every older file, each with `b` NA, which neither R nor Iceberg's own null
/// semantics would. `IS NOT NULL` is one of the constants it gets right (FALSE), so the
/// conjunction is FALSE there, and costs nothing where the column is present.
fn among_comparable(holds: Predicate, r: &Reference, ty: &PrimitiveType, rows: Rows) -> Predicate {
    if rows.with_na() {
        holds.or(incomparable(r, ty))
    } else {
        holds.and(comparable(r, ty))
    }
}

/// The rows where `col`, a column of type `ty`, lies between two values of that type.
pub fn between(col: &str, ty: &PrimitiveType, (low, high): (Datum, Datum)) -> Predicate {
    let r = Reference::new(col);
    let side = |op: Cmp, d: Datum| {
        if is_float(ty) {
            float_compare(op, &r, &d, ty)
        } else {
            op.apply(r.clone(), d)
        }
    };
    side(Cmp::Gte, low)
        .and(side(Cmp::Lte, high))
        .and(comparable(&r, ty))
}

/// A value to compare a column with, as R holds it.
///
/// JSON has numbers, text, TRUE and FALSE. For the rest an object says in its key what
/// the value is: `{"days": "20454.5"}`. The numbers in it are text, because JSON has no
/// infinity and R does.
#[derive(Debug, Clone, PartialEq)]
enum Value {
    Bool(bool),
    Text(String),
    Whole(i64),
    Number(f64),
    Bytes(Vec<u8>),
    /// A `Date`: days since 1970, and not always a whole number of them.
    Days(f64),
    /// A `POSIXct`: microseconds since 1970.
    Instant(f64),
    /// An `hms`: microseconds since midnight.
    Clock(f64),
}

impl Value {
    fn of(json: &Json, ty: &PrimitiveType, col: &str) -> RResult<Value> {
        let internal = || {
            RError::new(format!(
                "internal error: cannot read the filter value {json}"
            ))
        };
        Ok(match json {
            // `x == NA` is almost always a mistake, and Iceberg has no comparison with
            // three values to express it.
            Json::Null => {
                return Err(RError::new(format!(
                    "cannot compare column {col:?} ({ty}) against NA. Use is.na({col}) or \
                     !is.na({col}) to test for nulls."
                )));
            }
            Json::Bool(b) => Value::Bool(*b),
            Json::String(s) => Value::Text(s.clone()),
            Json::Number(n) => match n.as_i64() {
                Some(whole) => Value::Whole(whole),
                None => Value::Number(n.as_f64().ok_or_else(internal)?),
            },
            Json::Object(tagged) => {
                let (tag, text) = tagged.iter().next().ok_or_else(internal)?;
                let text = text.as_str().ok_or_else(internal)?;
                let number = || text.parse::<f64>().map_err(|_| internal());
                match tag.as_str() {
                    "bytes" => Value::Bytes(from_hex(text).ok_or_else(internal)?),
                    // An integer64, which can hold more than a JSON number.
                    "int64" => Value::Whole(text.trim().parse().map_err(|_| internal())?),
                    "number" => Value::Number(number()?),
                    "days" => Value::Days(number()?),
                    "instant" => Value::Instant(number()?),
                    "clock" => Value::Clock(number()?),
                    _ => return Err(internal()),
                }
            }
            Json::Array(_) => return Err(internal()),
        })
    }
}

/// Numbers of a filter as text that is read as the same ones.
///
/// R has `sprintf("%.17g")` for that, whose last digits are wrong on Windows for ARM: there
/// `x == 1 / 3` did not find its own row.
#[extendr]
fn rs_number_text(x: &[f64]) -> Vec<String> {
    x.iter().copied().map(number_text).collect()
}

fn number_text(x: f64) -> String {
    let size = x.abs();
    if x.is_infinite() {
        String::from(if x > 0.0 { "Inf" } else { "-Inf" })
    } else if x.fract() == 0.0 && size < 1e17 {
        // Every digit, since a whole number is compared as one.
        format!("{x:.0}")
    } else if (1e-5..1e17).contains(&size) {
        x.to_string()
    } else {
        format!("{x:e}")
    }
}

fn from_hex(text: &str) -> Option<Vec<u8>> {
    (0..text.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(text.get(i..i + 2)?, 16).ok())
        .collect()
}

/// Where a value is among those that a column can hold.
///
/// Iceberg compares a column with a value of its own type and R with any number, so R's
/// answer to `id < 1.5` for an `int` column is that of `id <= 1`, and nothing in the
/// column equals 1.5.
#[derive(Debug, Clone, PartialEq)]
enum Place {
    At(Datum),
    /// Between two neighbours, or beyond the last value in either direction.
    Between(Option<Datum>, Option<Datum>),
}

impl Place {
    /// Among whole numbers from `least` to `most`: at `below` if `above` is the same.
    fn among(
        below: i128,
        above: i128,
        least: i128,
        most: i128,
        make: impl Fn(i128) -> RResult<Datum>,
    ) -> RResult<Place> {
        if below == above && (least..=most).contains(&below) {
            return Ok(Place::At(make(below)?));
        }
        Ok(Place::Between(
            (below >= least)
                .then(|| make(below.min(most)))
                .transpose()?,
            (above <= most)
                .then(|| make(above.max(least)))
                .transpose()?,
        ))
    }

    /// Among 64-bit counts of `unit`s, of which a number says how many there are.
    fn counted(
        v: f64,
        range: (i64, i64),
        unit: i128,
        make: impl Fn(i64) -> Datum,
    ) -> RResult<Place> {
        // A float too large for the integer becomes the largest one, infinity too.
        let count = |v: f64| (v as i128).saturating_mul(unit);
        Place::among(
            count(v.floor()),
            count(v.ceil()),
            i128::from(range.0),
            i128::from(range.1),
            // Within the range, so nothing is lost.
            |n| Ok(make(n as i64)),
        )
    }

    fn whole(n: i64, range: (i64, i64), make: impl Fn(i64) -> Datum) -> RResult<Place> {
        let n = i128::from(n);
        Place::among(n, n, i128::from(range.0), i128::from(range.1), |n| {
            Ok(make(n as i64))
        })
    }

    /// Among the numbers that 32 bits can hold. R reads a `float` column as doubles, and
    /// 0.1 is not one of them: what a `float` makes of it is greater.
    fn float(v: f64) -> Place {
        let near = v as f32;
        let (below, above) = match f64::from(near).partial_cmp(&v) {
            Some(std::cmp::Ordering::Less) => (near, near.next_up()),
            Some(std::cmp::Ordering::Greater) => (near.next_down(), near),
            _ => return Place::At(Datum::float(near)),
        };
        Place::Between(Some(Datum::float(below)), Some(Datum::float(above)))
    }

    /// Among the decimals of a precision and scale, for a number written out in full.
    /// `None` if it is not one.
    fn decimal(text: &str, precision: u32, scale: u32) -> Option<RResult<Place>> {
        let text = text.trim();
        let (negative, digits) = match text.strip_prefix('-') {
            Some(digits) => (true, digits),
            None => (false, text.strip_prefix('+').unwrap_or(text)),
        };
        let (whole, fraction) = digits.split_once('.').unwrap_or((digits, ""));
        let are_digits = |s: &str| s.bytes().all(|b| b.is_ascii_digit());
        if whole.len() + fraction.len() == 0 || !are_digits(whole) || !are_digits(fraction) {
            return None;
        }
        // Iceberg compares the digits without the point, so there have to be exactly as
        // many behind it as the column has.
        let scale = scale as usize;
        let (kept, cut) = fraction.split_at(fraction.len().min(scale));
        let count = format!("{whole}{kept}{}", "0".repeat(scale - kept.len()));
        let count = count.trim_start_matches('0');
        // More digits than an i128 has are more than any precision has.
        let count = if count.is_empty() {
            0
        } else {
            count.parse::<i128>().unwrap_or(i128::MAX - 1)
        };
        let next = count + i128::from(cut.bytes().any(|b| b != b'0'));
        let (below, above) = if negative {
            (-next, -count)
        } else {
            (count, next)
        };
        let most = 10i128.pow(precision) - 1;
        Some(Place::among(below, above, -most, most, |mantissa| {
            Datum::decimal_from_mantissa(mantissa, precision, scale as u32)
                .map_err(|e| ctx("invalid decimal", e))
        }))
    }
}

const INT: (i64, i64) = (i32::MIN as i64, i32::MAX as i64);
const LONG: (i64, i64) = (i64::MIN, i64::MAX);

fn mismatch(ty: &PrimitiveType, col: &str, wanted: &str) -> RError {
    RError::new(format!(
        "cannot compare column {col:?} (Iceberg type {ty}) against the value supplied: \
         expected {wanted}."
    ))
}

/// Find a value from R among those of a column's type.
///
/// The column decides what a value means, so that `day > "2024-01-01"` works on a `date`
/// column, and text on a number is told what is wrong with it here and not somewhere in
/// the planning of a scan.
fn place(value: &Json, ty: &PrimitiveType, col: &str) -> RResult<Place> {
    let value = Value::of(value, ty, col)?;
    let wanted = |what: &str| Err(mismatch(ty, col, what));
    let instants = |make: fn(i64) -> Datum, unit: i128, parse: &dyn Fn(&str) -> RResult<Datum>| {
        match &value {
            Value::Instant(micros) => Place::counted(*micros, LONG, unit, make),
            // The raw count, for a caller who has it.
            Value::Whole(n) => Place::whole(*n, LONG, make),
            Value::Number(v) => Place::counted(*v, LONG, 1, make),
            Value::Text(s) => parse(s).map(Place::At),
            Value::Days(d) => Err(date_for_instant(&show_day(*d), col, ty)),
            _ => wanted("a time, such as as.POSIXct(\"2024-06-01 12:00:00\", tz = \"UTC\")"),
        }
    };

    match ty {
        PrimitiveType::Boolean => match value {
            Value::Bool(b) => Ok(Place::At(Datum::bool(b))),
            _ => wanted("TRUE or FALSE"),
        },
        PrimitiveType::Int | PrimitiveType::Long => {
            let make = |n: i64| match ty {
                PrimitiveType::Int => Datum::int(n as i32),
                _ => Datum::long(n),
            };
            let range = if *ty == PrimitiveType::Int { INT } else { LONG };
            match value {
                Value::Whole(n) => Place::whole(n, range, make),
                Value::Number(v) => Place::counted(v, range, 1, make),
                Value::Text(s) => match s.trim().parse::<i64>() {
                    Ok(n) => Place::whole(n, range, make),
                    Err(_) => wanted("a number"),
                },
                _ => wanted("a number"),
            }
        }
        PrimitiveType::Float => match value {
            Value::Whole(n) => Ok(Place::float(n as f64)),
            Value::Number(v) => Ok(Place::float(v)),
            _ => wanted("a number"),
        },
        PrimitiveType::Double => match value {
            Value::Whole(n) => Ok(Place::At(Datum::double(n as f64))),
            Value::Number(v) => Ok(Place::At(Datum::double(v))),
            _ => wanted("a number"),
        },
        PrimitiveType::Decimal { precision, scale } => {
            let text = match &value {
                Value::Whole(n) => n.to_string(),
                // More digits than any decimal has.
                Value::Number(v) if v.is_infinite() => {
                    let sign = if *v < 0.0 { "-" } else { "" };
                    format!("{sign}{}", "9".repeat(40))
                }
                // The shortest text that reads back as the same double, and so the number
                // that R sent. `Display` never writes an exponent.
                Value::Number(v) => format!("{v}"),
                Value::Text(s) => s.clone(),
                _ => return wanted("a number"),
            };
            match Place::decimal(&text, *precision, *scale) {
                Some(place) => place,
                None if text.contains(['e', 'E']) => {
                    wanted("a number written out in full, without an exponent")
                }
                None => wanted("a number"),
            }
        }
        PrimitiveType::Date => {
            let make = |n: i64| Datum::date(n as i32);
            match &value {
                Value::Days(d) => Place::counted(*d, INT, 1, make),
                Value::Whole(n) => Place::whole(*n, INT, make),
                Value::Number(v) => Place::counted(*v, INT, 1, make),
                Value::Text(s) => Datum::date_from_str(s)
                    .map(Place::At)
                    .map_err(|e| ctx("invalid date", e)),
                Value::Instant(_) => Err(RError::new(format!(
                    "cannot compare column {col:?} (Iceberg type {ty}) against a time: which \
                     day that is depends on the time zone.\n\
                     Give the date that is meant, for example with as.Date(x, tz = \"UTC\")."
                ))),
                _ => wanted("a date"),
            }
        }
        PrimitiveType::Time => match &value {
            Value::Clock(micros) => {
                let (below, above) = (micros.floor() as i128, micros.ceil() as i128);
                Place::among(below, above, 0, 86_400_000_000 - 1, |n| {
                    Datum::time_micros(n as i64).map_err(|e| ctx("invalid time", e))
                })
            }
            Value::Text(s) => Datum::time_from_str(s)
                .map(Place::At)
                .map_err(|e| ctx("invalid time", e)),
            _ => wanted("a time of day, such as hms::as_hms(\"12:00:00\")"),
        },
        PrimitiveType::Timestamp => instants(Datum::timestamp_micros, 1, &|s| {
            Datum::timestamp_from_str(s.trim_end_matches('Z'))
                .map_err(|e| bad_timestamp(s, col, ty, e))
        }),
        PrimitiveType::Timestamptz => instants(Datum::timestamptz_micros, 1, &|s| {
            Datum::timestamptz_from_str(s).map_err(|e| bad_timestamp(s, col, ty, e))
        }),
        // Datum has only a parser that counts microseconds, and does not convert between
        // the two: a bound in microseconds would leave out the wrong files.
        PrimitiveType::TimestampNs => instants(Datum::timestamp_nanos, 1000, &|s| {
            let at = s.trim_end_matches('Z').parse::<NaiveDateTime>();
            let at = at.map_err(|e| bad_timestamp(s, col, ty, e))?;
            nanos(at.and_utc(), s, col, ty).map(Datum::timestamp_nanos)
        }),
        PrimitiveType::TimestamptzNs => instants(Datum::timestamptz_nanos, 1000, &|s| {
            let at = s.parse::<DateTime<Utc>>();
            let at = at.map_err(|e| bad_timestamp(s, col, ty, e))?;
            nanos(at, s, col, ty).map(Datum::timestamptz_nanos)
        }),
        PrimitiveType::String => match value {
            Value::Text(s) => Ok(Place::At(Datum::string(s))),
            _ => wanted("a string"),
        },
        PrimitiveType::Uuid => match value {
            Value::Text(s) => Datum::uuid_from_str(s)
                .map(Place::At)
                .map_err(|e| ctx("invalid UUID", e)),
            _ => wanted("a uuid as a string"),
        },
        PrimitiveType::Binary => match value {
            Value::Bytes(b) => Ok(Place::At(Datum::binary(b))),
            _ => wanted("a raw vector or a blob"),
        },
        PrimitiveType::Fixed(n) => match value {
            Value::Bytes(b) if b.len() as u64 == *n => Ok(Place::At(Datum::fixed(b))),
            Value::Bytes(b) => Err(RError::new(format!(
                "column {col:?} is fixed[{n}], so it can only equal a value of exactly {n} \
                 bytes, not {}.",
                b.len()
            ))),
            _ => wanted("a raw vector or a blob"),
        },
        // `is.na()` needs no value and never gets here; nothing else can be asked of a
        // column that holds only nulls, or of a shape.
        PrimitiveType::Unknown | PrimitiveType::Geometry(_) | PrimitiveType::Geography(_) => {
            Err(RError::new(format!(
                "cannot compare column {col:?} with a value: Iceberg defines no comparison \
                 for its type, {ty}. Only is.na() can be pushed down; read the column and \
                 filter it in R after collecting."
            )))
        }
    }
}

/// Report a time that would not parse.
fn bad_timestamp<E: std::error::Error + 'static>(
    s: &str,
    col: &str,
    ty: &PrimitiveType,
    e: E,
) -> RError {
    if NaiveDate::parse_from_str(s, "%Y-%m-%d").is_ok() {
        return date_for_instant(s, col, ty);
    }
    ctx("invalid timestamp", e)
}

/// Comparing a column of times with a date is a natural thing to write, and has no one
/// meaning: which midnight is it, and in `==` is it the whole day? So the caller is asked.
fn date_for_instant(day: &str, col: &str, ty: &PrimitiveType) -> RError {
    RError::new(format!(
        "cannot compare column {col:?} (Iceberg type {ty}) against the date {day:?}: Iceberg \
         does not widen a date to a timestamp, so the comparison has no unambiguous \
         meaning.\n\
         Give the instant instead, e.g. as.POSIXct(\"{day} 00:00:00\", tz = \"UTC\")."
    ))
}

fn show_day(days: f64) -> String {
    NaiveDate::from_ymd_opt(1970, 1, 1)
        .and_then(|d| d.checked_add_signed(TimeDelta::try_days(days as i64)?))
        .map_or_else(|| "Inf".to_string(), |d| d.to_string())
}

fn nanos(at: DateTime<Utc>, s: &str, col: &str, ty: &PrimitiveType) -> RResult<i64> {
    at.timestamp_nanos_opt().ok_or_else(|| {
        RError::new(format!(
            "cannot compare column {col:?} (Iceberg type {ty}) against {s:?}: a nanosecond \
             timestamp only spans 1677-09-21 to 2262-04-11."
        ))
    })
}

extendr_module! {
    mod predicate;
    fn rs_number_text;
}

#[cfg(test)]
mod tests {
    use super::*;

    fn json(text: &str) -> Json {
        serde_json::from_str(text).expect("test literal is valid JSON")
    }

    fn at(text: &str, ty: PrimitiveType) -> Datum {
        match place(&json(text), &ty, "x").unwrap() {
            Place::At(d) => d,
            other => panic!("{text} is not a value of {ty}: {other:?}"),
        }
    }

    fn between(text: &str, ty: PrimitiveType) -> (Option<String>, Option<String>) {
        match place(&json(text), &ty, "x").unwrap() {
            Place::Between(a, b) => (a.map(|d| d.to_string()), b.map(|d| d.to_string())),
            other => panic!("{text} is a value of {ty}: {other:?}"),
        }
    }

    fn some(below: &str, above: &str) -> (Option<String>, Option<String>) {
        let one = |s: &str| (!s.is_empty()).then(|| s.to_string());
        (one(below), one(above))
    }

    fn decimal(precision: u32, scale: u32) -> PrimitiveType {
        PrimitiveType::Decimal { precision, scale }
    }

    /// What R says of a condition on `x`, which is missing or a number.
    fn in_r(node: &Node, x: Option<f64>) -> Option<bool> {
        let number = |json: &Json| json.as_f64().unwrap();
        let known = x.filter(|x| !x.is_nan());
        let compare =
            |value: &Json, holds: fn(f64, f64) -> bool| Some(holds(known?, number(value)));
        match node {
            Node::And { args } => {
                let args: Vec<_> = args.iter().map(|arg| in_r(arg, x)).collect();
                let all = || args.iter().all(|arg| *arg == Some(true)).then_some(true);
                if args.contains(&Some(false)) {
                    Some(false)
                } else {
                    all()
                }
            }
            Node::Or { args } => {
                let args: Vec<_> = args.iter().map(|arg| in_r(arg, x)).collect();
                let none = || args.iter().all(|arg| *arg == Some(false)).then_some(false);
                if args.contains(&Some(true)) {
                    Some(true)
                } else {
                    none()
                }
            }
            Node::Not { arg } => in_r(arg, x).map(|holds| !holds),
            Node::IsTrue { arg } => Some(in_r(arg, x) == Some(true)),
            Node::AlwaysTrue => Some(true),
            Node::AlwaysFalse => Some(false),
            Node::IsNull { .. } => Some(known.is_none()),
            Node::IsNotNull { .. } => Some(known.is_some()),
            Node::IsNan { .. } => Some(x.is_some_and(f64::is_nan)),
            Node::IsNotNan { .. } => Some(!x.is_some_and(f64::is_nan)),
            Node::Eq { value, .. } => compare(value, |x, v| x == v),
            Node::Ne { value, .. } => compare(value, |x, v| x != v),
            Node::Lt { value, .. } => compare(value, |x, v| x < v),
            Node::Lte { value, .. } => compare(value, |x, v| x <= v),
            Node::Gt { value, .. } => compare(value, |x, v| x > v),
            Node::Gte { value, .. } => compare(value, |x, v| x >= v),
            Node::StartsWith { .. } => unreachable!("x is a number"),
            Node::In {
                values, na, nan, ..
            } => Some(match x {
                None => *na,
                Some(x) if x.is_nan() => *nan,
                Some(x) => values.iter().any(|value| number(value) == x),
            }),
        }
    }

    /// What iceberg-rust says of a predicate on it, row by row: a comparison with a null is
    /// null, and floats are in the order of their bits.
    fn in_iceberg(predicate: &Predicate, x: Option<f64>) -> Option<bool> {
        use iceberg::expr::PredicateOperator as Op;
        let order = |d: &Datum| match d.literal() {
            PrimitiveLiteral::Double(v) => Some(x?.total_cmp(&v.0)),
            other => panic!("not a double: {other:?}"),
        };
        match predicate {
            Predicate::AlwaysTrue => Some(true),
            Predicate::AlwaysFalse => Some(false),
            Predicate::And(both) => match both.inputs().map(|side| in_iceberg(side, x)) {
                [Some(true), Some(true)] => Some(true),
                [a, b] if a == Some(false) || b == Some(false) => Some(false),
                _ => None,
            },
            Predicate::Or(both) => match both.inputs().map(|side| in_iceberg(side, x)) {
                [Some(false), Some(false)] => Some(false),
                [a, b] if a == Some(true) || b == Some(true) => Some(true),
                _ => None,
            },
            Predicate::Unary(one) => Some(match one.op() {
                Op::IsNull => x.is_none(),
                Op::NotNull => x.is_some(),
                Op::IsNan => x.is_some_and(f64::is_nan),
                Op::NotNan => !x.is_some_and(f64::is_nan),
                op => panic!("not about one value: {op}"),
            }),
            Predicate::Binary(with) => order(with.literal()).map(|order| match with.op() {
                Op::Eq => order.is_eq(),
                Op::NotEq => order.is_ne(),
                Op::LessThan => order.is_lt(),
                Op::LessThanOrEq => order.is_le(),
                Op::GreaterThan => order.is_gt(),
                Op::GreaterThanOrEq => order.is_ge(),
                op => panic!("not a comparison: {op}"),
            }),
            Predicate::Set(of) => {
                x?;
                let found = of
                    .literals()
                    .iter()
                    .any(|d| order(d).is_some_and(|o| o.is_eq()));
                Some(found == (of.op() == Op::In))
            }
            // Negations are for this module to work out.
            Predicate::Not(_) => panic!("{predicate} negates"),
        }
    }

    #[test]
    fn a_predicate_keeps_the_rows_that_r_keeps() {
        use iceberg::spec::NestedField;
        let x = NestedField::optional(1, "x", Type::Primitive(PrimitiveType::Double));
        let schema = Schema::builder().with_fields([x.into()]);
        let schema = schema.build().unwrap();
        let columns = Columns {
            schema: &schema,
            case_sensitive: true,
        };

        // Conditions, two of them together, and those once more.
        let one: Vec<String> = [
            r#"{"op":"gt","col":"x","value":0}"#,
            r#"{"op":"lte","col":"x","value":1}"#,
            r#"{"op":"eq","col":"x","value":0}"#,
            r#"{"op":"is_null","col":"x"}"#,
            r#"{"op":"is_nan","col":"x"}"#,
            r#"{"op":"in","col":"x","values":[0,1]}"#,
            r#"{"op":"in","col":"x","values":[2],"na":true}"#,
            r#"{"op":"in","col":"x","values":[],"nan":true}"#,
            r#"{"op":"always_true"}"#,
        ]
        .map(String::from)
        .into();
        let together = |some: &[String]| {
            let mut all = Vec::new();
            for a in some {
                all.push(format!(r#"{{"op":"not","arg":{a}}}"#));
                all.push(format!(r#"{{"op":"is_true","arg":{a}}}"#));
                for b in some.iter().step_by(1 + some.len() / 40) {
                    all.push(format!(r#"{{"op":"and","args":[{a},{b}]}}"#));
                    all.push(format!(r#"{{"op":"or","args":[{a},{b}]}}"#));
                }
            }
            all
        };
        let two = together(&one);
        let more = together(&two);
        assert!(more.len() > 5000);

        let values = [
            None,
            Some(f64::NAN),
            Some(-0.0),
            Some(0.0),
            Some(-1.0),
            Some(1.0),
            Some(2.0),
        ];
        for text in one.iter().chain(&two).chain(&more) {
            let node: Node = serde_json::from_str(text).unwrap();
            for rows in [Rows::True, Rows::False, Rows::NotTrue, Rows::NotFalse] {
                let predicate = columns.build(&node, rows).unwrap();
                for x in values {
                    let wanted = match rows {
                        Rows::True => in_r(&node, x) == Some(true),
                        Rows::False => in_r(&node, x) == Some(false),
                        Rows::NotTrue => in_r(&node, x) != Some(true),
                        Rows::NotFalse => in_r(&node, x) != Some(false),
                    };
                    let kept = in_iceberg(&predicate, x) == Some(true);
                    assert_eq!(kept, wanted, "{x:?}, {rows:?} of {text}: {predicate}");
                }
            }
        }
    }

    #[test]
    fn a_number_is_read_to_its_last_digit() {
        // serde_json reads the third as the number after it, unless it is told not to.
        for v in [0.1 + 0.2, f64::MAX, 0.304_906_789_123_456_7, 5e-324] {
            assert_eq!(
                at(&format!("{v:.340}"), PrimitiveType::Double),
                Datum::double(v)
            );
        }
    }

    #[test]
    fn a_number_is_written_as_the_same_one() {
        for (x, text) in [
            (0.0, "0"),
            (-3.0, "-3"),
            (0.5, "0.5"),
            (0.1 + 0.2, "0.30000000000000004"),
            (1e-7, "1e-7"),
            (72_057_594_037_927_952.0, "72057594037927952"),
            (1e22, "1e22"),
            (5e-324, "5e-324"),
            (f64::MAX, "1.7976931348623157e308"),
            (f64::NEG_INFINITY, "-Inf"),
        ] {
            assert_eq!(number_text(x), text);
        }
        // Doubles of every size, by their bits.
        let mut bits = 1_u64;
        for _ in 0..100_000 {
            bits = bits.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
            let x = f64::from_bits(bits);
            if x.is_finite() {
                let read = json(&number_text(x)).as_f64().unwrap();
                assert_eq!(read.to_bits(), x.to_bits(), "{x:e}");
            }
        }
    }

    #[test]
    fn whole_numbers_are_found_or_lie_between_two() {
        use PrimitiveType::{Int, Long};
        assert_eq!(at("7", Int), Datum::int(7));
        assert_eq!(at("-9223372036854775808", Long), Datum::long(i64::MIN));
        // Past 2^53, so it arrives as a double.
        assert_eq!(at("1e18", Long), Datum::long(1_000_000_000_000_000_000i64));
        // An integer64 is exact.
        let exact = r#"{"int64":"9007199254740993"}"#;
        assert_eq!(at(exact, Long), Datum::long(9_007_199_254_740_993i64));
        assert_eq!(between("2.5", Int), some("2", "3"));
        assert_eq!(between("-2.5", Long), some("-3", "-2"));
        // Beyond the last value, and not equal to it.
        assert_eq!(between("3000000000", Int), some("2147483647", ""));
        assert_eq!(between("-1e19", Long), some("", "-9223372036854775808"));
        // 2^63, which is what i64::MAX is as a double.
        assert_eq!(
            between("9223372036854775808", Long),
            some("9223372036854775807", "")
        );
        assert_eq!(
            between(r#"{"number":"-Inf"}"#, Int),
            some("", "-2147483648")
        );
    }

    #[test]
    fn a_double_lies_between_two_floats() {
        assert_eq!(at("0.5", PrimitiveType::Float), Datum::float(0.5f32));
        assert_eq!(
            between("0.1", PrimitiveType::Float),
            some("0.099999994", "0.1")
        );
        assert_eq!(
            at(r#"{"number":"Inf"}"#, PrimitiveType::Float),
            Datum::float(f32::INFINITY)
        );
        let (below, above) = between("1e300", PrimitiveType::Float);
        assert_eq!(below, Some(f32::MAX.to_string()));
        assert_eq!(above, Some("inf".to_string()));
    }

    #[test]
    fn a_decimal_has_the_places_of_its_column() {
        let mantissa = |m: i128, p, s| Datum::decimal_from_mantissa(m, p, s).unwrap();
        // The text that R writes for 2e-8, and serde_json would write as "2e-8".
        assert_eq!(
            at("0.000000020000000000000001", decimal(18, 8)),
            mantissa(2, 18, 8)
        );
        assert_eq!(
            at("100000000000000000000", decimal(38, 2)),
            mantissa(10i128.pow(22), 38, 2)
        );
        assert_eq!(at("\"-1.50\"", decimal(9, 1)), mantissa(-15, 9, 1));
        assert_eq!(at("\".5\"", decimal(9, 2)), mantissa(50, 9, 2));
        assert_eq!(between("1.239", decimal(9, 2)), some("1.23", "1.24"));
        assert_eq!(between("-1.239", decimal(9, 2)), some("-1.24", "-1.23"));
        assert_eq!(between("1000", decimal(3, 0)), some("999", ""));
        assert_eq!(
            between(r#"{"number":"Inf"}"#, decimal(3, 1)),
            some("99.9", "")
        );
        let long = format!("\"-{}\"", "9".repeat(60));
        assert_eq!(between(&long, decimal(3, 0)), some("", "-999"));
        for (text, why) in [("\"1e5\"", "without an exponent"), ("\"x\"", "a number")] {
            let e = place(&json(text), &decimal(9, 2), "x").unwrap_err();
            assert!(e.to_string().contains(why), "{e}");
        }
    }

    #[test]
    fn dates_and_times_are_counts() {
        use PrimitiveType::{Date, Time, Timestamp, TimestampNs, Timestamptz};
        assert_eq!(at(r#"{"days":"1"}"#, Date), Datum::date(1));
        assert_eq!(at("\"1970-01-02\"", Date), Datum::date(1));
        assert_eq!(
            between(r#"{"days":"0.5"}"#, Date),
            some("1970-01-01", "1970-01-02")
        );
        assert_eq!(
            at(r#"{"instant":"-1"}"#, Timestamp),
            Datum::timestamp_micros(-1)
        );
        assert_eq!(
            at(r#"{"instant":"2"}"#, Timestamptz),
            Datum::timestamptz_micros(2)
        );
        assert_eq!(
            at(r#"{"instant":"2"}"#, TimestampNs),
            Datum::timestamp_nanos(2000)
        );
        // The year 1, which nanoseconds do not reach.
        let first = r#"{"instant":"-62135596800000000"}"#;
        assert_eq!(
            at(first, Timestamp),
            Datum::timestamp_micros(-62_135_596_800_000_000)
        );
        assert!(matches!(
            place(&json(first), &TimestampNs, "x").unwrap(),
            Place::Between(None, Some(_))
        ));
        assert_eq!(at(r#"{"clock":"5"}"#, Time), Datum::time_micros(5).unwrap());
        assert_eq!(
            between(r#"{"clock":"86400000000"}"#, Time),
            some("23:59:59.999999", "")
        );
        let e = place(&json(r#"{"days":"19875"}"#), &Timestamptz, "x").unwrap_err();
        assert!(
            e.to_string().contains("against the date \"2024-06-01\""),
            "{e}"
        );
        let e = place(&json(r#"{"instant":"0"}"#), &Date, "x").unwrap_err();
        assert!(e.to_string().contains("as.Date"), "{e}");
    }
}
