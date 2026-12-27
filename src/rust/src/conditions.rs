//! The conditions of a filter that only R can evaluate.
//!
//! Iceberg compares a column with a value. What else a filter asks is asked of the rows that
//! Iceberg's part of it has left, a batch at a time: R gets the columns that it needs, and says
//! which rows stay. It happens where every way of reading a scan passes by, so that a limit, a
//! count and an append of a scan see the rows that match, and no others.

use std::mem::ManuallyDrop;
use std::thread::{self, ThreadId};

use arrow::compute::filter_record_batch;
use arrow_array::{BooleanArray, RecordBatch, RecordBatchIterator};
use extendr_api::prelude::*;
use iceberg::spec::Schema;

use crate::arrow_bridge::{export_reader, handed_over};
use crate::convert::ForR;
use crate::errors::{RError, RResult};

/// The error if R could not say which rows stay. R has kept the reason, and `raise()` in
/// R/errors.R looks for this text to tell it.
const FAILED: &str = "a condition of the filter failed in R";

/// Conditions that R evaluates; see `conditions_in_r()` in R/conditions.R.
pub struct Conditions {
    /// Says for each row of the columns at `address` whether it stays.
    ask: RFunction,
    address: String,
    needed: Vec<String>,
    /// How many columns of a batch were asked for, if not all were. The rest is for `ask`.
    keep: Option<usize>,
    for_r: ForR,
}

/// An R function. Only R's own thread may call it or let go of it.
struct RFunction {
    function: ManuallyDrop<Function>,
    home: ThreadId,
}

// SAFETY: what reads batches has to be `Send`, because an Arrow stream could be read on any
// thread. Every use of the function looks first whether it is on the thread it came from.
unsafe impl Send for RFunction {}

impl RFunction {
    fn new(function: Function) -> Self {
        Self {
            function: ManuallyDrop::new(function),
            home: thread::current().id(),
        }
    }

    fn call(&self, rows: usize) -> RResult<Robj> {
        if thread::current().id() != self.home {
            return Err("only R's own thread can evaluate this scan's filter".into());
        }
        // R catches its errors itself, and an interrupt. What gets here is for neither.
        Ok(self.function.call(pairlist!(rows as i32))?)
    }
}

impl Drop for RFunction {
    fn drop(&mut self) {
        // Elsewhere it is rather never let go of than while R is at work.
        if thread::current().id() == self.home {
            // SAFETY: dropped here, once.
            unsafe { ManuallyDrop::drop(&mut self.function) };
        }
    }
}

impl Conditions {
    /// `select` gets the columns that only the conditions need.
    pub fn new(
        from_r: Nullable<List>,
        select: &mut Option<Vec<String>>,
        schema: &Schema,
    ) -> RResult<Option<Self>> {
        let NotNull(from_r) = from_r else {
            return Ok(None);
        };
        let internal = || RError::from("internal error: cannot read the conditions for R");
        let needed = from_r.dollar("columns")?.as_string_vector();
        let needed = needed.ok_or_else(internal)?;
        let keep = select.as_ref().map(Vec::len);
        if let Some(select) = select {
            for column in &needed {
                if !select.contains(column) {
                    select.push(column.clone());
                }
            }
        }
        Ok(Some(Self {
            ask: RFunction::new(from_r.dollar("ask")?.as_function().ok_or_else(internal)?),
            address: from_r
                .dollar("address")?
                .as_str()
                .ok_or_else(internal)?
                .to_string(),
            needed,
            keep,
            for_r: ForR::new(schema, true),
        }))
    }

    /// The rows of a batch that stay, without the columns that nobody asked for.
    pub fn apply(&self, batch: RecordBatch) -> RResult<RecordBatch> {
        let e = |e| RError::new(format!("internal error: {e}"));
        let at: Result<Vec<usize>, _> = self
            .needed
            .iter()
            .map(|column| batch.schema_ref().index_of(column))
            .collect();
        let columns = batch.project(&at.map_err(e)?).map_err(e)?;
        let columns = self.for_r.convert_batch(columns).map_err(e)?;
        self.for_r.check(&columns)?;
        let stay = self.which(columns)?;
        let batch = match self.keep {
            Some(keep) => batch.project(&(0..keep).collect::<Vec<_>>()).map_err(e)?,
            None => batch,
        };
        if stay.true_count() == batch.num_rows() {
            return Ok(batch);
        }
        filter_record_batch(&batch, &stay).map_err(e)
    }

    fn which(&self, columns: RecordBatch) -> RResult<BooleanArray> {
        let rows = columns.num_rows();
        handed_over(&columns);
        let schema = columns.schema();
        let one = RecordBatchIterator::new([Ok(columns)], schema);
        export_reader(&self.address, Box::new(one))?;
        let answer = self.ask.call(rows)?;
        match answer.as_logical_slice() {
            Some(answer) if answer.len() == rows => {
                Ok(answer.iter().map(|stays| Some(stays.is_true())).collect())
            }
            _ => Err(FAILED.into()),
        }
    }
}
