//! Commits, and finding out whether one happened.
//!
//! A catalog can make a change and lose the answer: the server or a proxy fails
//! once the work is done, or the connection drops. Taking that for a refusal has a
//! price. An append that then deletes its files has destroyed the table, because
//! the table names them. A schema change that is reported as failed has happened.
//!
//! So no change is reported as failed, and no file is deleted, before the table was
//! looked at again. Every change to a table goes through `commit()`, which does
//! that, and `Careful` stands between iceberg-rust's transactions and the catalog
//! to remember what was sent.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use extendr_api::prelude::*;
use futures::StreamExt;
use iceberg::io::FileIO;
use iceberg::spec::{Schema, TableMetadata, TableMetadataRef, UnboundPartitionField};
use iceberg::table::Table;
use iceberg::transaction::Transaction;
use iceberg::{
    Catalog, CommitErrorKind, ErrorKind, Namespace, NamespaceIdent, TableCommit, TableCreation,
    TableIdent, TableUpdate, UpdateTableResult,
};
use uuid::Uuid;

use crate::errors::{Kind, RError, RResult, ctx};
use crate::runtime::{Failed, Stopped, block_on, timeout_duration, wait_for};
use crate::storage::Noted;
use crate::table::RTable;

/// What became of a commit that was sent.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Fate {
    /// The connection could not be made, so it never arrived.
    NotSent,
    /// The catalog said no.
    Refused,
    /// The answer did not arrive, or does not say.
    Unknown,
}

impl Fate {
    fn of(e: &iceberg::Error) -> Fate {
        match e.kind() {
            ErrorKind::Commit(CommitErrorKind::Conflict) | ErrorKind::TableNotFound => {
                return Fate::Refused;
            }
            ErrorKind::Commit(CommitErrorKind::StateUnknown) => return Fate::Unknown,
            _ => {}
        }
        // A 4xx is a refusal, except for the one that says the server gave up
        // waiting.
        let status = e.context().iter().find(|(key, _)| *key == "status");
        if status.is_some_and(|(_, s)| s.starts_with('4') && !s.starts_with("408")) {
            return Fate::Refused;
        }
        let unreachable = |e: &(dyn std::error::Error + 'static)| {
            e.downcast_ref::<reqwest::Error>()
                .is_some_and(reqwest::Error::is_connect)
        };
        if std::iter::successors(std::error::Error::source(e), |e| e.source()).any(unreachable) {
            return Fate::NotSent;
        }
        Fate::Unknown
    }
}

/// One commit that a transaction sent, and what it would change.
#[derive(Debug)]
struct Attempt {
    updates: Vec<TableUpdate>,
    fate: Fate,
}

/// The catalog as a transaction sees it: the same, with a memory.
#[derive(Debug)]
struct Careful<'a> {
    inner: &'a dyn Catalog,
    /// See `RCatalog`.
    local: bool,
    /// The table the user's handle is of. Another one under its name is not it.
    ident: &'a TableIdent,
    uuid: Uuid,
    /// The table as it was last loaded, which is what the next commit builds on.
    base: Mutex<Option<TableMetadataRef>>,
    attempts: Mutex<Vec<Attempt>>,
}

/// What a look at the table found.
enum Seen {
    /// The change, in this table.
    Made(Box<Table>),
    /// That it was not made, and will not be.
    NotMade,
    /// Not enough to tell.
    Unknown,
}

impl<'a> Careful<'a> {
    fn new(tbl: &'a RTable) -> Self {
        Careful {
            inner: tbl.catalog.as_ref(),
            local: tbl.local,
            ident: tbl.table.identifier(),
            uuid: tbl.metadata().uuid(),
            base: Mutex::new(None),
            attempts: Mutex::new(Vec::new()),
        }
    }

    fn attempts(&self) -> std::sync::MutexGuard<'_, Vec<Attempt>> {
        self.attempts.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Look for the change in the table, after a commit that did not say it was
    /// made.
    ///
    /// Three times over about a second when it may still be on its way. `limit` is
    /// for each look.
    fn look(&self, limit: Option<Duration>) -> Seen {
        let attempts = self.attempts();
        if attempts.iter().all(|a| a.fate == Fate::NotSent) {
            return Seen::NotMade;
        }
        let refused = self.local || attempts.iter().all(|a| a.fate != Fate::Unknown);
        let pauses: &[u64] = if refused { &[0] } else { &[0, 200, 1000] };
        let mut looked = false;
        for pause in pauses {
            let now = wait_for(
                async {
                    tokio::time::sleep(Duration::from_millis(*pause)).await;
                    self.inner.load_table(self.ident).await
                },
                limit,
            );
            match now {
                Ok(Ok(table)) => {
                    looked = true;
                    let metadata = table.metadata();
                    if metadata.uuid() == self.uuid
                        && attempts
                            .iter()
                            .any(|a| made(&a.updates, metadata) == Some(true))
                    {
                        return Seen::Made(Box::new(table));
                    }
                }
                Ok(Err(_)) => {}
                Err(_) => break,
            }
        }
        if refused && looked {
            Seen::NotMade
        } else {
            Seen::Unknown
        }
    }
}

/// Use what the table already has, by its id, where `updates` would add it again.
///
/// An id of -1 refers to the last schema, partition spec or sort order that the same
/// commit added. A table that has an equal one gets no second, and Java's servers then
/// refuse the reference: "Cannot set last added schema: no schema has been added". So
/// dropping a column that was just added failed, and so did going back to an earlier
/// sort order.
fn reuse(updates: Vec<TableUpdate>, table: &TableMetadata) -> Vec<TableUpdate> {
    let (mut last_schema, mut last_spec, mut last_order) = (-1, -1, -1);
    let mut out = Vec::with_capacity(updates.len());
    for update in updates {
        out.push(match update {
            TableUpdate::AddSchema { schema } => {
                let ids = |s: &Schema| s.identifier_field_ids().collect::<HashSet<_>>();
                let equal = table
                    .schemas_iter()
                    .find(|s| s.as_struct() == schema.as_struct() && ids(s) == ids(&schema));
                last_schema = equal.map_or(-1, |s| s.schema_id());
                if equal.is_some() {
                    continue;
                }
                TableUpdate::AddSchema { schema }
            }
            TableUpdate::AddSpec { spec } => {
                let equal = table.partition_specs_iter().find(|s| {
                    same_fields(s.as_ref().clone().into_unbound().fields(), spec.fields())
                });
                last_spec = equal.map_or(-1, |s| s.spec_id());
                if equal.is_some() {
                    continue;
                }
                TableUpdate::AddSpec { spec }
            }
            TableUpdate::AddSortOrder { sort_order } => {
                let equal = table
                    .sort_orders_iter()
                    .find(|o| o.fields == sort_order.fields);
                last_order = equal.map_or(-1, |o| o.order_id);
                if equal.is_some() {
                    continue;
                }
                TableUpdate::AddSortOrder { sort_order }
            }
            TableUpdate::SetCurrentSchema { schema_id: -1 } => TableUpdate::SetCurrentSchema {
                schema_id: last_schema,
            },
            TableUpdate::SetDefaultSpec { spec_id: -1 } => {
                TableUpdate::SetDefaultSpec { spec_id: last_spec }
            }
            TableUpdate::SetDefaultSortOrder { sort_order_id: -1 } => {
                TableUpdate::SetDefaultSortOrder {
                    sort_order_id: last_order,
                }
            }
            other => other,
        });
    }
    out
}

/// Whether two partition specs are the same but for their ids.
fn same_fields(a: &[UnboundPartitionField], b: &[UnboundPartitionField]) -> bool {
    a.len() == b.len()
        && a.iter().zip(b).all(|(a, b)| {
            a.source_ids() == b.source_ids()
                && a.transform() == b.transform()
                && a.name() == b.name()
        })
}

/// Whether `table` has what `updates` asked for, or `None` when that cannot be told.
fn made(updates: &[TableUpdate], table: &TableMetadata) -> Option<bool> {
    // A snapshot's id is drawn at random for each attempt, so it answers for
    // everything that was sent with it.
    let mut added = updates.iter().filter_map(|u| match u {
        TableUpdate::AddSnapshot { snapshot } => Some(snapshot.snapshot_id()),
        _ => None,
    });
    if let Some(id) = added.next() {
        return Some(table.snapshot_by_id(id).is_some());
    }
    let mut sure = true;
    for update in updates {
        match shows(update, updates, table) {
            Some(true) => {}
            Some(false) => return Some(false),
            None => sure = false,
        }
    }
    sure.then_some(true)
}

/// `made()` for one of the updates. An id of -1 is the last thing that the same
/// commit added.
fn shows(update: &TableUpdate, all: &[TableUpdate], table: &TableMetadata) -> Option<bool> {
    Some(match update {
        TableUpdate::SetProperties { updates } => updates
            .iter()
            .all(|(key, value)| table.properties().get(key) == Some(value)),
        TableUpdate::RemoveProperties { removals } => removals
            .iter()
            .all(|key| !table.properties().contains_key(key)),
        TableUpdate::AddSchema { schema } => table
            .schemas_iter()
            .any(|s| s.as_struct() == schema.as_struct()),
        TableUpdate::SetCurrentSchema { schema_id: -1 } => {
            let added = all.iter().rev().find_map(|u| match u {
                TableUpdate::AddSchema { schema } => Some(schema),
                _ => None,
            });
            added?.as_struct() == table.current_schema().as_struct()
        }
        TableUpdate::SetCurrentSchema { schema_id } => table.current_schema_id() == *schema_id,
        TableUpdate::AddSpec { spec } => table
            .partition_specs_iter()
            .any(|s| same_fields(s.as_ref().clone().into_unbound().fields(), spec.fields())),
        TableUpdate::SetDefaultSpec { spec_id: -1 } => {
            let added = all.iter().rev().find_map(|u| match u {
                TableUpdate::AddSpec { spec } => Some(spec),
                _ => None,
            });
            let now = table.default_partition_spec().as_ref().clone();
            same_fields(added?.fields(), now.into_unbound().fields())
        }
        TableUpdate::SetDefaultSpec { spec_id } => table.default_partition_spec_id() == *spec_id,
        TableUpdate::AddSortOrder { sort_order } => table
            .sort_orders_iter()
            .any(|o| o.fields == sort_order.fields),
        TableUpdate::SetDefaultSortOrder { sort_order_id: -1 } => {
            let added = all.iter().rev().find_map(|u| match u {
                TableUpdate::AddSortOrder { sort_order } => Some(sort_order),
                _ => None,
            });
            added?.fields == table.default_sort_order().fields
        }
        TableUpdate::SetDefaultSortOrder { sort_order_id } => {
            table.default_sort_order_id() == *sort_order_id
        }
        TableUpdate::SetSnapshotRef {
            ref_name,
            reference,
        } => table.refs().get(ref_name) == Some(reference),
        TableUpdate::RemoveSnapshotRef { ref_name } => table.snapshot_for_ref(ref_name).is_none(),
        TableUpdate::RemoveSnapshots { snapshot_ids } => snapshot_ids
            .iter()
            .all(|id| table.snapshot_by_id(*id).is_none()),
        TableUpdate::UpgradeFormatVersion { format_version } => {
            table.format_version() >= *format_version
        }
        TableUpdate::SetLocation { location } => table.location() == location,
        _ => return None,
    })
}

#[async_trait]
impl Catalog for Careful<'_> {
    async fn load_table(&self, table: &TableIdent) -> iceberg::Result<Table> {
        let found = self.inner.load_table(table).await?;
        if found.metadata().uuid() != self.uuid {
            // Columns are matched by field id, so what was meant for the old table
            // would land in whichever columns of the new one have those ids.
            return Err(iceberg::Error::new(
                ErrorKind::Commit(CommitErrorKind::Conflict),
                format!(
                    "{}.{} was dropped and created again after this handle was opened. Open it \
                     again with icebergr_table().",
                    table.namespace().as_ref().join("."),
                    table.name()
                ),
            ));
        }
        if let Ok(mut base) = self.base.lock() {
            *base = Some(found.metadata_ref());
        }
        Ok(found)
    }

    async fn update_table(&self, mut commit: TableCommit) -> iceberg::Result<UpdateTableResult> {
        let base = self.base.lock().ok().and_then(|base| base.clone());
        let updates = match base {
            Some(table) => reuse(commit.take_updates(), &table),
            None => commit.take_updates(),
        };
        self.attempts().push(Attempt {
            updates: updates.clone(),
            // Until it is answered, which it may never be: this future is dropped
            // when the user interrupts it, or runs out of time.
            fate: Fate::Unknown,
        });
        let commit = TableCommit::builder()
            .ident(commit.identifier().clone())
            .requirements(commit.take_requirements())
            .updates(updates)
            .build();
        let answer = self.inner.update_table(commit).await;
        if let (Err(e), Some(attempt)) = (&answer, self.attempts().last_mut()) {
            attempt.fate = Fate::of(e);
        }
        answer
    }

    // A transaction calls none of the rest.

    async fn list_namespaces(
        &self,
        parent: Option<&NamespaceIdent>,
    ) -> iceberg::Result<Vec<NamespaceIdent>> {
        self.inner.list_namespaces(parent).await
    }

    async fn create_namespace(
        &self,
        namespace: &NamespaceIdent,
        properties: HashMap<String, String>,
    ) -> iceberg::Result<Namespace> {
        self.inner.create_namespace(namespace, properties).await
    }

    async fn get_namespace(&self, namespace: &NamespaceIdent) -> iceberg::Result<Namespace> {
        self.inner.get_namespace(namespace).await
    }

    async fn namespace_exists(&self, namespace: &NamespaceIdent) -> iceberg::Result<bool> {
        self.inner.namespace_exists(namespace).await
    }

    async fn update_namespace(
        &self,
        namespace: &NamespaceIdent,
        properties: HashMap<String, String>,
    ) -> iceberg::Result<()> {
        self.inner.update_namespace(namespace, properties).await
    }

    async fn drop_namespace(&self, namespace: &NamespaceIdent) -> iceberg::Result<()> {
        self.inner.drop_namespace(namespace).await
    }

    async fn list_tables(&self, namespace: &NamespaceIdent) -> iceberg::Result<Vec<TableIdent>> {
        self.inner.list_tables(namespace).await
    }

    async fn create_table(
        &self,
        namespace: &NamespaceIdent,
        creation: TableCreation,
    ) -> iceberg::Result<Table> {
        self.inner.create_table(namespace, creation).await
    }

    async fn drop_table(&self, table: &TableIdent) -> iceberg::Result<()> {
        self.inner.drop_table(table).await
    }

    async fn purge_table(&self, table: &TableIdent) -> iceberg::Result<()> {
        self.inner.purge_table(table).await
    }

    async fn table_exists(&self, table: &TableIdent) -> iceberg::Result<bool> {
        self.inner.table_exists(table).await
    }

    async fn rename_table(&self, src: &TableIdent, dest: &TableIdent) -> iceberg::Result<()> {
        self.inner.rename_table(src, dest).await
    }

    async fn register_table(
        &self,
        table: &TableIdent,
        metadata_location: String,
    ) -> iceberg::Result<Table> {
        self.inner.register_table(table, metadata_location).await
    }

    async fn unregister_table(&self, table: &TableIdent) -> iceberg::Result<Table> {
        self.inner.unregister_table(table).await
    }
}

/// The table as it is now, or an error if it was dropped and created again since `tbl` was
/// opened. A commit looks for that itself; ask first when there is work before it.
pub fn same_table(tbl: &RTable, what: &str) -> RResult<Table> {
    let careful = Careful::new(tbl);
    block_on(careful.load_table(careful.ident)).map_err(|e| ctx(what, e))
}

/// The table as it is now, to make a change to it again.
#[extendr]
fn rs_same_table(tbl: ExternalPtr<RTable>) -> RResult<ExternalPtr<RTable>> {
    let now = same_table(&tbl, "could not make the change again")?;
    Ok(tbl.at(now))
}

/// Drop the table that was made for rows which could then not be added, if it is still as it
/// was made. Returns whether it is there without them.
#[extendr]
fn rs_undo_create(tbl: ExternalPtr<RTable>) -> bool {
    let ident = tbl.table.identifier();
    match same_table(&tbl, "could not look at the table") {
        Ok(now) if now.metadata_location() == tbl.table.metadata_location() => {
            // A server need not allow a purge.
            block_on(tbl.catalog.purge_table(ident)).is_err()
                && block_on(tbl.catalog.drop_table(ident)).is_err()
        }
        // It has the rows after all, or somebody else's.
        Ok(_) => false,
        Err(e) => !matches!(e.kind(), Kind::NotFound | Kind::Conflict),
    }
}

extendr_module! {
    mod commit;
    fn rs_same_table;
    fn rs_undo_create;
}

/// Files that exist only for a commit which has not been made yet.
#[derive(Clone)]
pub struct Written {
    file_io: FileIO,
    paths: Arc<Mutex<Vec<String>>>,
}

/// How many files to delete at the same time.
const DELETES: usize = 16;

/// How many files a message names. The condition has them all.
const NAMED: usize = 5;

impl Written {
    pub fn new(file_io: FileIO) -> Self {
        Written {
            file_io,
            paths: Arc::default(),
        }
    }

    pub fn add(&self, path: String) {
        if let Ok(mut paths) = self.paths.lock() {
            paths.push(path);
        }
    }

    fn paths(&self) -> Vec<String> {
        self.paths.lock().map(|p| p.clone()).unwrap_or_default()
    }

    /// Delete them, because the commit failed with `e`, and add to `e` what could
    /// not be deleted.
    pub fn remove(&self, e: RError) -> RError {
        let left = Arc::new(Mutex::new(self.paths()));
        let gone = |path: String| {
            let (file_io, left) = (self.file_io.clone(), left.clone());
            async move {
                let gone = match file_io.exists(&path).await {
                    Ok(false) => true,
                    _ => file_io.delete(&path).await.is_ok(),
                };
                if gone && let Ok(mut left) = left.lock() {
                    left.retain(|p| *p != path);
                }
            }
        };
        // Whatever ends this early leaves the rest in `left`.
        let _ = wait_for(
            futures::stream::iter(self.paths())
                .map(gone)
                .buffer_unordered(DELETES)
                .collect::<()>(),
            timeout_duration(),
        );
        let left = left.lock().map(|l| l.clone()).unwrap_or_default();
        if left.is_empty() {
            return e;
        }
        e.with_line(format!(
            "These files of the change could not be removed: {}",
            some_of(&left)
        ))
        .with_files(left)
    }
}

pub fn some_of(files: &[String]) -> String {
    let named = files[..files.len().min(NAMED)].join(", ");
    match files.len().saturating_sub(NAMED) {
        0 => named,
        more => format!("{named} and {more} more"),
    }
}

/// How long to look for a change after the user, or the clock, has ended the wait
/// for it.
const LAST_LOOK: Duration = Duration::from_secs(10);

/// Make the change that `add` puts into a transaction on `tbl`'s table.
///
/// `written` are the files the commit is about. They are deleted when it was
/// refused, with the manifests that name them, and kept when nobody can say.
pub fn commit(
    tbl: &RTable,
    what: &str,
    written: Option<&Written>,
    add: impl FnOnce(Transaction) -> iceberg::Result<Transaction>,
) -> RResult<ExternalPtr<RTable>> {
    let careful = Careful::new(tbl);
    let noted = Noted::start();
    let e = match block_on(async { add(Transaction::new(&tbl.table))?.commit(&careful).await }) {
        Ok(table) => return Ok(tbl.at(table)),
        Err(e) => e,
    };
    let manifests = noted.files();
    let interrupted = matches!(e, Failed::Stopped(Stopped::Interrupted));
    let limit = match e {
        Failed::Stopped(_) => Some(LAST_LOOK),
        Failed::Iceberg(_) => timeout_duration(),
    };
    let mut e = ctx(what, e);
    // Iceberg's metadata may not go back in time by more than a minute.
    let ahead = tbl.metadata().last_updated_ms() - chrono::Utc::now().timestamp_millis();
    if ahead > 60_000 {
        e = e.with_line(format!(
            "The table's last change is dated {} minutes ahead of this computer's clock. One of the \
             two clocks is wrong, and Iceberg refuses a change that is older than the one before \
             it.",
            (ahead + 59_999) / 60_000
        ));
    }
    match careful.look(limit) {
        Seen::Made(_) if interrupted => Err(RError::new(
            "Interrupted once the change was committed, so the table has it.",
        )
        .with_kind(Kind::Interrupted)),
        Seen::Made(table) => Ok(tbl.at(*table)),
        Seen::NotMade => {
            let written = match written {
                Some(written) => written.clone(),
                None => Written::new(tbl.table.file_io().clone()),
            };
            for manifest in manifests {
                written.add(manifest);
            }
            Err(written.remove(e))
        }
        Seen::Unknown => {
            if interrupted {
                e = RError::new(format!("{what}: interrupted before the catalog answered"));
            }
            let e = e.with_kind(Kind::Unknown).with_line(
                "Whether the change was made is not known. The table does not show it, and it may \
                 still arrive, so look at the table again, with icebergr_reload(), before trying \
                 again.",
            );
            Err(match written.map(Written::paths) {
                Some(files) if !files.is_empty() => e
                    .with_line(format!(
                        "The data files were kept, because the table needs them if the change was \
                         made: {}",
                        some_of(&files)
                    ))
                    .with_files(files),
                _ => e,
            })
        }
    }
}

#[cfg(test)]
mod tests {
    use iceberg::spec::{
        NestedField, NullOrder, PrimitiveType, SortDirection, SortField, SortOrder,
        TableMetadataBuilder, Transform, Type, UnboundPartitionSpec,
    };

    use super::*;

    fn schema(names: &[&str]) -> Schema {
        let fields = names.iter().zip(1..).map(|(name, id)| {
            NestedField::optional(id, *name, Type::Primitive(PrimitiveType::Int)).into()
        });
        Schema::builder().with_fields(fields).build().unwrap()
    }

    fn sorted(direction: SortDirection) -> SortOrder {
        let field = SortField::builder()
            .source_id(1)
            .direction(direction)
            .null_order(NullOrder::First)
            .transform(Transform::Identity)
            .build();
        let mut order = SortOrder::builder();
        order.with_sort_field(field).with_order_id(1);
        order.build_unbound().unwrap()
    }

    fn partitioned_by(name: &str) -> UnboundPartitionSpec {
        let field = UnboundPartitionField::builder()
            .source_ids(vec![1])
            .name(name.to_string())
            .transform(Transform::Bucket(4))
            .build()
            .unwrap();
        UnboundPartitionSpec::builder()
            .add_partition_field(field)
            .unwrap()
            .build()
    }

    /// A table that has had columns a and b, of which a is left, and is sorted by a.
    fn table() -> TableMetadata {
        let creation = TableCreation::builder()
            .name("t".to_string())
            .location("/wh/db/t".to_string())
            .schema(schema(&["a", "b"]))
            .sort_order(sorted(SortDirection::Ascending))
            .build();
        let change = |builder: TableMetadataBuilder, updates: Vec<TableUpdate>| {
            updates
                .into_iter()
                .fold(builder, |builder, update| update.apply(builder).unwrap())
                .build()
                .unwrap()
                .metadata
        };
        let table = change(
            TableMetadataBuilder::from_table_creation(creation).unwrap(),
            Vec::new(),
        );
        change(table.into_builder(None), set_schema(&["a"]))
    }

    fn set_schema(names: &[&str]) -> Vec<TableUpdate> {
        vec![
            TableUpdate::AddSchema {
                schema: schema(names),
            },
            TableUpdate::SetCurrentSchema { schema_id: -1 },
        ]
    }

    fn set_order(sort_order: SortOrder) -> Vec<TableUpdate> {
        vec![
            TableUpdate::AddSortOrder { sort_order },
            TableUpdate::SetDefaultSortOrder { sort_order_id: -1 },
        ]
    }

    fn set_spec(spec: UnboundPartitionSpec) -> Vec<TableUpdate> {
        vec![
            TableUpdate::AddSpec { spec },
            TableUpdate::SetDefaultSpec { spec_id: -1 },
        ]
    }

    #[test]
    fn what_a_table_has_already_is_referred_to_and_not_added() {
        let table = table();
        assert_eq!(
            reuse(set_schema(&["a", "b"]), &table),
            [TableUpdate::SetCurrentSchema { schema_id: 0 }]
        );
        assert_eq!(
            reuse(set_order(sorted(SortDirection::Ascending)), &table),
            [TableUpdate::SetDefaultSortOrder { sort_order_id: 1 }]
        );
        assert_eq!(
            reuse(set_spec(UnboundPartitionSpec::builder().build()), &table),
            [TableUpdate::SetDefaultSpec { spec_id: 0 }]
        );
        // What is new stays an addition, and -1 the last one added.
        for new in [
            set_schema(&["a", "c"]),
            set_order(sorted(SortDirection::Descending)),
            set_spec(partitioned_by("a_bucket")),
            vec![TableUpdate::SetCurrentSchema { schema_id: 0 }],
        ] {
            assert_eq!(reuse(new.clone(), &table), new);
        }
    }

    #[test]
    fn a_change_is_recognised_in_the_table_it_was_made_to() {
        let before = table();
        let apply = |updates: &[TableUpdate]| {
            updates
                .iter()
                .cloned()
                .fold(before.clone().into_builder(None), |b, u| {
                    u.apply(b).unwrap()
                })
                .build()
                .unwrap()
                .metadata
        };
        let owner = |value: &str| TableUpdate::SetProperties {
            updates: HashMap::from([("owner".to_string(), value.to_string())]),
        };
        for updates in [
            vec![owner("me")],
            set_schema(&["a", "c"]),
            vec![TableUpdate::SetCurrentSchema { schema_id: 0 }],
            set_order(sorted(SortDirection::Descending)),
            set_spec(partitioned_by("a_bucket")),
            vec![TableUpdate::SetLocation {
                location: "/wh/db/u".to_string(),
            }],
        ] {
            assert_eq!(made(&updates, &before), Some(false), "{updates:?}");
            assert_eq!(made(&updates, &apply(&updates)), Some(true), "{updates:?}");
        }
        // Somebody else's change of the same thing is not this one.
        let theirs = apply(&[owner("them")]);
        assert_eq!(made(&[owner("me")], &theirs), Some(false));
        let gone = TableUpdate::RemoveProperties {
            removals: vec!["owner".to_string()],
        };
        assert_eq!(made(&[gone], &theirs), Some(false));
        // One update that cannot be judged leaves the whole in doubt, unless another
        // is known not to be there.
        let unclear = TableUpdate::RemoveSchemas {
            schema_ids: vec![9],
        };
        assert_eq!(made(&[owner("them"), unclear.clone()], &theirs), None);
        assert_eq!(made(&[unclear, owner("me")], &theirs), Some(false));
    }

    #[test]
    fn only_a_clear_answer_counts_as_a_refusal() {
        let error = |kind| iceberg::Error::new(kind, "x");
        let status = |status: &str| error(ErrorKind::Unexpected).with_context("status", status);
        let commit = ErrorKind::Commit;
        assert_eq!(
            Fate::of(&error(commit(CommitErrorKind::Conflict))),
            Fate::Refused
        );
        assert_eq!(
            Fate::of(&error(commit(CommitErrorKind::StateUnknown))),
            Fate::Unknown
        );
        assert_eq!(Fate::of(&status("400 Bad Request")), Fate::Refused);
        assert_eq!(Fate::of(&status("403 Forbidden")), Fate::Refused);
        assert_eq!(Fate::of(&status("408 Request Timeout")), Fate::Unknown);
        assert_eq!(
            Fate::of(&status("500 Internal Server Error")),
            Fate::Unknown
        );
        assert_eq!(Fate::of(&error(ErrorKind::Unexpected)), Fate::Unknown);
    }
}
