// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! Transaction action for removing data files together with their rows.

use std::sync::Arc;

use async_trait::async_trait;

use crate::error::Result;
use crate::spec::{DataFile, ManifestFile, Operation};
use crate::table::Table;
use crate::transaction::merging::{MergingSnapshotProducer, load_current_manifests};
use crate::transaction::written_files::WrittenFiles;
use crate::transaction::{ActionCommit, TransactionAction};
use crate::{Error, ErrorKind};

/// A transaction action that removes data files, and with them every row
/// they hold, and adds none.
///
/// It names files, as Java's `StreamingDelete` does given paths, and commits
/// a snapshot with [`Operation::Delete`]. Every file named must be live in
/// the snapshot committed on, else the commit fails with
/// [`ErrorKind::DataInvalid`](crate::ErrorKind::DataInvalid).
///
/// Delete files are carried as they are, those that apply to a removed file
/// included: a caller whose table has any decides what becomes of them.
///
/// # Example
///
/// ```ignore
/// let tx = Transaction::new(&table);
/// let action = tx.delete_files().delete_file(old_file_1).delete_file(old_file_2);
/// let tx = action.apply(tx)?;
/// let table = tx.commit(&catalog).await?;
/// ```
pub struct DeleteFilesAction {
    producer: MergingSnapshotProducer,
    /// The table's current snapshot when the action was created, if it had
    /// one.
    starting_snapshot_id: Option<i64>,
    /// The manifests the starting snapshot lists, when the caller handed
    /// them over.
    starting_manifests: Option<Arc<[ManifestFile]>>,
}

impl DeleteFilesAction {
    pub(crate) fn new(starting_snapshot_id: Option<i64>) -> Self {
        let mut producer = MergingSnapshotProducer::new(Operation::Delete);
        // No file is added, so there is none to look for in the table.
        producer.set_check_duplicate(false);
        Self {
            producer,
            starting_snapshot_id,
            starting_manifests: None,
        }
    }

    /// Register a data file to be removed from the table.
    pub fn delete_file(mut self, file: DataFile) -> Self {
        self.producer.delete_data_file(file, None);
        self
    }

    /// Register a data file to be removed from the table, naming the
    /// manifest that lists it, as
    /// [`RewriteFilesAction::delete_file_listed_in`](crate::transaction::RewriteFilesAction::delete_file_listed_in)
    /// does.
    pub fn delete_file_listed_in(
        mut self,
        file: DataFile,
        manifest_path: impl Into<String>,
    ) -> Self {
        self.producer
            .delete_data_file(file, Some(manifest_path.into()));
        self
    }

    /// Set whether to merge small data manifests while committing, by the
    /// rules of
    /// [`RewriteFilesAction::with_manifest_merge`](crate::transaction::RewriteFilesAction::with_manifest_merge).
    /// Off by default.
    pub fn with_manifest_merge(mut self, v: bool) -> Self {
        self.producer.set_manifest_merge(v);
        self
    }

    /// Hand over the manifest list of the table's current snapshot when this
    /// action was created, as
    /// [`RewriteFilesAction::with_starting_manifest_list`](crate::transaction::RewriteFilesAction::with_starting_manifest_list)
    /// takes it: a commit on top of that snapshot then reads no manifest
    /// list.
    pub fn with_starting_manifest_list(
        mut self,
        manifests: impl IntoIterator<Item = ManifestFile>,
    ) -> Self {
        self.starting_manifests = Some(manifests.into_iter().collect());
        self
    }
}

#[async_trait]
impl TransactionAction for DeleteFilesAction {
    async fn commit(self: Arc<Self>, table: &Table) -> Result<ActionCommit> {
        self.commit_recording_files(table, &WrittenFiles::default())
            .await
    }

    async fn commit_recording_files(
        self: Arc<Self>,
        table: &Table,
        written_files: &WrittenFiles,
    ) -> Result<ActionCommit> {
        if !self.producer.has_deleted_data_files() {
            return Err(Error::new(
                ErrorKind::DataInvalid,
                "Delete files requires at least one file to delete",
            ));
        }
        let current_manifests = load_current_manifests(
            table,
            self.starting_snapshot_id,
            self.starting_manifests.as_ref(),
        )
        .await?;
        self.producer
            .commit_snapshot(table, &current_manifests, written_files)
            .await
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use crate::memory::tests::new_memory_catalog;
    use crate::spec::{
        DataContentType, DataFile, DataFileBuilder, DataFileFormat, Datum, Literal, ManifestStatus,
        NestedField, Operation, PrimitiveType, Schema, Struct, Transform, Type,
        UnboundPartitionSpec,
    };
    use crate::table::Table;
    use crate::transaction::tests::{
        append_files, append_files_merging_manifests, collect_live_paths, find_entry_by_path,
        load_current_entries, load_current_manifests, make_data_file,
        make_v2_minimal_table_in_catalog, make_v3_minimal_table_in_catalog, set_table_properties,
    };
    use crate::transaction::{ApplyTransactionAction, DeleteFilesAction, Transaction};
    use crate::{Catalog, ErrorKind, TableCommit, TableCreation, TableIdent, TableUpdate};

    /// The field id of the partition source column of [`create_table_by_source`].
    const SOURCE_ID: i32 = 2;

    fn build_schema(source_type: Option<PrimitiveType>) -> Schema {
        let id = NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long));
        let source = source_type
            .map(|source| NestedField::optional(SOURCE_ID, "source", Type::Primitive(source)));
        Schema::builder()
            .with_fields([Some(id), source].into_iter().flatten().map(Into::into))
            .build()
            .unwrap()
    }

    /// A table partitioned by its `int` column `source`, whose commits say
    /// what changed in each partition and merge manifests from two on.
    async fn create_table_by_source(catalog: &impl Catalog) -> Table {
        let ident = TableIdent::from_strs(["ns", "by_source"]).unwrap();
        catalog
            .create_namespace(ident.namespace(), HashMap::new())
            .await
            .unwrap();
        let spec = UnboundPartitionSpec::builder()
            .add_partition_field(SOURCE_ID, "source", Transform::Identity)
            .unwrap()
            .build();
        let creation = TableCreation::builder()
            .name(ident.name().to_string())
            .schema(build_schema(Some(PrimitiveType::Int)))
            .partition_spec(spec)
            .properties(
                [
                    ("write.summary.partition-limit", "10"),
                    ("commit.manifest.min-count-to-merge", "2"),
                ]
                .map(|(key, value)| (key.to_string(), value.to_string())),
            )
            .build();
        catalog
            .create_table(ident.namespace(), creation)
            .await
            .unwrap()
    }

    async fn update_table(
        catalog: &impl Catalog,
        table: &Table,
        updates: Vec<TableUpdate>,
    ) -> Table {
        let commit = TableCommit::builder()
            .ident(table.identifier().clone())
            .requirements(vec![])
            .updates(updates)
            .build();
        catalog.update_table(commit).await.unwrap()
    }

    /// Stop partitioning by the source column, and drop it.
    async fn drop_source(catalog: &impl Catalog, table: &Table) -> Table {
        update_table(catalog, table, vec![
            TableUpdate::AddSpec {
                spec: UnboundPartitionSpec::builder().build(),
            },
            TableUpdate::SetDefaultSpec { spec_id: -1 },
            TableUpdate::AddSchema {
                schema: build_schema(None),
            },
            TableUpdate::SetCurrentSchema { schema_id: -1 },
        ])
        .await
    }

    /// Make the source column, which the table is partitioned by, a `long`.
    async fn widen_source(catalog: &impl Catalog, table: &Table) -> Table {
        update_table(catalog, table, vec![
            TableUpdate::AddSchema {
                schema: build_schema(Some(PrimitiveType::Long)),
            },
            TableUpdate::SetCurrentSchema { schema_id: -1 },
        ])
        .await
    }

    fn make_file_by_source(table: &Table, path: &str, source: Option<Datum>) -> DataFile {
        let bounds: HashMap<i32, Datum> = source
            .iter()
            .map(|source| (SOURCE_ID, source.clone()))
            .collect();
        DataFileBuilder::default()
            .content(DataContentType::Data)
            .file_path(path.to_string())
            .file_format(DataFileFormat::Parquet)
            .file_size_in_bytes(100)
            .record_count(1)
            .lower_bounds(bounds.clone())
            .upper_bounds(bounds)
            .partition(
                source
                    .into_iter()
                    .map(|source| Some(source.into()))
                    .collect(),
            )
            .partition_spec_id(table.metadata().default_partition_spec_id())
            .build()
            .unwrap()
    }

    async fn commit_delete(
        catalog: &impl Catalog,
        table: &Table,
        configure: impl FnOnce(DeleteFilesAction) -> DeleteFilesAction,
    ) -> crate::Result<Table> {
        let transaction = Transaction::new(table);
        let action = configure(transaction.delete_files());
        action.apply(transaction)?.commit(catalog).await
    }

    fn summary_value<'t>(table: &'t Table, property: &str) -> &'t str {
        let snapshot = table.metadata().current_snapshot().unwrap();
        &snapshot.summary().additional_properties[property]
    }

    async fn delete_one_of_two_files(catalog: &impl Catalog, table: Table) {
        let removed = make_data_file(&table, "test/1.parquet", 10, 100);
        let kept = make_data_file(&table, "test/2.parquet", 20, 200);
        let table = append_files(catalog, &table, vec![removed.clone(), kept]).await;

        let table = commit_delete(catalog, &table, |action| action.delete_file(removed))
            .await
            .unwrap();

        let snapshot = table.metadata().current_snapshot().unwrap();
        let entries = load_current_entries(&table).await;
        assert_eq!(snapshot.summary().operation, Operation::Delete);
        assert_eq!(collect_live_paths(&entries), ["test/2.parquet"]);
        assert_eq!(summary_value(&table, "deleted-records"), "10");
        assert_eq!(summary_value(&table, "total-records"), "20");
        assert_eq!(summary_value(&table, "total-data-files"), "1");
        let removal = find_entry_by_path(&entries, "test/1.parquet");
        assert_eq!(removal.status(), ManifestStatus::Deleted);
        assert_eq!(removal.snapshot_id(), Some(snapshot.snapshot_id()));
    }

    #[tokio::test]
    async fn test_delete_files_removes_the_named_file_on_v2_table() {
        let catalog = new_memory_catalog().await;
        let table = make_v2_minimal_table_in_catalog(&catalog).await;
        delete_one_of_two_files(&catalog, table).await;
    }

    #[tokio::test]
    async fn test_delete_files_removes_the_named_file_on_v3_table() {
        let catalog = new_memory_catalog().await;
        let table = make_v3_minimal_table_in_catalog(&catalog).await;
        delete_one_of_two_files(&catalog, table).await;
    }

    #[tokio::test]
    async fn test_delete_files_can_empty_a_table_that_is_then_appended_to() {
        let catalog = new_memory_catalog().await;
        let table = make_v3_minimal_table_in_catalog(&catalog).await;
        let removed = make_data_file(&table, "test/1.parquet", 10, 100);
        let table = append_files(&catalog, &table, vec![removed.clone()]).await;

        let emptied = commit_delete(&catalog, &table, |action| action.delete_file(removed))
            .await
            .unwrap();
        let added = make_data_file(&emptied, "test/2.parquet", 5, 50);
        let appended = append_files(&catalog, &emptied, vec![added]).await;

        assert_eq!(summary_value(&emptied, "total-records"), "0");
        assert_eq!(summary_value(&emptied, "total-data-files"), "0");
        assert!(collect_live_paths(&load_current_entries(&emptied).await).is_empty());
        assert_eq!(summary_value(&appended, "total-records"), "5");
        assert_eq!(
            collect_live_paths(&load_current_entries(&appended).await),
            ["test/2.parquet"]
        );
    }

    #[tokio::test]
    async fn test_delete_files_refuses_to_name_no_file_or_one_that_is_not_live() {
        let catalog = new_memory_catalog().await;
        let table = make_v3_minimal_table_in_catalog(&catalog).await;
        let live = make_data_file(&table, "test/1.parquet", 10, 100);
        let table = append_files(&catalog, &table, vec![live]).await;
        let missing: DataFile = make_data_file(&table, "test/missing.parquet", 10, 100);

        let of_none = commit_delete(&catalog, &table, |action| action)
            .await
            .unwrap_err();
        let of_missing = commit_delete(&catalog, &table, |action| action.delete_file(missing))
            .await
            .unwrap_err();

        assert_eq!(of_none.kind(), ErrorKind::DataInvalid);
        assert!(of_none.message().contains("at least one file to delete"));
        assert_eq!(of_missing.kind(), ErrorKind::DataInvalid);
        assert!(of_missing.message().contains("test/missing.parquet"));
    }

    #[tokio::test]
    async fn test_delete_files_given_its_manifest_list_and_manifests_merges_what_stays() {
        let catalog = new_memory_catalog().await;
        let table = make_v3_minimal_table_in_catalog(&catalog).await;
        let table = set_table_properties(&catalog, &table, &[(
            "commit.manifest.min-count-to-merge",
            "2",
        )])
        .await;
        let removed = make_data_file(&table, "test/1.parquet", 10, 100);
        let table = append_files(&catalog, &table, vec![removed.clone()]).await;
        let listing_manifest = load_current_manifests(&table).await.remove(0);
        let kept = make_data_file(&table, "test/2.parquet", 20, 200);
        let table = append_files(&catalog, &table, vec![kept]).await;
        let starting_manifests = load_current_manifests(&table).await;

        let table = commit_delete(&catalog, &table, |action| {
            action
                .with_starting_manifest_list(starting_manifests)
                .with_manifest_merge(true)
                .delete_file_listed_in(removed, listing_manifest.manifest_path)
        })
        .await
        .unwrap();

        let entries = load_current_entries(&table).await;
        assert_eq!(load_current_manifests(&table).await.len(), 1);
        assert_eq!(collect_live_paths(&entries), ["test/2.parquet"]);
        assert_eq!(
            find_entry_by_path(&entries, "test/1.parquet").status(),
            ManifestStatus::Deleted
        );
    }

    #[tokio::test]
    async fn test_delete_files_keeps_the_rest_of_a_manifest_whose_partition_column_changed() {
        for is_dropped in [true, false] {
            let catalog = new_memory_catalog().await;
            let table = create_table_by_source(&catalog).await;
            let removed = make_file_by_source(&table, "test/7.parquet", Some(Datum::int(7)));
            let kept = make_file_by_source(&table, "test/8.parquet", Some(Datum::int(8)));
            let table = append_files(&catalog, &table, vec![removed.clone(), kept.clone()]).await;
            let table = if is_dropped {
                drop_source(&catalog, &table).await
            } else {
                widen_source(&catalog, &table).await
            };

            let table = commit_delete(&catalog, &table, |action| action.delete_file(removed))
                .await
                .unwrap();

            let manifests = load_current_manifests(&table).await;
            let manifest = table.manifest_reader().read(&manifests[0]).await.unwrap();
            let survivor = find_entry_by_path(manifest.entries(), "test/8.parquet");
            assert_eq!(collect_live_paths(manifest.entries()), ["test/8.parquet"]);
            assert_eq!(survivor.data_file(), &kept);
            assert_eq!(survivor.sequence_number(), Some(1));
            assert_eq!(survivor.file_sequence_number, Some(1));
            assert_eq!(manifest.metadata().schema().schema_id(), 0);
            assert!(summary_value(&table, "partitions.source=7").contains("deleted-records=1"));
        }
    }

    #[tokio::test]
    async fn test_delete_files_merges_manifests_written_before_and_after_a_widening() {
        let catalog = new_memory_catalog().await;
        let table = create_table_by_source(&catalog).await;
        let removed = make_file_by_source(&table, "test/7.parquet", Some(Datum::int(7)));
        let before = make_file_by_source(&table, "test/8.parquet", Some(Datum::int(8)));
        let table = append_files(&catalog, &table, vec![removed.clone(), before]).await;
        let table = widen_source(&catalog, &table).await;
        let after = make_file_by_source(&table, "test/9.parquet", Some(Datum::long(9)));
        let table = append_files(&catalog, &table, vec![after]).await;

        let table = commit_delete(&catalog, &table, |action| {
            action.with_manifest_merge(true).delete_file(removed)
        })
        .await
        .unwrap();

        let entries = load_current_entries(&table).await;
        let describe = |path| {
            let entry = find_entry_by_path(&entries, path);
            let file = entry.data_file();
            (
                file.partition().clone(),
                file.lower_bounds()[&SOURCE_ID].clone(),
                entry.sequence_number(),
            )
        };
        let source = |value| Struct::from_iter([Some(Literal::long(value))]);
        assert_eq!(load_current_manifests(&table).await.len(), 1);
        assert_eq!(collect_live_paths(&entries), [
            "test/8.parquet",
            "test/9.parquet"
        ]);
        assert_eq!(
            describe("test/8.parquet"),
            (source(8), Datum::long(8), Some(1))
        );
        assert_eq!(
            describe("test/9.parquet"),
            (source(9), Datum::long(9), Some(2))
        );
    }

    #[tokio::test]
    async fn test_delete_files_leaves_manifests_of_a_dropped_partition_column_unmerged() {
        let catalog = new_memory_catalog().await;
        let table = create_table_by_source(&catalog).await;
        let removed = make_file_by_source(&table, "test/7.parquet", Some(Datum::int(7)));
        let table = append_files(&catalog, &table, vec![removed.clone()]).await;
        let before = make_file_by_source(&table, "test/8.parquet", Some(Datum::int(8)));
        let table = append_files(&catalog, &table, vec![before]).await;
        let table = drop_source(&catalog, &table).await;
        let after = make_file_by_source(&table, "test/9.parquet", None);
        let table = append_files(&catalog, &table, vec![after]).await;

        let table = commit_delete(&catalog, &table, |action| {
            action.with_manifest_merge(true).delete_file(removed)
        })
        .await
        .unwrap();

        assert_eq!(load_current_manifests(&table).await.len(), 3);
        assert_eq!(collect_live_paths(&load_current_entries(&table).await), [
            "test/8.parquet",
            "test/9.parquet"
        ]);
    }

    #[tokio::test]
    async fn test_delete_files_built_on_an_earlier_snapshot_keeps_a_later_append() {
        let catalog = new_memory_catalog().await;
        let table = make_v3_minimal_table_in_catalog(&catalog).await;
        let removed = make_data_file(&table, "test/1.parquet", 10, 100);
        let table = append_files(&catalog, &table, vec![removed.clone()]).await;
        let starting_manifests = load_current_manifests(&table).await;
        let added = make_data_file(&table, "test/2.parquet", 20, 200);
        append_files_merging_manifests(&catalog, &table, vec![added]).await;

        let table = commit_delete(&catalog, &table, |action| {
            action
                .with_starting_manifest_list(starting_manifests)
                .delete_file(removed)
        })
        .await
        .unwrap();

        assert_eq!(collect_live_paths(&load_current_entries(&table).await), [
            "test/2.parquet"
        ]);
    }
}
