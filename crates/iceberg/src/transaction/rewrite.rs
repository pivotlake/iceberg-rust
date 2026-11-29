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

//! Transaction action for rewriting data files (compaction).
//!
//! [`RewriteFilesAction`] replaces a set of data files with a new set while
//! keeping the logical table contents unchanged. This is used for compaction —
//! merging many small files into fewer large ones.
//!
//! The resulting snapshot uses [`Operation::Replace`] to indicate that files
//! were reorganised without changing the data.

use std::sync::Arc;

use async_trait::async_trait;

use crate::error::Result;
use crate::spec::{DataFile, ManifestContentType, ManifestFile, Operation};
use crate::table::Table;
use crate::transaction::merging::MergingSnapshotProducer;
use crate::transaction::written_files::WrittenFiles;
use crate::transaction::{ActionCommit, TransactionAction};
use crate::{Error, ErrorKind};

/// A transaction action that rewrites (replaces) data files.
///
/// This is the Rust equivalent of Java's `BaseRewriteFiles`. It uses
/// `MergingSnapshotProducer` to handle manifest filtering and creation,
/// and commits a snapshot with [`Operation::Replace`].
///
/// # Example
///
/// ```ignore
/// let tx = Transaction::new(&table);
/// let action = tx.rewrite_files()
///     .delete_file(old_file_1)
///     .delete_file(old_file_2)
///     .add_file(merged_file);
/// let tx = action.apply(tx)?;
/// let table = tx.commit(&catalog).await?;
/// ```
///
/// # Concurrent deletes
///
/// The action records the table's current snapshot when it is created, and
/// refuses to commit if the table gained a delete manifest after it. Java
/// narrows that to the files being replaced in
/// `validateNoNewDeletesForDataFiles`; until that exists here the check is
/// table-wide, so a delete committed to an unrelated partition while the
/// rewrite ran also fails the commit with
/// [`ErrorKind::DataInvalid`](crate::ErrorKind::DataInvalid). So do a
/// rewrite planned against a table that had no snapshot yet, and one whose
/// starting snapshot has since been expired: neither can rule out a delete.
/// Replan the rewrite against the current table and run it again.
///
/// Deletes that were already committed when the rewrite was planned are not
/// covered by this check. Either apply them while rewriting, or keep them
/// applicable to the new file with
/// [`data_sequence_number`](RewriteFilesAction::data_sequence_number).
pub struct RewriteFilesAction {
    producer: MergingSnapshotProducer,
    /// The snapshot the rewrite was planned against, if the table had one.
    /// Deletes newer than it fail the commit.
    starting_snapshot_id: Option<i64>,
    /// The manifests the starting snapshot lists, when the caller handed
    /// them over.
    starting_manifests: Option<Arc<[ManifestFile]>>,
}

impl RewriteFilesAction {
    pub(crate) fn new(starting_snapshot_id: Option<i64>) -> Self {
        Self {
            producer: MergingSnapshotProducer::new(Operation::Replace),
            starting_snapshot_id,
            starting_manifests: None,
        }
    }

    /// Register a data file to be removed from the table.
    ///
    /// The file must exist in the current snapshot; otherwise the commit
    /// will fail with a validation error.
    pub fn delete_file(mut self, file: DataFile) -> Self {
        self.producer.delete_data_file(file, None);
        self
    }

    /// Register a data file to be removed from the table, naming the
    /// manifest that lists it: `manifest_path` is the path of that manifest
    /// as the manifest list of the snapshot the rewrite was planned against
    /// records it.
    ///
    /// The commit then reads that manifest for the file's entry before any
    /// other, and no other when every file to remove was found where it was
    /// said to be. A file the named manifest does not list, or whose named
    /// manifest the snapshot committed on no longer lists, is looked for as
    /// [`delete_file`](Self::delete_file) looks for it.
    pub fn delete_file_listed_in(
        mut self,
        file: DataFile,
        manifest_path: impl Into<String>,
    ) -> Self {
        self.producer
            .delete_data_file(file, Some(manifest_path.into()));
        self
    }

    /// Register a data file to be added to the table.
    ///
    /// Typically this is the merged output of the files being deleted.
    pub fn add_file(mut self, file: DataFile) -> Self {
        self.producer.add_data_file(file);
        self
    }

    /// Set the data sequence number recorded for every added file.
    ///
    /// Without this the added files inherit the sequence number of the new
    /// snapshot. A compaction that must not shadow concurrently written
    /// deletes sets the sequence number of the files it replaces instead.
    /// V1 manifest entries carry no sequence number, so this has no effect on
    /// a V1 table.
    pub fn data_sequence_number(mut self, sequence_number: i64) -> Self {
        self.producer.set_data_sequence_number(sequence_number);
        self
    }

    /// Set whether to check that no added file is already referenced by the
    /// table, which reads every data manifest. On by default.
    pub fn with_check_duplicate(mut self, v: bool) -> Self {
        self.producer.set_check_duplicate(v);
        self
    }

    /// Set whether to merge small data manifests while committing. Off by
    /// default: the rewrite then lists the manifests it did not touch as they
    /// are.
    ///
    /// When on, and unless the table property `commit.manifest-merge.enabled`
    /// is `false`, the snapshot lists the manifest of the added files first,
    /// then the data manifests it keeps, then the delete manifests. The data
    /// manifests of each partition spec are bin-packed by length, starting
    /// from the last one, up to `commit.manifest.target-size-bytes` (8 MB by
    /// default), and every bin of several manifests is rewritten as one; the
    /// bin holding the first manifest is only rewritten once it has
    /// `commit.manifest.min-count-to-merge` manifests (100 by default). A
    /// rewritten manifest carries its files as existing entries with the
    /// snapshot id, sequence numbers and `first_row_id` they had.
    pub fn with_manifest_merge(mut self, v: bool) -> Self {
        self.producer.set_manifest_merge(v);
        self
    }

    /// Hand over the manifest list of the snapshot the rewrite was planned
    /// against, the table's current one when this action was created:
    /// `manifests` are its entries, in the order the new snapshot is to
    /// carry the ones the rewrite leaves as they are. An entry that counts
    /// no added and no existing file may be left out: no commit carries it.
    ///
    /// A commit on top of that snapshot then reads no manifest list. Without
    /// this, and when the table has moved on to another snapshot by the time
    /// of the commit, the commit reads the manifest list of the snapshot it
    /// is made on, once.
    pub fn with_starting_manifest_list(
        mut self,
        manifests: impl IntoIterator<Item = ManifestFile>,
    ) -> Self {
        self.starting_manifests = Some(manifests.into_iter().collect());
        self
    }

    /// The manifests the current snapshot of `table` lists: the ones handed
    /// over when that is the snapshot the rewrite was planned against, else
    /// read from the table's manifest list. None for a table without a
    /// snapshot.
    async fn load_current_manifests(&self, table: &Table) -> Result<Arc<[ManifestFile]>> {
        let Some(current_snapshot) = table.metadata().current_snapshot() else {
            return Ok(Arc::default());
        };
        if let Some(starting_manifests) = &self.starting_manifests
            && self.starting_snapshot_id == Some(current_snapshot.snapshot_id())
        {
            return Ok(Arc::clone(starting_manifests));
        }
        let manifest_list = table.manifest_list_reader(current_snapshot).load().await?;
        Ok(manifest_list.entries().into())
    }

    fn validate(&self) -> Result<()> {
        if !self.producer.has_deleted_data_files() {
            return Err(Error::new(
                ErrorKind::DataInvalid,
                "Rewrite files requires at least one file to delete",
            ));
        }
        if !self.producer.has_added_data_files() {
            return Err(Error::new(
                ErrorKind::DataInvalid,
                "Rewrite files requires at least one file to add",
            ));
        }
        Ok(())
    }

    /// Reject the rewrite when a delete manifest was added after the snapshot
    /// it was planned against.
    ///
    /// Java re-checks those deletes file by file in
    /// `validateNoNewDeletesForDataFiles`. Until that exists here the commit
    /// fails closed, because a rewritten file carries the deletes of the files
    /// it replaces only if nothing was deleted from them in the meantime.
    ///
    /// `current_manifests` are the manifests the table's current snapshot
    /// lists.
    fn validate_no_new_deletes(
        &self,
        table: &Table,
        current_manifests: &[ManifestFile],
    ) -> Result<()> {
        // Nothing has been committed, so there is nothing to conflict with.
        // The filter rejects the rewrite for its missing sources instead.
        if table.metadata().current_snapshot().is_none() {
            return Ok(());
        }
        // The rewrite was planned against a table without a snapshot, so every
        // snapshot it has now, deletes included, landed after that.
        let Some(starting_snapshot_id) = self.starting_snapshot_id else {
            return Err(Error::new(
                ErrorKind::DataInvalid,
                "Cannot rewrite files: the rewrite was planned against a table with no snapshot, and the table has been committed to since.",
            ));
        };
        let Some(starting_snapshot) = table.metadata().snapshot_by_id(starting_snapshot_id) else {
            // Without the starting snapshot there is no sequence number to
            // compare against, so no delete can be ruled out.
            return Err(Error::new(
                ErrorKind::DataInvalid,
                format!(
                    "Cannot rewrite files: the starting snapshot {starting_snapshot_id} is no longer in the table, so deletes added since it cannot be ruled out."
                ),
            ));
        };
        let starting_sequence_number = starting_snapshot.sequence_number();

        let conflict = current_manifests.iter().find(|entry| {
            entry.content == ManifestContentType::Deletes
                && entry.sequence_number > starting_sequence_number
        });

        match conflict {
            Some(entry) => Err(Error::new(
                ErrorKind::DataInvalid,
                format!(
                    "Cannot rewrite files: delete manifest {} was added after the starting snapshot {starting_snapshot_id}.",
                    entry.manifest_path
                ),
            )),
            None => Ok(()),
        }
    }
}

#[async_trait]
impl TransactionAction for RewriteFilesAction {
    async fn commit(self: Arc<Self>, table: &Table) -> Result<ActionCommit> {
        self.commit_recording_files(table, &WrittenFiles::default())
            .await
    }

    async fn commit_recording_files(
        self: Arc<Self>,
        table: &Table,
        written_files: &WrittenFiles,
    ) -> Result<ActionCommit> {
        self.validate()?;
        let current_manifests = self.load_current_manifests(table).await?;
        self.validate_no_new_deletes(table, &current_manifests)?;
        self.producer
            .commit_snapshot(table, &current_manifests, written_files)
            .await
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::{Arc, Mutex};

    use bytes::Bytes;
    use futures::stream::BoxStream;
    use uuid::Uuid;

    use super::*;
    use crate::io::{
        FileIO, FileIOBuilder, FileMetadata, FileRead, FileWrite, InputFile, OutputFile, Storage,
        StorageConfig, StorageFactory,
    };
    use crate::memory::tests::new_memory_catalog;
    use crate::spec::{
        DataContentType, DataFileBuilder, DataFileFormat, Datum, EncodedManifest, FormatVersion,
        Literal, MAIN_BRANCH, ManifestEntryRef, ManifestFile, ManifestListWriter, ManifestStatus,
        ManifestWriterBuilder, NestedField, Operation, PrimitiveType, Schema, Snapshot,
        SnapshotRef, SnapshotReference, SnapshotRetention, Struct, TableProperties, Transform,
        Type, UnboundPartitionSpec,
    };
    use crate::table::Table;
    use crate::transaction::tests::{
        append_files, append_files_merging_manifests, collect_live_paths, find_entry_by_path,
        load_current_entries, load_current_manifests, make_data_file,
        make_v1_minimal_table_in_catalog, make_v2_minimal_table_in_catalog,
        make_v3_minimal_table_in_catalog, set_table_properties,
    };
    use crate::transaction::{ApplyTransactionAction, Transaction};
    use crate::{Catalog, ErrorKind, NamespaceIdent, TableCommit, TableCreation, TableUpdate};

    /// Read back the manifest entry for `path` from the manifests of `snapshot`.
    async fn find_entry(
        table: &Table,
        snapshot: &SnapshotRef,
        path: &str,
    ) -> Option<ManifestEntryRef> {
        let manifest_list = table.manifest_list_reader(snapshot).load().await.unwrap();
        for manifest_file in manifest_list.entries() {
            let manifest = table.manifest_reader().read(manifest_file).await.unwrap();
            if let Some(entry) = manifest.entries().iter().find(|e| e.file_path() == path) {
                return Some(entry.clone());
            }
        }
        None
    }

    /// E2E: Compact 3 small files into 1 merged file.
    /// Verify: operation=Replace, file counts, record counts.
    #[tokio::test]
    async fn test_rewrite_files_compaction() {
        let catalog = new_memory_catalog().await;
        let table = make_v3_minimal_table_in_catalog(&catalog).await;
        rewrite_files_compaction(&catalog, table).await;
    }

    #[tokio::test]
    async fn test_rewrite_files_compaction_on_v1_table() {
        let catalog = new_memory_catalog().await;
        let table = make_v1_minimal_table_in_catalog(&catalog).await;
        rewrite_files_compaction(&catalog, table).await;
    }

    #[tokio::test]
    async fn test_rewrite_files_compaction_on_v2_table() {
        let catalog = new_memory_catalog().await;
        let table = make_v2_minimal_table_in_catalog(&catalog).await;
        rewrite_files_compaction(&catalog, table).await;
    }

    async fn rewrite_files_compaction(catalog: &impl Catalog, table: Table) {
        // Append 3 small files (10 records each).
        let f1 = make_data_file(&table, "test/1.parquet", 10, 100);
        let f2 = make_data_file(&table, "test/2.parquet", 10, 100);
        let f3 = make_data_file(&table, "test/3.parquet", 10, 100);
        let table = append_files(catalog, &table, vec![f1.clone(), f2.clone(), f3.clone()]).await;

        // Verify pre-compaction state.
        let summary = &table
            .metadata()
            .current_snapshot()
            .unwrap()
            .summary()
            .additional_properties;
        assert_eq!(summary.get("total-data-files").unwrap(), "3");
        assert_eq!(summary.get("total-records").unwrap(), "30");

        // Rewrite: delete 3 files, add 1 merged file (30 records).
        let merged = make_data_file(&table, "test/merged.parquet", 30, 300);
        let tx = Transaction::new(&table);
        let action = tx
            .rewrite_files()
            .delete_file(f1)
            .delete_file(f2)
            .delete_file(f3)
            .add_file(merged);
        let tx = action.apply(tx).unwrap();
        let table = tx.commit(catalog).await.unwrap();

        // Verify post-compaction snapshot.
        let snapshot = table.metadata().current_snapshot().unwrap();
        assert_eq!(snapshot.summary().operation, Operation::Replace);

        let summary = &snapshot.summary().additional_properties;
        assert_eq!(summary.get("total-data-files").unwrap(), "1");
        assert_eq!(summary.get("total-records").unwrap(), "30");
        assert_eq!(summary.get("added-data-files").unwrap(), "1");
        assert_eq!(summary.get("deleted-data-files").unwrap(), "3");

        // Verify manifest list: merged file is the only live file.
        let manifest_list = table.manifest_list_reader(snapshot).load().await.unwrap();
        let mut live_files: Vec<String> = Vec::new();
        for manifest_entry in manifest_list.entries() {
            let manifest = table.manifest_reader().read(manifest_entry).await.unwrap();
            for entry in manifest.entries() {
                if entry.is_alive() {
                    live_files.push(entry.file_path().to_string());
                }
            }
        }
        assert_eq!(live_files, vec!["test/merged.parquet"]);
    }

    /// Rewrite with a non-existent delete target should fail.
    #[tokio::test]
    async fn test_rewrite_files_missing_delete_target() {
        let catalog = new_memory_catalog().await;
        let table = make_v3_minimal_table_in_catalog(&catalog).await;

        // Append 1 file.
        let f1 = make_data_file(&table, "test/1.parquet", 10, 100);
        let table = append_files(&catalog, &table, vec![f1]).await;

        // Try to delete a file that doesn't exist.
        let ghost = make_data_file(&table, "test/ghost.parquet", 10, 100);
        let merged = make_data_file(&table, "test/merged.parquet", 10, 100);
        let tx = Transaction::new(&table);
        let action = tx.rewrite_files().delete_file(ghost).add_file(merged);
        let tx = action.apply(tx).unwrap();
        let result = tx.commit(&catalog).await;

        assert!(result.is_err());
        let err = result.unwrap_err();
        assert!(
            err.message()
                .contains("Failed to find the following files to delete"),
            "unexpected error: {}",
            err.message()
        );
    }

    /// Rewrite with no deletes should fail validation.
    #[tokio::test]
    async fn test_rewrite_files_no_deletes() {
        let catalog = new_memory_catalog().await;
        let table = make_v3_minimal_table_in_catalog(&catalog).await;

        let merged = make_data_file(&table, "test/merged.parquet", 10, 100);
        let tx = Transaction::new(&table);
        let action = tx.rewrite_files().add_file(merged);
        let tx = action.apply(tx).unwrap();
        let result = tx.commit(&catalog).await;

        assert!(result.is_err());
        assert!(
            result
                .unwrap_err()
                .message()
                .contains("at least one file to delete")
        );
    }

    /// Partial rewrite: delete 2 of 3 files, keeping one.
    /// Verifies that the rewritten manifest for the surviving file
    /// has the correct snapshot_id for sequence number assignment.
    #[tokio::test]
    async fn test_rewrite_files_partial() {
        let catalog = new_memory_catalog().await;
        let table = make_v3_minimal_table_in_catalog(&catalog).await;
        rewrite_files_partial(&catalog, table).await;
    }

    #[tokio::test]
    async fn test_rewrite_files_partial_on_v1_table() {
        let catalog = new_memory_catalog().await;
        let table = make_v1_minimal_table_in_catalog(&catalog).await;
        rewrite_files_partial(&catalog, table).await;
    }

    #[tokio::test]
    async fn test_rewrite_files_partial_on_v2_table() {
        let catalog = new_memory_catalog().await;
        let table = make_v2_minimal_table_in_catalog(&catalog).await;
        rewrite_files_partial(&catalog, table).await;
    }

    async fn rewrite_files_partial(catalog: &impl Catalog, table: Table) {
        let f1 = make_data_file(&table, "test/1.parquet", 10, 100);
        let f2 = make_data_file(&table, "test/2.parquet", 10, 100);
        let f3 = make_data_file(&table, "test/3.parquet", 10, 100);
        let table = append_files(catalog, &table, vec![f1.clone(), f2.clone(), f3.clone()]).await;
        let append_snapshot = table.metadata().current_snapshot().unwrap().clone();

        // Rewrite only f1 and f2, keep f3.
        let merged = make_data_file(&table, "test/merged.parquet", 20, 200);
        let tx = Transaction::new(&table);
        let action = tx
            .rewrite_files()
            .delete_file(f1)
            .delete_file(f2)
            .add_file(merged);
        let tx = action.apply(tx).unwrap();
        let table = tx.commit(catalog).await.unwrap();

        let snapshot = table.metadata().current_snapshot().unwrap();
        assert_eq!(snapshot.summary().operation, Operation::Replace);

        let summary = &snapshot.summary().additional_properties;
        assert_eq!(summary.get("total-data-files").unwrap(), "2");
        assert_eq!(summary.get("total-records").unwrap(), "30");
        assert_eq!(summary.get("deleted-data-files").unwrap(), "2");
        assert_eq!(summary.get("added-data-files").unwrap(), "1");

        // Verify live files: f3 (surviving) + merged (new).
        let manifest_list = table.manifest_list_reader(snapshot).load().await.unwrap();
        let mut live_files: Vec<String> = Vec::new();
        for manifest_entry in manifest_list.entries() {
            let manifest = table.manifest_reader().read(manifest_entry).await.unwrap();
            for entry in manifest.entries() {
                if entry.is_alive() {
                    live_files.push(entry.file_path().to_string());
                }
            }
        }
        live_files.sort();
        assert_eq!(live_files, vec!["test/3.parquet", "test/merged.parquet"]);

        let survivor = find_entry(&table, snapshot, "test/3.parquet")
            .await
            .expect("surviving file should still be in a manifest");
        assert_eq!(survivor.status(), ManifestStatus::Existing);
        assert_eq!(survivor.snapshot_id(), Some(append_snapshot.snapshot_id()));
        assert_eq!(
            survivor.sequence_number(),
            Some(append_snapshot.sequence_number())
        );
        assert_eq!(
            survivor.file_sequence_number,
            Some(append_snapshot.sequence_number())
        );
    }

    /// An explicit data sequence number is recorded on the added file instead
    /// of the one it would inherit from the rewrite snapshot.
    #[tokio::test]
    async fn test_rewrite_files_applies_data_sequence_number() {
        let catalog = new_memory_catalog().await;
        let table = make_v3_minimal_table_in_catalog(&catalog).await;

        let f1 = make_data_file(&table, "test/1.parquet", 10, 100);
        let table = append_files(&catalog, &table, vec![f1.clone()]).await;
        let append_sequence_number = table
            .metadata()
            .current_snapshot()
            .unwrap()
            .sequence_number();

        let merged = make_data_file(&table, "test/merged.parquet", 10, 100);
        let tx = Transaction::new(&table);
        let action = tx
            .rewrite_files()
            .delete_file(f1)
            .add_file(merged)
            .data_sequence_number(append_sequence_number);
        let tx = action.apply(tx).unwrap();
        let table = tx.commit(&catalog).await.unwrap();

        let snapshot = table.metadata().current_snapshot().unwrap();
        assert_ne!(snapshot.sequence_number(), append_sequence_number);

        let merged_entry = find_entry(&table, snapshot, "test/merged.parquet")
            .await
            .expect("added file should be in a manifest");
        assert_eq!(merged_entry.sequence_number(), Some(append_sequence_number));
    }

    /// A data sequence number above the one the new snapshot will carry is
    /// rejected.
    #[tokio::test]
    async fn test_rewrite_files_rejects_data_sequence_number_above_the_snapshot() {
        let catalog = new_memory_catalog().await;
        let table = make_v3_minimal_table_in_catalog(&catalog).await;

        let f1 = make_data_file(&table, "test/1.parquet", 10, 100);
        let table = append_files(&catalog, &table, vec![f1.clone()]).await;
        let snapshot_sequence_number = table.metadata().next_sequence_number();

        let merged = make_data_file(&table, "test/merged.parquet", 10, 100);
        let tx = Transaction::new(&table);
        let action = tx
            .rewrite_files()
            .delete_file(f1)
            .add_file(merged)
            .data_sequence_number(snapshot_sequence_number + 1);
        let tx = action.apply(tx).unwrap();
        let err = tx.commit(&catalog).await.unwrap_err();

        assert_eq!(err.kind(), ErrorKind::DataInvalid);
        assert!(
            err.to_string().contains(&format!(
                "Data sequence number {} is greater than the snapshot's {snapshot_sequence_number}.",
                snapshot_sequence_number + 1
            )),
            "{err}"
        );
    }

    /// Rewrite on an empty table (no snapshot) should fail because
    /// the delete target doesn't exist.
    #[tokio::test]
    async fn test_rewrite_files_empty_table() {
        let catalog = new_memory_catalog().await;
        let table = make_v3_minimal_table_in_catalog(&catalog).await;

        let f1 = make_data_file(&table, "test/1.parquet", 10, 100);
        let merged = make_data_file(&table, "test/merged.parquet", 10, 100);
        let tx = Transaction::new(&table);
        let action = tx.rewrite_files().delete_file(f1).add_file(merged);
        let tx = action.apply(tx).unwrap();
        let result = tx.commit(&catalog).await;

        assert!(result.is_err());
        assert!(
            result
                .unwrap_err()
                .message()
                .contains("Failed to find the following files to delete"),
        );
    }

    /// Rewrite where all files in a manifest are deleted should omit
    /// the manifest entirely (not leave an empty one).
    #[tokio::test]
    async fn test_rewrite_files_removes_empty_manifest() {
        let catalog = new_memory_catalog().await;
        let table = make_v3_minimal_table_in_catalog(&catalog).await;

        // Append 1 file → 1 manifest.
        let f1 = make_data_file(&table, "test/1.parquet", 10, 100);
        let table = append_files(&catalog, &table, vec![f1.clone()]).await;

        // Rewrite: delete f1, add merged. f1's manifest keeps no live entry,
        // but it still has to record the removal for this snapshot.
        let merged = make_data_file(&table, "test/merged.parquet", 10, 100);
        let tx = Transaction::new(&table);
        let action = tx.rewrite_files().delete_file(f1.clone()).add_file(merged);
        let tx = action.apply(tx).unwrap();
        let table = tx.commit(&catalog).await.unwrap();

        let snapshot = table.metadata().current_snapshot().unwrap();
        let emptied = find_entry(&table, snapshot, "test/1.parquet")
            .await
            .expect("the removal has to be recorded somewhere");
        assert_eq!(emptied.status(), ManifestStatus::Deleted);
        assert_eq!(emptied.snapshot_id(), Some(snapshot.snapshot_id()));
        let manifest_list = table.manifest_list_reader(snapshot).load().await.unwrap();
        assert_eq!(manifest_list.entries().len(), 2);
        assert!(
            manifest_list
                .entries()
                .iter()
                .any(|m| !m.has_added_files() && !m.has_existing_files()),
            "the emptied manifest holds only the deleted entry"
        );

        // A later rewrite drops it: it has nothing live, and no removal of its
        // own left to record. An append would carry it along, as in Java,
        // where only a merging commit rebuilds the manifest list.
        let merged = find_entry(&table, snapshot, "test/merged.parquet")
            .await
            .unwrap()
            .data_file()
            .clone();
        let merged_again = make_data_file(&table, "test/merged-2.parquet", 10, 100);
        let tx = Transaction::new(&table);
        let action = tx
            .rewrite_files()
            .delete_file(merged)
            .add_file(merged_again);
        let table = action.apply(tx).unwrap().commit(&catalog).await.unwrap();

        let snapshot = table.metadata().current_snapshot().unwrap();
        assert!(
            find_entry(&table, snapshot, "test/1.parquet")
                .await
                .is_none(),
            "an all-deleted manifest should not survive a later rewrite"
        );
    }

    /// A manifest left with only deleted entries records nothing live, whether
    /// the current snapshot or an older one left it that way.
    #[tokio::test]
    async fn test_rewrite_files_drops_all_deleted_manifests() {
        let catalog = new_memory_catalog().await;
        let table = make_v3_minimal_table_in_catalog(&catalog).await;

        let f1 = make_data_file(&table, "test/1.parquet", 10, 100);
        let f2 = make_data_file(&table, "test/2.parquet", 10, 100);
        let table = append_files(&catalog, &table, vec![f1.clone()]).await;
        let table = append_files(&catalog, &table, vec![f2]).await;
        let current_snapshot_id = table.metadata().current_snapshot().unwrap().snapshot_id();
        let earlier_snapshot_id = table
            .metadata()
            .current_snapshot()
            .unwrap()
            .parent_snapshot_id()
            .unwrap();
        let older = add_delete_only_manifest(&table, earlier_snapshot_id).await;
        let current = add_delete_only_manifest(&table, current_snapshot_id).await;

        let merged = make_data_file(&table, "test/merged.parquet", 10, 100);
        let tx = Transaction::new(&table);
        let action = tx.rewrite_files().delete_file(f1).add_file(merged);
        let tx = action.apply(tx).unwrap();
        let table = tx.commit(&catalog).await.unwrap();

        let snapshot = table.metadata().current_snapshot().unwrap();
        let manifest_list = table.manifest_list_reader(snapshot).load().await.unwrap();
        for path in [older, current] {
            assert!(
                !manifest_list
                    .entries()
                    .iter()
                    .any(|m| m.manifest_path == path),
                "{path} holds no live entry and should have been dropped"
            );
        }
    }

    /// Add a delete-only manifest, attributed to `added_snapshot_id`, to the
    /// manifest list of the table's current snapshot, and return its path.
    async fn add_delete_only_manifest(table: &Table, added_snapshot_id: i64) -> String {
        let added_sequence_number = table
            .metadata()
            .snapshot_by_id(added_snapshot_id)
            .unwrap()
            .sequence_number();
        let output = table
            .file_io()
            .new_output(format!(
                "{}/delete-only-{}.avro",
                table.metadata().metadata_location().unwrap(),
                Uuid::new_v4()
            ))
            .unwrap();
        let mut writer = ManifestWriterBuilder::new(
            output,
            Some(added_snapshot_id),
            table.metadata().current_schema().clone(),
            table.metadata().default_partition_spec().as_ref().clone(),
        )
        .build_v3_data();
        writer
            .add_delete_file(
                make_data_file(
                    table,
                    &format!("test/removed-{added_snapshot_id}.parquet"),
                    10,
                    100,
                ),
                added_sequence_number,
                Some(added_sequence_number),
            )
            .unwrap();
        let mut delete_manifest = writer.write_manifest_file().await.unwrap();
        // The manifest list writer only assigns sequence numbers to manifests of
        // the snapshot being written; this one belongs to an earlier snapshot.
        delete_manifest.sequence_number = added_sequence_number;
        delete_manifest.min_sequence_number = added_sequence_number;
        let delete_manifest_path = delete_manifest.manifest_path.clone();
        assert!(!delete_manifest.has_added_files());
        assert!(!delete_manifest.has_existing_files());

        append_to_manifest_list(table, delete_manifest).await;
        delete_manifest_path
    }

    /// Add a delete manifest, attributed to the table's current snapshot, to
    /// that snapshot's manifest list.
    async fn add_delete_manifest(table: &Table) -> String {
        let snapshot = table.metadata().current_snapshot().unwrap();
        let output = table
            .file_io()
            .new_output(format!(
                "{}/deletes-{}.avro",
                table.metadata().metadata_location().unwrap(),
                Uuid::new_v4()
            ))
            .unwrap();
        let mut writer = ManifestWriterBuilder::new(
            output,
            Some(snapshot.snapshot_id()),
            table.metadata().current_schema().clone(),
            table.metadata().default_partition_spec().as_ref().clone(),
        )
        .build_v3_deletes();
        let mut delete_file = make_data_file(table, "test/1-deletes.parquet", 1, 100);
        delete_file.content = DataContentType::PositionDeletes;
        writer
            .add_file(delete_file, snapshot.sequence_number())
            .unwrap();
        let delete_manifest = writer.write_manifest_file().await.unwrap();
        let delete_manifest_path = delete_manifest.manifest_path.clone();

        append_to_manifest_list(table, delete_manifest).await;
        delete_manifest_path
    }

    /// Rewrite the manifest list of the table's current snapshot so it also
    /// contains `manifest`.
    async fn append_to_manifest_list(table: &Table, manifest: ManifestFile) {
        let snapshot = table.metadata().current_snapshot().unwrap();
        let mut entries: Vec<ManifestFile> = table
            .manifest_list_reader(snapshot)
            .load()
            .await
            .unwrap()
            .consume_entries()
            .into_iter()
            .collect();
        entries.push(manifest);

        let mut manifest_list_writer = ManifestListWriter::v3(
            table
                .file_io()
                .new_output(snapshot.manifest_list())
                .unwrap()
                .writer()
                .await
                .unwrap(),
            snapshot.snapshot_id(),
            snapshot.parent_snapshot_id(),
            snapshot.sequence_number(),
            Some(table.metadata().next_row_id()),
        );
        manifest_list_writer
            .add_manifests(entries.into_iter())
            .unwrap();
        manifest_list_writer.close().await.unwrap();
    }

    /// A delete manifest added after the snapshot the rewrite was planned
    /// against must stop the commit.
    #[tokio::test]
    async fn test_rewrite_files_rejects_deletes_added_after_starting_snapshot() {
        let catalog = new_memory_catalog().await;
        let table = make_v3_minimal_table_in_catalog(&catalog).await;

        let f1 = make_data_file(&table, "test/1.parquet", 10, 100);
        let f2 = make_data_file(&table, "test/2.parquet", 10, 100);
        let table = append_files(&catalog, &table, vec![f1.clone()]).await;

        // Plan the rewrite against this snapshot, then let another commit land.
        let tx = Transaction::new(&table);
        let merged = make_data_file(&table, "test/merged.parquet", 10, 100);
        let action = Arc::new(tx.rewrite_files().delete_file(f1).add_file(merged));

        let table = append_files(&catalog, &table, vec![f2]).await;
        let delete_manifest_path = add_delete_manifest(&table).await;

        let Err(err) = action.commit(&table).await else {
            panic!("a delete manifest newer than the starting snapshot must be rejected");
        };
        assert_eq!(err.kind(), ErrorKind::DataInvalid);
        assert!(
            err.to_string().contains(&format!(
                "delete manifest {delete_manifest_path} was added after"
            )),
            "{err}"
        );
    }

    /// A rewrite planned against a table with no snapshot knows nothing about
    /// what the table holds once something is committed to it.
    #[tokio::test]
    async fn test_rewrite_files_rejects_commit_after_empty_starting_table() {
        let catalog = new_memory_catalog().await;
        let table = make_v3_minimal_table_in_catalog(&catalog).await;

        // Planned before the table had any snapshot.
        let f1 = make_data_file(&table, "test/1.parquet", 10, 100);
        let merged = make_data_file(&table, "test/merged.parquet", 10, 100);
        let tx = Transaction::new(&table);
        let action = Arc::new(tx.rewrite_files().delete_file(f1.clone()).add_file(merged));

        // The file it wants to replace only exists because of a later commit.
        let table = append_files(&catalog, &table, vec![f1]).await;

        let Err(err) = action.commit(&table).await else {
            panic!("a rewrite planned against an empty table must be rejected");
        };
        assert_eq!(err.kind(), ErrorKind::DataInvalid);
        assert!(
            err.to_string()
                .contains("planned against a table with no snapshot"),
            "{err}"
        );
    }

    /// A rewrite whose starting snapshot has been expired cannot rule out
    /// deletes added since, and says so rather than comparing against zero.
    #[tokio::test]
    async fn test_rewrite_files_rejects_expired_starting_snapshot() {
        let catalog = new_memory_catalog().await;
        let table = make_v3_minimal_table_in_catalog(&catalog).await;

        let f1 = make_data_file(&table, "test/1.parquet", 10, 100);
        let f2 = make_data_file(&table, "test/2.parquet", 10, 100);
        let table = append_files(&catalog, &table, vec![f1.clone()]).await;
        let starting_snapshot_id = table.metadata().current_snapshot().unwrap().snapshot_id();

        // Plan the rewrite against this snapshot, then expire it behind us.
        let tx = Transaction::new(&table);
        let merged = make_data_file(&table, "test/merged.parquet", 10, 100);
        let action = Arc::new(tx.rewrite_files().delete_file(f1).add_file(merged));

        let table = append_files(&catalog, &table, vec![f2]).await;
        let tx = Transaction::new(&table);
        let tx = tx
            .expire_snapshots()
            .expire_snapshot_ids([starting_snapshot_id])
            .apply(tx)
            .unwrap();
        let table = tx.commit(&catalog).await.unwrap();
        assert!(
            table
                .metadata()
                .snapshot_by_id(starting_snapshot_id)
                .is_none(),
            "the starting snapshot should have been expired"
        );

        let Err(err) = action.commit(&table).await else {
            panic!("an expired starting snapshot must be rejected");
        };
        assert_eq!(err.kind(), ErrorKind::DataInvalid);
        assert!(
            err.to_string().contains(&format!(
                "the starting snapshot {starting_snapshot_id} is no longer in the table"
            )),
            "{err}"
        );
    }

    /// A retried commit must not reuse the manifest paths of the attempt
    /// before it: the commit uuid is fixed, so only the counter separates them.
    #[tokio::test]
    async fn test_rewrite_files_writes_distinct_manifests_per_attempt() {
        let catalog = new_memory_catalog().await;
        let table = make_v3_minimal_table_in_catalog(&catalog).await;

        let f1 = make_data_file(&table, "test/1.parquet", 10, 100);
        let f2 = make_data_file(&table, "test/2.parquet", 10, 100);
        let table = append_files(&catalog, &table, vec![f1.clone(), f2.clone()]).await;

        let merged = make_data_file(&table, "test/merged.parquet", 10, 100);
        let tx = Transaction::new(&table);
        let action = Arc::new(tx.rewrite_files().delete_file(f1).add_file(merged));

        let first = manifest_paths(&table, Arc::clone(&action)).await;
        let second = manifest_paths(&table, action).await;

        assert_eq!(first.len(), 2, "{first:?}");
        assert_eq!(first.len(), second.len());
        for path in &first {
            assert!(!second.contains(path), "{path} was written twice");
        }
    }

    /// Commit `action` against `table` and return the paths of the manifests
    /// the resulting snapshot points at.
    async fn manifest_paths(table: &Table, action: Arc<RewriteFilesAction>) -> Vec<String> {
        let mut commit = action.commit(table).await.unwrap();
        let snapshot = commit
            .take_updates()
            .into_iter()
            .find_map(|update| match update {
                TableUpdate::AddSnapshot { snapshot } => Some(snapshot),
                _ => None,
            })
            .expect("commit should add a snapshot");

        let manifest_list = table
            .manifest_list_reader(&Arc::new(snapshot))
            .load()
            .await
            .unwrap();
        manifest_list
            .entries()
            .iter()
            .map(|entry| entry.manifest_path.clone())
            .collect()
    }

    /// An added file whose partition value does not fit the default spec is
    /// rejected before anything is written.
    #[tokio::test]
    async fn test_rewrite_files_rejects_incompatible_partition_value() {
        let catalog = new_memory_catalog().await;
        let table = make_v3_minimal_table_in_catalog(&catalog).await;

        let f1 = make_data_file(&table, "test/1.parquet", 10, 100);
        let table = append_files(&catalog, &table, vec![f1.clone()]).await;

        let mut merged = make_data_file(&table, "test/merged.parquet", 10, 100);
        merged.partition = Struct::from_iter([Some(Literal::string("not-a-long"))]);
        let tx = Transaction::new(&table);
        let action = tx.rewrite_files().delete_file(f1).add_file(merged);
        let tx = action.apply(tx).unwrap();
        let err = tx.commit(&catalog).await.unwrap_err();

        assert_eq!(err.kind(), ErrorKind::DataInvalid);
        assert!(
            err.to_string()
                .contains("Partition value is not compatible partition type"),
            "{err}"
        );
    }

    /// A delete file handed to `add_file` is rejected: a rewrite replaces data
    /// files, and the producer validation names the offending file.
    #[tokio::test]
    async fn test_rewrite_files_rejects_non_data_content_type() {
        let catalog = new_memory_catalog().await;
        let table = make_v3_minimal_table_in_catalog(&catalog).await;

        let f1 = make_data_file(&table, "test/1.parquet", 10, 100);
        let table = append_files(&catalog, &table, vec![f1.clone()]).await;

        let mut deletes = make_data_file(&table, "test/1-deletes.parquet", 1, 100);
        deletes.content = DataContentType::PositionDeletes;
        let tx = Transaction::new(&table);
        let action = tx.rewrite_files().delete_file(f1).add_file(deletes);
        let tx = action.apply(tx).unwrap();
        let err = tx.commit(&catalog).await.unwrap_err();

        assert_eq!(err.kind(), ErrorKind::DataInvalid);
        assert!(
            err.to_string().contains(
                "Only data content type is allowed in added data files, but test/1-deletes.parquet is PositionDeletes"
            ),
            "{err}"
        );
    }

    /// An added file that is already live in the current snapshot is rejected.
    #[tokio::test]
    async fn test_rewrite_files_rejects_already_referenced_file() {
        let catalog = new_memory_catalog().await;
        let table = make_v3_minimal_table_in_catalog(&catalog).await;

        let f1 = make_data_file(&table, "test/1.parquet", 10, 100);
        let f2 = make_data_file(&table, "test/2.parquet", 10, 100);
        let table = append_files(&catalog, &table, vec![f1.clone(), f2.clone()]).await;

        let tx = Transaction::new(&table);
        let action = tx.rewrite_files().delete_file(f1).add_file(f2);
        let tx = action.apply(tx).unwrap();
        let err = tx.commit(&catalog).await.unwrap_err();

        assert_eq!(err.kind(), ErrorKind::DataInvalid);
        assert!(
            err.to_string().contains(
                "Cannot add files that are already referenced by table, files: test/2.parquet"
            ),
            "{err}"
        );
    }

    /// Rewrite with no adds should fail validation.
    #[tokio::test]
    async fn test_rewrite_files_no_adds() {
        let catalog = new_memory_catalog().await;
        let table = make_v3_minimal_table_in_catalog(&catalog).await;

        let f1 = make_data_file(&table, "test/1.parquet", 10, 100);
        let tx = Transaction::new(&table);
        let action = tx.rewrite_files().delete_file(f1);
        let tx = action.apply(tx).unwrap();
        let result = tx.commit(&catalog).await;

        assert!(result.is_err());
        assert!(
            result
                .unwrap_err()
                .message()
                .contains("at least one file to add")
        );
    }

    // Partition-spec evolution: `ts` is identity-partitioned under spec 0, then
    // `day(ts)` becomes the default spec. Old files keep spec 0 and a
    // timestamptz partition value; new files carry spec 1 and a date.

    /// 2026-08-24T09:30:00Z and 2026-08-24T17:45:00Z, in microseconds.
    const TS_MORNING: i64 = 1_787_563_800_000_000;
    const TS_EVENING: i64 = 1_787_593_500_000_000;
    /// 2026-08-24, in days since the epoch.
    const DAY: i32 = 20_689;

    /// A table partitioned by `identity(ts)`, still on its first spec.
    async fn make_identity_ts_table(
        catalog: &impl Catalog,
        format_version: FormatVersion,
    ) -> Table {
        let namespace = NamespaceIdent::new(format!("ns1-{}", Uuid::new_v4()));
        catalog
            .create_namespace(&namespace, HashMap::new())
            .await
            .unwrap();

        let schema = Schema::builder()
            .with_fields(vec![
                NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
                NestedField::required(2, "ts", Type::Primitive(PrimitiveType::Timestamptz)).into(),
            ])
            .build()
            .unwrap();
        let spec = UnboundPartitionSpec::builder()
            .add_partition_field(2, "ts", Transform::Identity)
            .unwrap()
            .build();
        let creation = TableCreation::builder()
            .name("events".to_string())
            .schema(schema)
            .partition_spec(spec)
            .format_version(format_version)
            .build();
        catalog.create_table(&namespace, creation).await.unwrap()
    }

    /// Replace `identity(ts)` with `day(ts)` as the default spec.
    async fn evolve_to_day_ts(catalog: &impl Catalog, table: &Table) -> Table {
        let spec = UnboundPartitionSpec::builder()
            .add_partition_field(2, "ts_day", Transform::Day)
            .unwrap()
            .build();
        let commit = TableCommit::builder()
            .ident(table.identifier().clone())
            .requirements(vec![])
            .updates(vec![
                TableUpdate::AddSpec { spec },
                TableUpdate::SetDefaultSpec { spec_id: -1 },
            ])
            .build();
        let table = catalog.update_table(commit).await.unwrap();
        assert_eq!(table.metadata().default_partition_spec_id(), 1);
        table
    }

    fn make_file_in_spec(
        path: &str,
        records: u64,
        spec_id: i32,
        partition_value: Literal,
    ) -> DataFile {
        DataFileBuilder::default()
            .content(DataContentType::Data)
            .file_path(path.to_string())
            .file_format(DataFileFormat::Parquet)
            .file_size_in_bytes(records * 10)
            .record_count(records)
            .partition(Struct::from_iter([Some(partition_value)]))
            .partition_spec_id(spec_id)
            .build()
            .unwrap()
    }

    /// Live files of the current snapshot, keyed by path, with the spec id of
    /// the manifest that lists them.
    async fn live_files_by_manifest_spec(table: &Table) -> Vec<(String, i32)> {
        let snapshot = table.metadata().current_snapshot().unwrap();
        let manifest_list = table.manifest_list_reader(snapshot).load().await.unwrap();
        let mut live = Vec::new();
        for manifest_file in manifest_list.entries() {
            let manifest = table.manifest_reader().read(manifest_file).await.unwrap();
            for entry in manifest.entries().iter().filter(|e| e.is_alive()) {
                assert_eq!(
                    entry.data_file().partition_spec_id,
                    manifest_file.partition_spec_id,
                    "{} is listed by a manifest of another spec",
                    entry.file_path()
                );
                live.push((
                    entry.file_path().to_string(),
                    manifest_file.partition_spec_id,
                ));
            }
        }
        live.sort();
        live
    }

    /// Two old-spec files and one new-spec file; returns the table and the
    /// snapshot that appended the old-spec files.
    async fn spec_evolved_table_with_files(
        catalog: &impl Catalog,
        format_version: FormatVersion,
    ) -> (Table, SnapshotRef, [DataFile; 3]) {
        let table = make_identity_ts_table(catalog, format_version).await;
        let old_1 = make_file_in_spec(
            "test/old-1.parquet",
            10,
            0,
            Literal::timestamptz(TS_MORNING),
        );
        let old_2 = make_file_in_spec(
            "test/old-2.parquet",
            10,
            0,
            Literal::timestamptz(TS_EVENING),
        );
        let table = append_files(catalog, &table, vec![old_1.clone(), old_2.clone()]).await;
        let old_snapshot = table.metadata().current_snapshot().unwrap().clone();

        let table = evolve_to_day_ts(catalog, &table).await;
        let new_1 = make_file_in_spec("test/new-1.parquet", 10, 1, Literal::date(DAY));
        let table = append_files(catalog, &table, vec![new_1.clone()]).await;
        (table, old_snapshot, [old_1, old_2, new_1])
    }

    /// Compacting one old-spec file keeps the other in a manifest written under
    /// spec 0: its entry, partition value and the manifest's partition summary
    /// are still those of `identity(ts)`, not re-encoded under `day(ts)`.
    #[tokio::test]
    async fn test_rewrite_files_keeps_survivors_on_their_partition_spec() {
        for format_version in [FormatVersion::V2, FormatVersion::V3] {
            let catalog = new_memory_catalog().await;
            let (table, old_snapshot, [old_1, _old_2, _new_1]) =
                spec_evolved_table_with_files(&catalog, format_version).await;

            let merged = make_file_in_spec("test/merged.parquet", 10, 1, Literal::date(DAY));
            let tx = Transaction::new(&table);
            let action = tx.rewrite_files().delete_file(old_1).add_file(merged);
            let table = action.apply(tx).unwrap().commit(&catalog).await.unwrap();

            assert_eq!(
                live_files_by_manifest_spec(&table).await,
                vec![
                    ("test/merged.parquet".to_string(), 1),
                    ("test/new-1.parquet".to_string(), 1),
                    ("test/old-2.parquet".to_string(), 0),
                ],
                "{format_version}"
            );

            let snapshot = table.metadata().current_snapshot().unwrap();
            let survivor = find_entry(&table, snapshot, "test/old-2.parquet")
                .await
                .unwrap();
            assert_eq!(survivor.status(), ManifestStatus::Existing);
            assert_eq!(survivor.snapshot_id(), Some(old_snapshot.snapshot_id()));
            assert_eq!(
                survivor.sequence_number(),
                Some(old_snapshot.sequence_number())
            );
            assert_eq!(
                survivor.data_file().partition,
                Struct::from_iter([Some(Literal::timestamptz(TS_EVENING))])
            );

            let manifest_list = table.manifest_list_reader(snapshot).load().await.unwrap();
            let old_spec_manifest = manifest_list
                .entries()
                .iter()
                .find(|m| m.partition_spec_id == 0)
                .unwrap();
            // The summary spans the deleted entry as well as the survivor,
            // as it does in Java, where every entry updates it.
            let summary = &old_spec_manifest.partitions.as_ref().unwrap()[0];
            let morning = Datum::timestamptz_micros(TS_MORNING).to_bytes().unwrap();
            let evening = Datum::timestamptz_micros(TS_EVENING).to_bytes().unwrap();
            assert_eq!(summary.lower_bound.as_ref(), Some(&morning));
            assert_eq!(summary.upper_bound.as_ref(), Some(&evening));

            let totals = &snapshot.summary().additional_properties;
            assert_eq!(totals.get("total-data-files").unwrap(), "3");
            assert_eq!(totals.get("total-records").unwrap(), "30");
        }
    }

    /// One rewrite removing a file from each spec: both manifests are filtered
    /// under their own spec and the merged file lands under the default spec.
    #[tokio::test]
    async fn test_rewrite_files_across_partition_specs() {
        for format_version in [FormatVersion::V2, FormatVersion::V3] {
            let catalog = new_memory_catalog().await;
            let (table, _, [old_1, _old_2, new_1]) =
                spec_evolved_table_with_files(&catalog, format_version).await;

            let merged = make_file_in_spec("test/merged.parquet", 20, 1, Literal::date(DAY));
            let tx = Transaction::new(&table);
            let action = tx
                .rewrite_files()
                .delete_file(old_1)
                .delete_file(new_1)
                .add_file(merged);
            let table = action.apply(tx).unwrap().commit(&catalog).await.unwrap();

            assert_eq!(
                live_files_by_manifest_spec(&table).await,
                vec![
                    ("test/merged.parquet".to_string(), 1),
                    ("test/old-2.parquet".to_string(), 0),
                ],
                "{format_version}"
            );
            let totals = &table
                .metadata()
                .current_snapshot()
                .unwrap()
                .summary()
                .additional_properties;
            assert_eq!(totals.get("deleted-data-files").unwrap(), "2");
            assert_eq!(totals.get("total-data-files").unwrap(), "2");
            assert_eq!(totals.get("total-records").unwrap(), "30");
        }
    }

    /// A second compaction that removes the last old-spec file drops the spec-0
    /// manifest, and the totals chained through both rewrites stay exact.
    #[tokio::test]
    async fn test_rewrite_files_retires_the_old_spec() {
        for format_version in [FormatVersion::V2, FormatVersion::V3] {
            let catalog = new_memory_catalog().await;
            let (table, _, [old_1, old_2, new_1]) =
                spec_evolved_table_with_files(&catalog, format_version).await;

            let merged = make_file_in_spec("test/merged-1.parquet", 10, 1, Literal::date(DAY));
            let tx = Transaction::new(&table);
            let action = tx.rewrite_files().delete_file(old_1).add_file(merged);
            let table = action.apply(tx).unwrap().commit(&catalog).await.unwrap();

            let merged = make_file_in_spec("test/merged-2.parquet", 20, 1, Literal::date(DAY));
            let tx = Transaction::new(&table);
            let action = tx
                .rewrite_files()
                .delete_file(old_2)
                .delete_file(new_1)
                .add_file(merged);
            let table = action.apply(tx).unwrap().commit(&catalog).await.unwrap();

            assert_eq!(
                live_files_by_manifest_spec(&table).await,
                vec![
                    ("test/merged-1.parquet".to_string(), 1),
                    ("test/merged-2.parquet".to_string(), 1),
                ],
                "{format_version}"
            );
            let snapshot = table.metadata().current_snapshot().unwrap();
            let manifest_list = table.manifest_list_reader(snapshot).load().await.unwrap();
            assert!(
                manifest_list
                    .entries()
                    .iter()
                    .filter(|m| m.partition_spec_id == 0)
                    .all(|m| !m.has_added_files() && !m.has_existing_files()),
                "{format_version}: a spec-0 manifest kept a live file"
            );

            let totals = &snapshot.summary().additional_properties;
            assert_eq!(totals.get("total-data-files").unwrap(), "2");
            assert_eq!(totals.get("total-records").unwrap(), "30");

            // The spec-0 manifest only carries the removal made by the snapshot
            // that emptied it. The next rewrite has no reason to keep it.
            let merged = make_file_in_spec("test/merged-3.parquet", 10, 1, Literal::date(DAY));
            let tx = Transaction::new(&table);
            let action = tx
                .rewrite_files()
                .delete_file(make_file_in_spec(
                    "test/merged-1.parquet",
                    10,
                    1,
                    Literal::date(DAY),
                ))
                .add_file(merged);
            let table = action.apply(tx).unwrap().commit(&catalog).await.unwrap();

            let snapshot = table.metadata().current_snapshot().unwrap();
            let manifest_list = table.manifest_list_reader(snapshot).load().await.unwrap();
            assert!(
                manifest_list
                    .entries()
                    .iter()
                    .all(|m| m.partition_spec_id == 1),
                "{format_version}: a spec-0 manifest outlived its last file"
            );
        }
    }

    /// The summary counts and names the partitions a rewrite changed, each
    /// under its file's own spec: one `identity(ts)` partition lost a file, one
    /// `day(ts)` partition gained one.
    #[tokio::test]
    async fn test_rewrite_files_summarizes_partitions_of_both_specs() {
        let catalog = new_memory_catalog().await;
        let (table, _, [old_1, _old_2, _new_1]) =
            spec_evolved_table_with_files(&catalog, FormatVersion::V2).await;
        // Fast append reports the partition it changed.
        let appended = &table
            .metadata()
            .current_snapshot()
            .unwrap()
            .summary()
            .additional_properties;
        assert_eq!(
            appended.get("changed-partition-count").map(String::as_str),
            Some("1")
        );

        let tx = Transaction::new(&table);
        let tx = tx
            .update_table_properties()
            .set(
                "write.summary.partition-limit".to_string(),
                "10".to_string(),
            )
            .apply(tx)
            .unwrap();
        let table = tx.commit(&catalog).await.unwrap();

        let merged = make_file_in_spec("test/merged.parquet", 10, 1, Literal::date(DAY));
        let tx = Transaction::new(&table);
        let action = tx.rewrite_files().delete_file(old_1).add_file(merged);
        let table = action.apply(tx).unwrap().commit(&catalog).await.unwrap();

        let summary = &table
            .metadata()
            .current_snapshot()
            .unwrap()
            .summary()
            .additional_properties;
        assert_eq!(
            summary.get("changed-partition-count").map(String::as_str),
            Some("2"),
            "{summary:?}"
        );
        // The removed file is named under `identity(ts)`, the added one under
        // `day(ts)`.
        let mut partitions: Vec<&str> = summary
            .keys()
            .filter_map(|k| k.strip_prefix("partitions."))
            .collect();
        partitions.sort();
        assert_eq!(
            partitions,
            vec!["ts=2026-08-24+09%3A30%3A00+UTC", "ts_day=2026-08-24"],
            "{summary:?}"
        );
    }

    const MIN_COUNT_TO_MERGE: &str = TableProperties::PROPERTY_COMMIT_MANIFEST_MIN_COUNT_TO_MERGE;

    #[tokio::test]
    async fn test_rewrite_files_merges_manifests_on_v1_table() {
        let catalog = new_memory_catalog().await;
        let table = make_v1_minimal_table_in_catalog(&catalog).await;
        rewrite_files_merging_manifests(&catalog, table).await;
    }

    #[tokio::test]
    async fn test_rewrite_files_merges_manifests_on_v2_table() {
        let catalog = new_memory_catalog().await;
        let table = make_v2_minimal_table_in_catalog(&catalog).await;
        rewrite_files_merging_manifests(&catalog, table).await;
    }

    async fn rewrite_files_merging_manifests(catalog: &impl Catalog, table: Table) {
        let table = set_table_properties(catalog, &table, &[(MIN_COUNT_TO_MERGE, "3")]).await;
        let f1 = make_data_file(&table, "test/1.parquet", 10, 100);
        let f2 = make_data_file(&table, "test/2.parquet", 10, 100);
        let f3 = make_data_file(&table, "test/3.parquet", 10, 100);
        let f4 = make_data_file(&table, "test/4.parquet", 10, 100);
        let table = append_files(catalog, &table, vec![f1.clone(), f2]).await;
        let table = append_files(catalog, &table, vec![f3]).await;
        let entries_before = load_current_entries(&table).await;

        let tx = Transaction::new(&table);
        let action = tx
            .rewrite_files()
            .with_manifest_merge(true)
            .delete_file(f1)
            .add_file(f4);
        let table = action.apply(tx).unwrap().commit(catalog).await.unwrap();

        let snapshot = table.metadata().current_snapshot().unwrap();
        let manifests = load_current_manifests(&table).await;
        let entries = load_current_entries(&table).await;
        assert_eq!(manifests.len(), 1);
        assert_eq!(collect_live_paths(&entries), [
            "test/2.parquet",
            "test/3.parquet",
            "test/4.parquet"
        ]);
        let removed = find_entry_by_path(&entries, "test/1.parquet");
        assert_eq!(removed.status(), ManifestStatus::Deleted);
        assert_eq!(removed.snapshot_id(), Some(snapshot.snapshot_id()));
        for path in ["test/2.parquet", "test/3.parquet"] {
            let carried = find_entry_by_path(&entries, path);
            let original = find_entry_by_path(&entries_before, path);
            assert_eq!(carried.status(), ManifestStatus::Existing);
            assert_eq!(carried.snapshot_id(), original.snapshot_id());
            assert_eq!(carried.sequence_number(), original.sequence_number());
        }
    }

    /// A rewrite that filters a manifest and merges it in the same commit
    /// keeps the rows of the files it carries where they were.
    #[tokio::test]
    async fn test_rewrite_files_merging_its_filtered_manifest_keeps_first_row_ids() {
        let catalog = new_memory_catalog().await;
        let table = make_v3_minimal_table_in_catalog(&catalog).await;
        let table = set_table_properties(&catalog, &table, &[(MIN_COUNT_TO_MERGE, "3")]).await;
        let f1 = make_data_file(&table, "test/1.parquet", 10, 100);
        let f2 = make_data_file(&table, "test/2.parquet", 20, 100);
        let f3 = make_data_file(&table, "test/3.parquet", 5, 100);
        let f4 = make_data_file(&table, "test/4.parquet", 7, 100);
        let table = append_files(&catalog, &table, vec![f1.clone(), f2]).await;
        let table = append_files(&catalog, &table, vec![f3]).await;

        let tx = Transaction::new(&table);
        let action = tx
            .rewrite_files()
            .with_manifest_merge(true)
            .delete_file(f1)
            .add_file(f4);
        let table = action.apply(tx).unwrap().commit(&catalog).await.unwrap();

        let manifests = load_current_manifests(&table).await;
        let entries = load_current_entries(&table).await;
        assert_eq!(manifests.len(), 1);
        assert_eq!(manifests[0].first_row_id, Some(35));
        for (path, first_row_id) in [
            ("test/2.parquet", 10),
            ("test/3.parquet", 30),
            ("test/4.parquet", 35),
        ] {
            let data_file = find_entry_by_path(&entries, path).data_file();
            assert_eq!(data_file.first_row_id(), Some(first_row_id), "{path}");
        }
    }

    #[tokio::test]
    async fn test_merge_never_combines_partition_specs() {
        let catalog = new_memory_catalog().await;
        let (table, _, _) = spec_evolved_table_with_files(&catalog, FormatVersion::V3).await;
        let table = set_table_properties(&catalog, &table, &[(MIN_COUNT_TO_MERGE, "2")]).await;
        let new_2 = make_file_in_spec("test/new-2.parquet", 10, 1, Literal::date(DAY));
        let new_3 = make_file_in_spec("test/new-3.parquet", 10, 1, Literal::date(DAY));
        let table = append_files(&catalog, &table, vec![new_2]).await;
        let manifests_before = load_current_manifests(&table).await;

        let table = append_files_merging_manifests(&catalog, &table, vec![new_3]).await;

        let manifests = load_current_manifests(&table).await;
        assert_eq!(manifests.len(), 2);
        assert_eq!(manifests[0].partition_spec_id, 1);
        assert_eq!(manifests[1], manifests_before[0]);
        assert_eq!(live_files_by_manifest_spec(&table).await, vec![
            ("test/new-1.parquet".to_string(), 1),
            ("test/new-2.parquet".to_string(), 1),
            ("test/new-3.parquet".to_string(), 1),
            ("test/old-1.parquet".to_string(), 0),
            ("test/old-2.parquet".to_string(), 0),
        ]);
    }

    #[tokio::test]
    async fn test_merge_lists_delete_manifests_untouched() {
        let catalog = new_memory_catalog().await;
        let table = make_v3_minimal_table_in_catalog(&catalog).await;
        let table = set_table_properties(&catalog, &table, &[(MIN_COUNT_TO_MERGE, "2")]).await;
        let f1 = make_data_file(&table, "test/1.parquet", 10, 100);
        let f2 = make_data_file(&table, "test/2.parquet", 10, 100);
        let f3 = make_data_file(&table, "test/3.parquet", 10, 100);
        let table = append_files(&catalog, &table, vec![f1]).await;
        let table = append_files(&catalog, &table, vec![f2]).await;
        let delete_manifest_path = add_delete_manifest(&table).await;
        let manifests_before = load_current_manifests(&table).await;

        let table = append_files_merging_manifests(&catalog, &table, vec![f3]).await;

        let manifests = load_current_manifests(&table).await;
        assert_eq!(manifests.len(), 2);
        assert_eq!(manifests[0].existing_files_count, Some(2));
        assert_eq!(manifests[1].manifest_path, delete_manifest_path);
        assert_eq!(manifests[1], manifests_before[2]);
    }

    /// Give the table's main branch a retention of its own.
    async fn set_main_branch_retention(
        catalog: &impl Catalog,
        table: &Table,
    ) -> (Table, SnapshotRetention) {
        let retention = SnapshotRetention::branch(Some(5), Some(1_000), Some(2_000));
        let commit = TableCommit::builder()
            .ident(table.identifier().clone())
            .requirements(vec![])
            .updates(vec![TableUpdate::SetSnapshotRef {
                ref_name: MAIN_BRANCH.to_string(),
                reference: SnapshotReference::new(
                    table.metadata().current_snapshot_id().unwrap(),
                    retention.clone(),
                ),
            }])
            .build();
        (catalog.update_table(commit).await.unwrap(), retention)
    }

    #[tokio::test]
    async fn test_fast_append_keeps_main_branch_retention() {
        let catalog = new_memory_catalog().await;
        let table = make_v2_minimal_table_in_catalog(&catalog).await;
        let f1 = make_data_file(&table, "test/1.parquet", 10, 100);
        let f2 = make_data_file(&table, "test/2.parquet", 10, 100);
        let table = append_files(&catalog, &table, vec![f1]).await;
        let (table, retention) = set_main_branch_retention(&catalog, &table).await;

        let table = append_files(&catalog, &table, vec![f2]).await;

        let main_branch = &table.metadata().refs()[MAIN_BRANCH];
        assert_eq!(
            Some(main_branch.snapshot_id),
            table.metadata().current_snapshot_id()
        );
        assert_eq!(main_branch.retention, retention);
    }

    #[tokio::test]
    async fn test_rewrite_files_keeps_main_branch_retention() {
        let catalog = new_memory_catalog().await;
        let table = make_v2_minimal_table_in_catalog(&catalog).await;
        let f1 = make_data_file(&table, "test/1.parquet", 10, 100);
        let f2 = make_data_file(&table, "test/2.parquet", 10, 100);
        let table = append_files(&catalog, &table, vec![f1.clone()]).await;
        let (table, retention) = set_main_branch_retention(&catalog, &table).await;

        let tx = Transaction::new(&table);
        let action = tx.rewrite_files().delete_file(f1).add_file(f2);
        let table = action.apply(tx).unwrap().commit(&catalog).await.unwrap();

        let main_branch = &table.metadata().refs()[MAIN_BRANCH];
        assert_eq!(
            Some(main_branch.snapshot_id),
            table.metadata().current_snapshot_id()
        );
        assert_eq!(main_branch.retention, retention);
    }

    #[tokio::test]
    async fn test_fast_append_dates_snapshot_after_a_parent_dated_in_the_future() {
        let catalog = new_memory_catalog().await;
        let table = make_v2_minimal_table_in_catalog(&catalog).await;
        let f1 = make_data_file(&table, "test/1.parquet", 10, 100);
        let f2 = make_data_file(&table, "test/2.parquet", 10, 100);
        let table = append_files(&catalog, &table, vec![f1]).await;
        let first_snapshot = table.metadata().current_snapshot().unwrap();
        let an_hour_from_now_ms = chrono::Utc::now().timestamp_millis() + 3_600_000;
        let future_snapshot = Snapshot::builder()
            .with_snapshot_id(first_snapshot.snapshot_id() ^ 1)
            .with_parent_snapshot_id(Some(first_snapshot.snapshot_id()))
            .with_sequence_number(first_snapshot.sequence_number() + 1)
            .with_timestamp_ms(an_hour_from_now_ms)
            .with_manifest_list(first_snapshot.manifest_list().to_string())
            .with_summary(first_snapshot.summary().clone())
            .with_schema_id(table.metadata().current_schema_id())
            .build();
        let commit = TableCommit::builder()
            .ident(table.identifier().clone())
            .requirements(vec![])
            .updates(vec![
                TableUpdate::AddSnapshot {
                    snapshot: future_snapshot.clone(),
                },
                TableUpdate::SetSnapshotRef {
                    ref_name: MAIN_BRANCH.to_string(),
                    reference: SnapshotReference::new(
                        future_snapshot.snapshot_id(),
                        SnapshotRetention::branch(None, None, None),
                    ),
                },
            ])
            .build();
        let table = catalog.update_table(commit).await.unwrap();

        let table = append_files(&catalog, &table, vec![f2]).await;

        let snapshot = table.metadata().current_snapshot().unwrap();
        assert_eq!(snapshot.timestamp_ms(), an_hour_from_now_ms + 1);
    }

    #[tokio::test]
    async fn test_merge_carries_entry_without_file_sequence_number() {
        let catalog = new_memory_catalog().await;
        let table = make_v3_minimal_table_in_catalog(&catalog).await;
        let table = set_table_properties(&catalog, &table, &[(MIN_COUNT_TO_MERGE, "2")]).await;
        let f1 = make_data_file(&table, "test/1.parquet", 10, 100);
        let f2 = make_data_file(&table, "test/2.parquet", 10, 100);
        let f3 = make_data_file(&table, "test/3.parquet", 10, 100);
        let table = append_files(&catalog, &table, vec![f1]).await;
        let snapshot = table.metadata().current_snapshot().unwrap();
        let output = table
            .file_io()
            .new_output(format!(
                "{}/no-file-sequence-number.avro",
                table.metadata().metadata_location().unwrap()
            ))
            .unwrap();
        let mut writer = ManifestWriterBuilder::new(
            output,
            Some(snapshot.snapshot_id()),
            table.metadata().current_schema().clone(),
            table.metadata().default_partition_spec().as_ref().clone(),
        )
        .build_v3_data();
        writer
            .add_existing_file(f2, snapshot.snapshot_id(), snapshot.sequence_number(), None)
            .unwrap();
        append_to_manifest_list(&table, writer.write_manifest_file().await.unwrap()).await;

        let table = append_files_merging_manifests(&catalog, &table, vec![f3]).await;

        let manifests = load_current_manifests(&table).await;
        let entries = load_current_entries(&table).await;
        let carried = find_entry_by_path(&entries, "test/2.parquet");
        assert_eq!(manifests.len(), 1);
        assert_eq!(carried.status(), ManifestStatus::Existing);
        assert_eq!(carried.sequence_number(), Some(snapshot.sequence_number()));
        assert_eq!(carried.file_sequence_number, None);
    }

    #[tokio::test]
    async fn test_rewrite_files_without_duplicate_check_adds_referenced_file() {
        let catalog = new_memory_catalog().await;
        let table = make_v3_minimal_table_in_catalog(&catalog).await;
        let f1 = make_data_file(&table, "test/1.parquet", 10, 100);
        let f2 = make_data_file(&table, "test/2.parquet", 10, 100);
        let table = append_files(&catalog, &table, vec![f1.clone(), f2.clone()]).await;

        let tx = Transaction::new(&table);
        let action = tx
            .rewrite_files()
            .with_check_duplicate(false)
            .delete_file(f1)
            .add_file(f2);
        let table = action.apply(tx).unwrap().commit(&catalog).await.unwrap();

        let entries = load_current_entries(&table).await;
        assert_eq!(collect_live_paths(&entries), [
            "test/2.parquet",
            "test/2.parquet"
        ]);
    }

    /// Delete the object of `manifest`, so that reading it fails.
    async fn make_unreadable(table: &Table, manifest: &ManifestFile) {
        table
            .file_io()
            .delete(&manifest.manifest_path)
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn test_rewrite_files_leaves_a_manifest_of_another_partition_unread() {
        let catalog = new_memory_catalog().await;
        let table = make_v2_minimal_table_in_catalog(&catalog).await;
        let spec_id = table.metadata().default_partition_spec_id();
        let f1 = make_file_in_spec("test/1.parquet", 10, spec_id, Literal::long(1));
        let f2 = make_file_in_spec("test/2.parquet", 10, spec_id, Literal::long(2));
        let f3 = make_file_in_spec("test/3.parquet", 10, spec_id, Literal::long(1));
        let table = append_files(&catalog, &table, vec![f1.clone()]).await;
        let other_partition = load_current_manifests(&table).await;
        let table = append_files(&catalog, &table, vec![f2.clone()]).await;
        let other_partition: Vec<ManifestFile> = load_current_manifests(&table)
            .await
            .into_iter()
            .filter(|manifest| !other_partition.contains(manifest))
            .collect();
        make_unreadable(&table, &other_partition[0]).await;

        let tx = Transaction::new(&table);
        let action = tx
            .rewrite_files()
            .with_check_duplicate(false)
            .delete_file(f1)
            .add_file(f3);
        let table = action.apply(tx).unwrap().commit(&catalog).await.unwrap();

        let manifests = load_current_manifests(&table).await;
        assert_eq!(other_partition.len(), 1);
        assert!(manifests.contains(&other_partition[0]));
        assert_eq!(manifests.len(), 3);
    }

    #[tokio::test]
    async fn test_rewrite_files_reads_no_manifest_after_finding_every_removed_file() {
        let catalog = new_memory_catalog().await;
        let table = make_v2_minimal_table_in_catalog(&catalog).await;
        let f1 = make_data_file(&table, "test/1.parquet", 10, 100);
        let f2 = make_data_file(&table, "test/2.parquet", 10, 100);
        let f3 = make_data_file(&table, "test/3.parquet", 10, 100);
        let table = append_files(&catalog, &table, vec![f1.clone()]).await;
        let table = append_files(&catalog, &table, vec![f2.clone()]).await;
        let manifests_before = load_current_manifests(&table).await;
        let first_manifest = table
            .manifest_reader()
            .read(&manifests_before[0])
            .await
            .unwrap();
        let in_first_manifest = if first_manifest.entries()[0].file_path() == f1.file_path() {
            f1
        } else {
            f2
        };
        make_unreadable(&table, &manifests_before[1]).await;

        let tx = Transaction::new(&table);
        let action = tx
            .rewrite_files()
            .with_check_duplicate(false)
            .delete_file(in_first_manifest)
            .add_file(f3);
        let table = action.apply(tx).unwrap().commit(&catalog).await.unwrap();

        let manifests = load_current_manifests(&table).await;
        assert_eq!(manifests_before.len(), 2);
        assert!(manifests.contains(&manifests_before[1]));
        assert!(!manifests.contains(&manifests_before[0]));
    }

    #[tokio::test]
    async fn test_rewrite_files_removes_files_of_two_partitions() {
        let catalog = new_memory_catalog().await;
        let table = make_v2_minimal_table_in_catalog(&catalog).await;
        let spec_id = table.metadata().default_partition_spec_id();
        let f1 = make_file_in_spec("test/1.parquet", 10, spec_id, Literal::long(1));
        let f2 = make_file_in_spec("test/2.parquet", 10, spec_id, Literal::long(2));
        let f3 = make_file_in_spec("test/3.parquet", 10, spec_id, Literal::long(3));
        let f4 = make_file_in_spec("test/4.parquet", 20, spec_id, Literal::long(1));
        let table = append_files(&catalog, &table, vec![f1.clone()]).await;
        let table = append_files(&catalog, &table, vec![f2.clone()]).await;
        let table = append_files(&catalog, &table, vec![f3]).await;

        let tx = Transaction::new(&table);
        let action = tx
            .rewrite_files()
            .delete_file(f1)
            .delete_file(f2)
            .add_file(f4);
        let table = action.apply(tx).unwrap().commit(&catalog).await.unwrap();

        let entries = load_current_entries(&table).await;
        assert_eq!(collect_live_paths(&entries), [
            "test/3.parquet",
            "test/4.parquet"
        ]);
    }

    #[tokio::test]
    async fn test_rewrite_files_removes_a_file_of_the_null_partition() {
        let catalog = new_memory_catalog().await;
        let table = make_v2_minimal_table_in_catalog(&catalog).await;
        let spec_id = table.metadata().default_partition_spec_id();
        let in_null_partition = DataFileBuilder::default()
            .content(DataContentType::Data)
            .file_path("test/1.parquet".to_string())
            .file_format(DataFileFormat::Parquet)
            .file_size_in_bytes(100)
            .record_count(10)
            .partition(Struct::from_iter([None::<Literal>]))
            .partition_spec_id(spec_id)
            .build()
            .unwrap();
        let f2 = make_file_in_spec("test/2.parquet", 10, spec_id, Literal::long(2));
        let f3 = make_file_in_spec("test/3.parquet", 10, spec_id, Literal::long(2));
        let table = append_files(&catalog, &table, vec![in_null_partition.clone()]).await;
        let table = append_files(&catalog, &table, vec![f2]).await;

        let tx = Transaction::new(&table);
        let action = tx
            .rewrite_files()
            .delete_file(in_null_partition)
            .add_file(f3);
        let table = action.apply(tx).unwrap().commit(&catalog).await.unwrap();

        let entries = load_current_entries(&table).await;
        assert_eq!(collect_live_paths(&entries), [
            "test/2.parquet",
            "test/3.parquet"
        ]);
    }

    /// The file among `files` that `manifest` lists.
    async fn find_file_listed_in(
        table: &Table,
        manifest: &ManifestFile,
        files: &[DataFile],
    ) -> DataFile {
        let manifest = table.manifest_reader().read(manifest).await.unwrap();
        let listed_path = manifest.entries()[0].file_path();
        files
            .iter()
            .find(|file| file.file_path() == listed_path)
            .unwrap()
            .clone()
    }

    #[tokio::test]
    async fn test_rewrite_files_reads_only_the_manifest_a_removed_file_is_listed_in() {
        let catalog = new_memory_catalog().await;
        let table = make_v2_minimal_table_in_catalog(&catalog).await;
        let f1 = make_data_file(&table, "test/1.parquet", 10, 100);
        let f2 = make_data_file(&table, "test/2.parquet", 10, 100);
        let f3 = make_data_file(&table, "test/3.parquet", 10, 100);
        let table = append_files(&catalog, &table, vec![f1.clone()]).await;
        let table = append_files(&catalog, &table, vec![f2.clone()]).await;
        let manifests_before = load_current_manifests(&table).await;
        let in_last_manifest = find_file_listed_in(&table, &manifests_before[1], &[f1, f2]).await;
        make_unreadable(&table, &manifests_before[0]).await;

        let tx = Transaction::new(&table);
        let action = tx
            .rewrite_files()
            .with_check_duplicate(false)
            .delete_file_listed_in(in_last_manifest, &manifests_before[1].manifest_path)
            .add_file(f3);
        let table = action.apply(tx).unwrap().commit(&catalog).await.unwrap();

        let manifests = load_current_manifests(&table).await;
        assert_eq!(manifests_before.len(), 2);
        assert!(manifests.contains(&manifests_before[0]));
        assert!(!manifests.contains(&manifests_before[1]));
    }

    #[tokio::test]
    async fn test_rewrite_files_finds_a_removed_file_another_manifest_lists() {
        let catalog = new_memory_catalog().await;
        let table = make_v2_minimal_table_in_catalog(&catalog).await;
        let f1 = make_data_file(&table, "test/1.parquet", 10, 100);
        let f2 = make_data_file(&table, "test/2.parquet", 10, 100);
        let f3 = make_data_file(&table, "test/3.parquet", 10, 100);
        let table = append_files(&catalog, &table, vec![f1.clone()]).await;
        let table = append_files(&catalog, &table, vec![f2.clone()]).await;
        let manifests_before = load_current_manifests(&table).await;
        let in_last_manifest =
            find_file_listed_in(&table, &manifests_before[1], &[f1, f2.clone()]).await;
        let removed_path = in_last_manifest.file_path().to_string();

        let tx = Transaction::new(&table);
        let action = tx
            .rewrite_files()
            .delete_file_listed_in(in_last_manifest, &manifests_before[0].manifest_path)
            .add_file(f3);
        let table = action.apply(tx).unwrap().commit(&catalog).await.unwrap();

        let entries = load_current_entries(&table).await;
        assert!(!collect_live_paths(&entries).contains(&removed_path.as_str()));
        assert_eq!(collect_live_paths(&entries).len(), 2);
    }

    #[tokio::test]
    async fn test_rewrite_files_finds_a_removed_file_whose_named_manifest_is_not_listed() {
        let catalog = new_memory_catalog().await;
        let table = make_v2_minimal_table_in_catalog(&catalog).await;
        let f1 = make_data_file(&table, "test/1.parquet", 10, 100);
        let f2 = make_data_file(&table, "test/2.parquet", 10, 100);
        let table = append_files(&catalog, &table, vec![f1.clone()]).await;

        let tx = Transaction::new(&table);
        let action = tx
            .rewrite_files()
            .delete_file_listed_in(f1, "test/metadata/no-such-manifest.avro")
            .add_file(f2);
        let table = action.apply(tx).unwrap().commit(&catalog).await.unwrap();

        let entries = load_current_entries(&table).await;
        assert_eq!(collect_live_paths(&entries), ["test/2.parquet"]);
    }

    /// A storage that reads and writes through the file IO of a table and
    /// records the path of every read and of every write, failing the write
    /// it is told to.
    #[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize)]
    struct RecordingStorage {
        #[serde(skip)]
        file_io: Option<FileIO>,
        #[serde(skip)]
        read_paths: Arc<Mutex<Vec<String>>>,
        #[serde(skip)]
        written_paths: Arc<Mutex<Vec<String>>>,
        /// Which write fails, counting from one, if any.
        #[serde(skip)]
        failing_write_number: Option<usize>,
    }

    impl RecordingStorage {
        fn file_io(&self) -> &FileIO {
            self.file_io.as_ref().unwrap()
        }

        fn record_read(&self, path: &str) {
            self.read_paths.lock().unwrap().push(path.to_string());
        }

        fn record_write(&self, path: &str) -> Result<()> {
            let mut written_paths = self.written_paths.lock().unwrap();
            written_paths.push(path.to_string());
            if self.failing_write_number == Some(written_paths.len()) {
                return Err(Error::new(
                    ErrorKind::Unexpected,
                    format!("the write of {path} was made to fail"),
                ));
            }
            Ok(())
        }
    }

    #[async_trait]
    #[typetag::serde]
    impl Storage for RecordingStorage {
        async fn exists(&self, path: &str) -> Result<bool> {
            self.file_io().exists(path).await
        }

        async fn metadata(&self, path: &str) -> Result<FileMetadata> {
            self.file_io().new_input(path)?.metadata().await
        }

        async fn read(&self, path: &str) -> Result<Bytes> {
            self.record_read(path);
            self.file_io().new_input(path)?.read().await
        }

        async fn reader(&self, path: &str) -> Result<Box<dyn FileRead>> {
            self.record_read(path);
            self.file_io().new_input(path)?.reader().await
        }

        async fn write(&self, path: &str, bs: Bytes) -> Result<()> {
            self.record_write(path)?;
            self.file_io().new_output(path)?.write(bs).await
        }

        async fn writer(&self, path: &str) -> Result<Box<dyn FileWrite>> {
            self.record_write(path)?;
            self.file_io().new_output(path)?.writer().await
        }

        async fn delete(&self, path: &str) -> Result<()> {
            self.file_io().delete(path).await
        }

        async fn delete_prefix(&self, path: &str) -> Result<()> {
            self.file_io().delete_prefix(path).await
        }

        async fn delete_stream(&self, paths: BoxStream<'static, String>) -> Result<()> {
            self.file_io().delete_stream(paths).await
        }

        fn new_input(&self, path: &str) -> Result<InputFile> {
            Ok(InputFile::new(Arc::new(self.clone()), path.to_string()))
        }

        fn new_output(&self, path: &str) -> Result<OutputFile> {
            Ok(OutputFile::new(Arc::new(self.clone()), path.to_string()))
        }
    }

    #[typetag::serde]
    impl StorageFactory for RecordingStorage {
        fn build(&self, _config: &StorageConfig) -> Result<Arc<dyn Storage>> {
            Ok(Arc::new(self.clone()))
        }
    }

    /// `table` reading its files through a storage that records the path of
    /// every read, and the paths it records.
    fn record_reads(table: &Table) -> (Table, Arc<Mutex<Vec<String>>>) {
        let storage = RecordingStorage {
            file_io: Some(table.file_io().clone()),
            ..Default::default()
        };
        let read_paths = Arc::clone(&storage.read_paths);
        let file_io = FileIOBuilder::new(Arc::new(storage)).build();
        (table.clone().with_file_io(file_io), read_paths)
    }

    /// `table` writing its files through a storage that fails the write
    /// numbered `failing_write_number`, counting from one, and the paths of
    /// the writes it was asked for.
    fn fail_write(table: &Table, failing_write_number: usize) -> (Table, Arc<Mutex<Vec<String>>>) {
        let storage = RecordingStorage {
            file_io: Some(table.file_io().clone()),
            failing_write_number: Some(failing_write_number),
            ..Default::default()
        };
        let written_paths = Arc::clone(&storage.written_paths);
        let file_io = FileIOBuilder::new(Arc::new(storage)).build();
        (table.clone().with_file_io(file_io), written_paths)
    }

    /// How many of the reads at `read_paths` were of the manifest list of the
    /// current snapshot of `table`.
    fn count_manifest_list_reads(read_paths: &Mutex<Vec<String>>, table: &Table) -> usize {
        let manifest_list = table.metadata().current_snapshot().unwrap().manifest_list();
        let read_paths = read_paths.lock().unwrap();
        read_paths
            .iter()
            .filter(|path| path.as_str() == manifest_list)
            .count()
    }

    #[tokio::test]
    async fn test_rewrite_files_given_its_manifest_list_reads_none() {
        let catalog = new_memory_catalog().await;
        let table = make_v2_minimal_table_in_catalog(&catalog).await;
        let f1 = make_data_file(&table, "test/1.parquet", 10, 100);
        let f2 = make_data_file(&table, "test/2.parquet", 10, 100);
        let table = append_files(&catalog, &table, vec![f1.clone()]).await;
        let manifests = load_current_manifests(&table).await;
        let (table, read_paths) = record_reads(&table);

        let tx = Transaction::new(&table);
        let action = tx
            .rewrite_files()
            .with_starting_manifest_list(manifests)
            .delete_file(f1)
            .add_file(f2);
        let committed = action.apply(tx).unwrap().commit(&catalog).await.unwrap();

        assert_eq!(count_manifest_list_reads(&read_paths, &table), 0);
        let entries = load_current_entries(&committed).await;
        assert_eq!(collect_live_paths(&entries), ["test/2.parquet"]);
    }

    #[tokio::test]
    async fn test_rewrite_files_given_the_manifest_list_of_an_earlier_snapshot_commits_on_the_current_one()
     {
        let catalog = new_memory_catalog().await;
        let table = make_v2_minimal_table_in_catalog(&catalog).await;
        let f1 = make_data_file(&table, "test/1.parquet", 10, 100);
        let f2 = make_data_file(&table, "test/2.parquet", 10, 100);
        let f3 = make_data_file(&table, "test/3.parquet", 10, 100);
        let table = append_files(&catalog, &table, vec![f1.clone()]).await;
        let earlier_manifests = load_current_manifests(&table).await;
        let tx = Transaction::new(&table);
        let action = tx
            .rewrite_files()
            .with_starting_manifest_list(earlier_manifests)
            .delete_file(f1)
            .add_file(f3);
        let tx = action.apply(tx).unwrap();
        append_files(&catalog, &table, vec![f2]).await;

        let committed = tx.commit(&catalog).await.unwrap();

        let entries = load_current_entries(&committed).await;
        let mut live_paths = collect_live_paths(&entries);
        live_paths.sort();
        assert_eq!(live_paths, ["test/2.parquet", "test/3.parquet"]);
    }

    #[tokio::test]
    async fn test_rewrite_files_without_its_manifest_list_reads_it_once() {
        let catalog = new_memory_catalog().await;
        let table = make_v2_minimal_table_in_catalog(&catalog).await;
        let f1 = make_data_file(&table, "test/1.parquet", 10, 100);
        let f2 = make_data_file(&table, "test/2.parquet", 10, 100);
        let table = append_files(&catalog, &table, vec![f1.clone()]).await;
        let (table, read_paths) = record_reads(&table);

        let tx = Transaction::new(&table);
        let action = tx
            .rewrite_files()
            .with_check_duplicate(false)
            .delete_file(f1)
            .add_file(f2);
        action.apply(tx).unwrap().commit(&catalog).await.unwrap();

        assert_eq!(count_manifest_list_reads(&read_paths, &table), 1);
    }

    #[tokio::test]
    async fn test_rewrite_files_checking_duplicates_reads_its_manifest_list_once() {
        let catalog = new_memory_catalog().await;
        let table = make_v2_minimal_table_in_catalog(&catalog).await;
        let f1 = make_data_file(&table, "test/1.parquet", 10, 100);
        let f2 = make_data_file(&table, "test/2.parquet", 10, 100);
        let table = append_files(&catalog, &table, vec![f1.clone()]).await;
        let (table, read_paths) = record_reads(&table);

        let tx = Transaction::new(&table);
        let action = tx
            .rewrite_files()
            .with_check_duplicate(true)
            .delete_file(f1)
            .add_file(f2);
        action.apply(tx).unwrap().commit(&catalog).await.unwrap();

        assert_eq!(count_manifest_list_reads(&read_paths, &table), 1);
    }

    #[tokio::test]
    async fn test_rewrite_files_rewrites_every_manifest_that_lists_a_removed_file() {
        let catalog = new_memory_catalog().await;
        let mut table = make_v2_minimal_table_in_catalog(&catalog).await;
        let mut removed_files = Vec::new();
        for manifest_number in 0..3 {
            let kept = make_data_file(&table, &format!("kept/{manifest_number}.parquet"), 10, 100);
            let removed = make_data_file(
                &table,
                &format!("removed/{manifest_number}.parquet"),
                10,
                100,
            );
            table = append_files(&catalog, &table, vec![kept, removed.clone()]).await;
            removed_files.push(removed);
        }
        let manifests_before = load_current_manifests(&table).await;
        let added = make_data_file(&table, "added.parquet", 30, 300);

        let tx = Transaction::new(&table);
        let mut action = tx.rewrite_files().add_file(added);
        for removed in removed_files {
            action = action.delete_file(removed);
        }
        let table = action.apply(tx).unwrap().commit(&catalog).await.unwrap();

        let manifests = load_current_manifests(&table).await;
        assert_eq!(manifests.len(), 4);
        assert!(
            manifests_before
                .iter()
                .all(|manifest| !manifests.contains(manifest))
        );
        let entries = load_current_entries(&table).await;
        let mut live_paths = collect_live_paths(&entries);
        live_paths.sort();
        assert_eq!(live_paths, [
            "added.parquet",
            "kept/0.parquet",
            "kept/1.parquet",
            "kept/2.parquet"
        ]);
    }

    #[tokio::test]
    async fn test_rewrite_files_whose_manifest_write_fails_leaves_no_manifest_behind() {
        let catalog = new_memory_catalog().await;
        let mut table = make_v2_minimal_table_in_catalog(&catalog).await;
        let mut removed_files = Vec::new();
        for manifest_number in 0..3 {
            let kept = make_data_file(&table, &format!("kept/{manifest_number}.parquet"), 10, 100);
            let removed = make_data_file(
                &table,
                &format!("removed/{manifest_number}.parquet"),
                10,
                100,
            );
            table = append_files(&catalog, &table, vec![kept, removed.clone()]).await;
            removed_files.push(removed);
        }
        let added = make_data_file(&table, "added.parquet", 30, 300);
        let (table, written_paths) = fail_write(&table, 2);

        let tx = Transaction::new(&table);
        let mut action = tx.rewrite_files().add_file(added);
        for removed in removed_files {
            action = action.delete_file(removed);
        }
        let error = action
            .apply(tx)
            .unwrap()
            .commit(&catalog)
            .await
            .unwrap_err();

        assert_eq!(error.kind(), ErrorKind::Unexpected);
        let written_paths = written_paths.lock().unwrap().clone();
        assert_eq!(written_paths.len(), 3);
        for path in written_paths {
            assert!(!table.file_io().exists(&path).await.unwrap());
        }
    }

    /// How many of the reads at `read_paths` were of the manifest
    /// `manifest_file` lists.
    fn count_manifest_reads(
        read_paths: &Mutex<Vec<String>>,
        manifest_file: &ManifestFile,
    ) -> usize {
        let read_paths = read_paths.lock().unwrap();
        read_paths
            .iter()
            .filter(|path| **path == manifest_file.manifest_path)
            .count()
    }

    #[tokio::test]
    async fn test_rewrite_files_reads_no_manifest_this_process_wrote() {
        let catalog = new_memory_catalog().await;
        let table = make_v2_minimal_table_in_catalog(&catalog).await;
        let f1 = make_data_file(&table, "test/1.parquet", 10, 100);
        let f2 = make_data_file(&table, "test/2.parquet", 10, 100);
        let f3 = make_data_file(&table, "test/3.parquet", 10, 100);
        let table = append_files(&catalog, &table, vec![f1.clone(), f2]).await;
        let manifest_file = load_current_manifests(&table).await.remove(0);
        let (table, read_paths) = record_reads(&table);

        let tx = Transaction::new(&table);
        let action = tx
            .rewrite_files()
            .with_check_duplicate(false)
            .delete_file(f1)
            .add_file(f3);
        let committed = action.apply(tx).unwrap().commit(&catalog).await.unwrap();

        assert_eq!(count_manifest_reads(&read_paths, &manifest_file), 0);
        let entries = load_current_entries(&committed).await;
        assert_eq!(collect_live_paths(&entries), [
            "test/2.parquet",
            "test/3.parquet"
        ]);
    }

    #[tokio::test]
    async fn test_rewrite_files_reads_a_manifest_not_held_once_and_holds_it() {
        let catalog = new_memory_catalog().await;
        let table = make_v2_minimal_table_in_catalog(&catalog).await;
        let f1 = make_data_file(&table, "test/1.parquet", 10, 100);
        let f2 = make_data_file(&table, "test/2.parquet", 10, 100);
        let f3 = make_data_file(&table, "test/3.parquet", 10, 100);
        let table = append_files(&catalog, &table, vec![f1.clone(), f2]).await;
        let manifest_file = load_current_manifests(&table).await.remove(0);
        EncodedManifest::forget_under(table.metadata().location());
        let (table, read_paths) = record_reads(&table);

        let tx = Transaction::new(&table);
        let action = tx
            .rewrite_files()
            .with_check_duplicate(false)
            .delete_file(f1)
            .add_file(f3);
        let committed = action.apply(tx).unwrap().commit(&catalog).await.unwrap();

        assert_eq!(count_manifest_reads(&read_paths, &manifest_file), 1);
        assert!(EncodedManifest::find(&manifest_file.manifest_path).is_some());
        let entries = load_current_entries(&committed).await;
        assert_eq!(collect_live_paths(&entries), [
            "test/2.parquet",
            "test/3.parquet"
        ]);
    }

    /// A data file of `table` at `path` that states every statistic a
    /// manifest records of a file.
    fn make_data_file_with_statistics(table: &Table, path: &str) -> DataFile {
        DataFileBuilder::default()
            .content(DataContentType::Data)
            .file_path(path.to_string())
            .file_format(DataFileFormat::Parquet)
            .file_size_in_bytes(100)
            .record_count(10)
            .partition(Struct::from_iter([Some(Literal::long(1))]))
            .partition_spec_id(table.metadata().default_partition_spec_id())
            .column_sizes(HashMap::from([(1, 11), (2, 22)]))
            .value_counts(HashMap::from([(1, 10), (2, 10)]))
            .null_value_counts(HashMap::from([(1, 0), (2, 3)]))
            .nan_value_counts(HashMap::from([(2, 1)]))
            .lower_bounds(HashMap::from([(1, Datum::long(1)), (2, Datum::long(-5))]))
            .upper_bounds(HashMap::from([(1, Datum::long(1)), (2, Datum::long(500))]))
            .key_metadata(Some(vec![1, 2, 3]))
            .split_offsets(Some(vec![4, 1024]))
            .sort_order_id(1)
            .build()
            .unwrap()
    }

    /// Remove one file from a manifest of a table with row lineage that also
    /// lists a file stating every statistic, and return that file's entry as
    /// the manifest listed it and as the manifest that took its place does.
    /// With `is_manifest_held` the rewrite takes the manifest's entries from
    /// the manifests held, and reads them from its file otherwise.
    async fn rewrite_manifest_keeping_a_file_with_statistics(
        is_manifest_held: bool,
    ) -> (ManifestEntryRef, ManifestEntryRef) {
        let catalog = new_memory_catalog().await;
        let table = make_v3_minimal_table_in_catalog(&catalog).await;
        let kept = make_data_file_with_statistics(&table, "test/kept.parquet");
        let removed = make_data_file(&table, "test/removed.parquet", 20, 100);
        let added = make_data_file(&table, "test/added.parquet", 20, 100);
        let table = append_files(&catalog, &table, vec![kept, removed.clone()]).await;
        let entries_before = load_current_entries(&table).await;
        if !is_manifest_held {
            EncodedManifest::forget_under(table.metadata().location());
        }

        let tx = Transaction::new(&table);
        let action = tx.rewrite_files().delete_file(removed).add_file(added);
        let table = action.apply(tx).unwrap().commit(&catalog).await.unwrap();

        let entries = load_current_entries(&table).await;
        (
            find_entry_by_path(&entries_before, "test/kept.parquet").clone(),
            find_entry_by_path(&entries, "test/kept.parquet").clone(),
        )
    }

    #[tokio::test]
    async fn test_rewrite_files_carries_a_kept_file_of_a_held_manifest_with_every_field() {
        let (before, after) = rewrite_manifest_keeping_a_file_with_statistics(true).await;

        assert_eq!(after.status(), ManifestStatus::Existing);
        assert_eq!(after.data_file(), before.data_file());
        assert_eq!(after.snapshot_id(), before.snapshot_id());
        assert_eq!(after.sequence_number(), before.sequence_number());
        assert_eq!(after.file_sequence_number, before.file_sequence_number);
    }

    #[tokio::test]
    async fn test_rewrite_files_carries_a_kept_file_of_a_manifest_not_held_with_every_field() {
        let (before, after) = rewrite_manifest_keeping_a_file_with_statistics(false).await;

        assert_eq!(after.status(), ManifestStatus::Existing);
        assert_eq!(after.data_file(), before.data_file());
        assert_eq!(after.snapshot_id(), before.snapshot_id());
        assert_eq!(after.sequence_number(), before.sequence_number());
        assert_eq!(after.file_sequence_number, before.file_sequence_number);
    }

    #[tokio::test]
    async fn test_append_merging_manifests_this_process_wrote_reads_none() {
        let catalog = new_memory_catalog().await;
        let table = make_v2_minimal_table_in_catalog(&catalog).await;
        let min_count_to_merge = TableProperties::PROPERTY_COMMIT_MANIFEST_MIN_COUNT_TO_MERGE;
        let table = set_table_properties(&catalog, &table, &[(min_count_to_merge, "2")]).await;
        let f1 = make_data_file(&table, "test/1.parquet", 10, 100);
        let f2 = make_data_file(&table, "test/2.parquet", 10, 100);
        let f3 = make_data_file(&table, "test/3.parquet", 10, 100);
        let table = append_files(&catalog, &table, vec![f1]).await;
        let table = append_files(&catalog, &table, vec![f2]).await;
        let manifests_before = load_current_manifests(&table).await;
        let (table, read_paths) = record_reads(&table);

        let tx = Transaction::new(&table);
        let action = tx
            .fast_append()
            .with_check_duplicate(false)
            .with_manifest_merge(true)
            .add_data_files(vec![f3]);
        let committed = action.apply(tx).unwrap().commit(&catalog).await.unwrap();

        for manifest_file in &manifests_before {
            assert_eq!(count_manifest_reads(&read_paths, manifest_file), 0);
        }
        assert_eq!(load_current_manifests(&committed).await.len(), 1);
        let entries = load_current_entries(&committed).await;
        assert_eq!(collect_live_paths(&entries), [
            "test/1.parquet",
            "test/2.parquet",
            "test/3.parquet"
        ]);
    }

    #[tokio::test]
    async fn test_rewrite_files_reads_a_manifest_held_as_another_format_version_lays_it_out() {
        let catalog = new_memory_catalog().await;
        let table = make_v1_minimal_table_in_catalog(&catalog).await;
        let f1 = make_data_file(&table, "test/1.parquet", 10, 100);
        let f2 = make_data_file(&table, "test/2.parquet", 10, 100);
        let f3 = make_data_file(&table, "test/3.parquet", 10, 100);
        let table = append_files(&catalog, &table, vec![f1.clone(), f2]).await;
        let manifest_file = load_current_manifests(&table).await.remove(0);
        let tx = Transaction::new(&table);
        let upgrade = tx
            .upgrade_table_version()
            .set_format_version(FormatVersion::V2);
        let table = upgrade.apply(tx).unwrap().commit(&catalog).await.unwrap();
        let (table, read_paths) = record_reads(&table);

        let tx = Transaction::new(&table);
        let action = tx
            .rewrite_files()
            .with_check_duplicate(false)
            .delete_file(f1)
            .add_file(f3);
        let committed = action.apply(tx).unwrap().commit(&catalog).await.unwrap();

        assert_eq!(count_manifest_reads(&read_paths, &manifest_file), 1);
        let entries = load_current_entries(&committed).await;
        assert_eq!(collect_live_paths(&entries), [
            "test/2.parquet",
            "test/3.parquet"
        ]);
    }

    #[tokio::test]
    async fn test_rewrite_files_holds_no_manifest_whose_write_failed() {
        let catalog = new_memory_catalog().await;
        let table = make_v2_minimal_table_in_catalog(&catalog).await;
        let f1 = make_data_file(&table, "test/1.parquet", 10, 100);
        let f2 = make_data_file(&table, "test/2.parquet", 10, 100);
        let table = append_files(&catalog, &table, vec![f1.clone()]).await;
        let (table, written_paths) = fail_write(&table, 1);

        let tx = Transaction::new(&table);
        let action = tx.rewrite_files().delete_file(f1).add_file(f2);
        let outcome = action.apply(tx).unwrap().commit(&catalog).await;

        assert!(outcome.is_err());
        let failed_path = written_paths.lock().unwrap()[0].clone();
        assert!(EncodedManifest::find(&failed_path).is_none());
    }
}
