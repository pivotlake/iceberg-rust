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

//! Manifest entries kept as the bytes a manifest stores them in.
//!
//! A commit that removes files, or merges manifests, writes most entries of
//! the manifests it touches again as they were. Decoding every such entry
//! into a [`ManifestEntry`] and encoding it again costs far more than the
//! entry's bytes do to copy, so an entry is encoded once, when its file is
//! first written to a manifest or first read from one, and from then on
//! carried as an [`EncodedEntry`]: the few fields a commit changes or looks
//! at, beside the bytes of everything else. An [`EntryCodec`] encodes the
//! entries of the manifests of one layout, and writes them.

use std::sync::Arc;

use apache_avro::schema::Schema as AvroSchema;
use apache_avro::{from_avro_datum, from_value, to_avro_datum, to_value};
use bytes::Bytes;

use super::_serde::{ManifestEntryV1, ManifestEntryV2};
use super::{
    DataContentType, ManifestEntry, ManifestMetadata, ManifestStatus, manifest_schema_v1,
    manifest_schema_v2,
};
use crate::error::Result;
use crate::spec::{
    FormatVersion, ManifestContentType, ManifestFile, SchemaRef, Struct, StructType, Type,
};
use crate::table::Table;
use crate::{Error, ErrorKind};

/// One entry of a manifest: what a commit reads of it or changes in it, and
/// the bytes of the rest of its data file.
///
/// The bytes are those of the layout the entry was encoded for
/// ([`EntryCodec`]); an entry is only ever written by a codec of that layout.
#[derive(Clone, Debug)]
pub struct EncodedEntry {
    pub(crate) status: ManifestStatus,
    pub(crate) snapshot_id: Option<i64>,
    pub(crate) sequence_number: Option<i64>,
    pub(crate) file_sequence_number: Option<i64>,
    /// The `first_row_id` the data file states. It changes when a file is
    /// carried from the manifest that added it, where it is inherited, so it
    /// is kept out of the bytes.
    pub(crate) first_row_id: Option<i64>,
    content: DataContentType,
    file_path: Arc<str>,
    record_count: u64,
    partition: Arc<Struct>,
    /// The data file's fields before `first_row_id`: all of them, in a
    /// layout that has no `first_row_id`.
    head: Bytes,
    /// The data file's fields after `first_row_id`.
    tail: Bytes,
}

impl EncodedEntry {
    /// Whether the file is live in the manifest's snapshot.
    pub fn is_alive(&self) -> bool {
        matches!(
            self.status,
            ManifestStatus::Added | ManifestStatus::Existing
        )
    }

    /// The entry's status.
    pub fn status(&self) -> ManifestStatus {
        self.status
    }

    /// The snapshot that added the file, or removed it for a deleted entry.
    pub fn snapshot_id(&self) -> Option<i64> {
        self.snapshot_id
    }

    /// The file's data sequence number.
    pub fn sequence_number(&self) -> Option<i64> {
        self.sequence_number
    }

    /// The sequence number of the commit that added the file.
    pub fn file_sequence_number(&self) -> Option<i64> {
        self.file_sequence_number
    }

    /// The id of the file's first row.
    pub fn first_row_id(&self) -> Option<i64> {
        self.first_row_id
    }

    /// The file's full path.
    pub fn file_path(&self) -> &str {
        &self.file_path
    }

    /// How many rows the file holds.
    pub fn record_count(&self) -> u64 {
        self.record_count
    }

    /// The file's partition tuple.
    pub fn partition(&self) -> &Struct {
        &self.partition
    }

    /// What kind of file the entry lists.
    pub fn content_type(&self) -> DataContentType {
        self.content
    }
}

/// What the bytes of an [`EncodedEntry`] depend on: whether the manifest is
/// of format version 1, whose entries and data files have other fields, and
/// the type of the partition tuple.
#[derive(Clone, Debug, PartialEq, Eq)]
struct EntryLayout {
    is_v1: bool,
    partition_type: StructType,
}

/// Encodes the entries of the manifests of one layout, and decodes them.
#[derive(Debug)]
pub struct EntryCodec {
    layout: EntryLayout,
    avro_schema: AvroSchema,
    partition_struct_type: Type,
    partition_spec_id: i32,
    schema: SchemaRef,
}

impl EntryCodec {
    /// The codec of a manifest with the metadata `metadata`.
    pub(crate) fn new(metadata: &ManifestMetadata) -> Result<Self> {
        let partition_type = metadata.partition_spec.partition_type(&metadata.schema)?;
        let is_v1 = metadata.format_version == FormatVersion::V1;
        let avro_schema = if is_v1 {
            manifest_schema_v1(&partition_type)?
        } else {
            manifest_schema_v2(&partition_type)?
        };
        Ok(Self {
            partition_struct_type: Type::Struct(partition_type.clone()),
            layout: EntryLayout {
                is_v1,
                partition_type,
            },
            avro_schema,
            partition_spec_id: metadata.partition_spec.spec_id(),
            schema: metadata.schema.clone(),
        })
    }

    /// The codec of the data manifests `table` writes now under its
    /// partition spec `partition_spec_id`; `None` when the table has no such
    /// spec, or the spec no longer binds to the table's schema.
    pub(crate) fn of_table(table: &Table, partition_spec_id: i32) -> Option<Self> {
        let metadata = table.metadata();
        let partition_spec = metadata.partition_spec_by_id(partition_spec_id)?;
        let schema = metadata.current_schema();
        Self::new(&ManifestMetadata {
            schema: schema.clone(),
            schema_id: schema.schema_id(),
            partition_spec: partition_spec.as_ref().clone(),
            format_version: metadata.format_version(),
            content: ManifestContentType::Data,
        })
        .ok()
    }

    /// The Avro schema of the entries.
    pub(crate) fn avro_schema(&self) -> &AvroSchema {
        &self.avro_schema
    }

    /// The type of the entries' partition tuples.
    pub(crate) fn partition_type(&self) -> &StructType {
        &self.layout.partition_type
    }

    /// Whether `other` encodes an entry to the same bytes.
    pub(crate) fn has_layout_of(&self, other: &EntryCodec) -> bool {
        self.layout == other.layout
    }

    /// Encode `entry`. This is the one place an entry goes through Avro's
    /// value model; what it returns is written, and written again, as bytes.
    pub(crate) fn encode(&self, entry: ManifestEntry) -> Result<EncodedEntry> {
        let ManifestEntry {
            status,
            snapshot_id,
            sequence_number,
            file_sequence_number,
            mut data_file,
        } = entry;
        let content = data_file.content;
        let file_path: Arc<str> = Arc::from(data_file.file_path.as_str());
        let record_count = data_file.record_count;
        let partition = Arc::new(data_file.partition.clone());
        let malformed = || {
            Error::new(
                ErrorKind::Unexpected,
                "A manifest entry was not encoded the way its schema lays it out",
            )
        };

        if self.layout.is_v1 {
            let plain = ManifestEntry {
                status,
                snapshot_id: Some(0),
                sequence_number: None,
                file_sequence_number: None,
                data_file,
            };
            let value = to_value(ManifestEntryV1::try_from(
                plain,
                &self.partition_struct_type,
            )?)?
            .resolve(&self.avro_schema)?;
            let datum = Bytes::from(to_avro_datum(&self.avro_schema, value)?);
            // The status, and the snapshot id 0.
            if datum.len() < 2 || datum[0] != (status as u8) << 1 || datum[1] != 0 {
                return Err(malformed());
            }
            return Ok(EncodedEntry {
                status,
                snapshot_id,
                sequence_number,
                file_sequence_number,
                first_row_id: None,
                content,
                file_path,
                record_count,
                partition,
                head: datum.slice(2..),
                tail: Bytes::new(),
            });
        }

        let first_row_id = data_file.first_row_id.take();
        let mut tail = Vec::new();
        write_optional_string(&mut tail, data_file.referenced_data_file.as_deref());
        write_optional_long(&mut tail, data_file.content_offset);
        write_optional_long(&mut tail, data_file.content_size_in_bytes);
        let plain = ManifestEntry {
            status,
            snapshot_id: None,
            sequence_number: None,
            file_sequence_number: None,
            data_file,
        };
        let value = to_value(ManifestEntryV2::try_from(
            plain,
            &self.partition_struct_type,
        )?)?
        .resolve(&self.avro_schema)?;
        let datum = Bytes::from(to_avro_datum(&self.avro_schema, value)?);
        // The status and three ids left out come first; the `first_row_id`
        // left out and the fields after it come last.
        const PREFIX_BYTES: usize = 4;
        let head_end = datum
            .len()
            .checked_sub(1 + tail.len())
            .filter(|head_end| *head_end >= PREFIX_BYTES)
            .ok_or_else(malformed)?;
        let is_laid_out = datum[..PREFIX_BYTES] == [(status as u8) << 1, 0, 0, 0]
            && datum[head_end] == 0
            && datum[head_end + 1..] == tail[..];
        if !is_laid_out {
            return Err(malformed());
        }
        Ok(EncodedEntry {
            status,
            snapshot_id,
            sequence_number,
            file_sequence_number,
            first_row_id,
            content,
            file_path,
            record_count,
            partition,
            head: datum.slice(PREFIX_BYTES..head_end),
            tail: Bytes::from(tail),
        })
    }

    /// Append the bytes a manifest holds `entry` as to `out`.
    pub(crate) fn write_entry(&self, entry: &EncodedEntry, out: &mut Vec<u8>) {
        write_long(out, entry.status as i64);
        if self.layout.is_v1 {
            write_long(out, entry.snapshot_id.unwrap_or_default());
            out.extend_from_slice(&entry.head);
            return;
        }
        write_optional_long(out, entry.snapshot_id);
        write_optional_long(out, entry.sequence_number);
        write_optional_long(out, entry.file_sequence_number);
        out.extend_from_slice(&entry.head);
        write_optional_long(out, entry.first_row_id);
        out.extend_from_slice(&entry.tail);
    }

    /// The entries of the manifest `manifest_file` lists in `table`, read
    /// from its file and encoded in this codec's layout, inheriting what a
    /// read has them inherit; with `is_uncommitted`, as a read gives them
    /// while the commit that wrote the manifest is in progress.
    pub(crate) async fn load_entries(
        &self,
        table: &Table,
        manifest_file: &ManifestFile,
        is_uncommitted: bool,
    ) -> Result<Vec<EncodedEntry>> {
        let reader = table.manifest_reader();
        let manifest = if is_uncommitted {
            reader.read_uncommitted(manifest_file).await?
        } else {
            reader.read(manifest_file).await?
        };
        let (entries, _) = manifest.into_parts();
        entries
            .into_iter()
            .map(|entry| self.encode(Arc::unwrap_or_clone(entry)))
            .collect()
    }

    /// Decode `entry`, which a codec of this layout encoded.
    pub fn decode(&self, entry: &EncodedEntry) -> Result<ManifestEntry> {
        let mut datum = Vec::with_capacity(entry.head.len() + entry.tail.len() + 48);
        self.write_entry(entry, &mut datum);
        let value = from_avro_datum(&self.avro_schema, &mut datum.as_slice(), None)?;
        if self.layout.is_v1 {
            let mut decoded = from_value::<ManifestEntryV1>(&value)?.try_into(
                self.partition_spec_id,
                &self.partition_struct_type,
                &self.schema,
            )?;
            decoded.snapshot_id = entry.snapshot_id;
            decoded.sequence_number = entry.sequence_number;
            decoded.file_sequence_number = entry.file_sequence_number;
            return Ok(decoded);
        }
        from_value::<ManifestEntryV2>(&value)?.try_into(
            self.partition_spec_id,
            &self.partition_struct_type,
            &self.schema,
        )
    }
}

/// Append `value` to `out` as Avro writes an `int` or a `long`.
pub(crate) fn write_long(out: &mut Vec<u8>, value: i64) {
    let mut zigzag = ((value << 1) ^ (value >> 63)) as u64;
    while zigzag >= 0x80 {
        out.push((zigzag as u8 & 0x7F) | 0x80);
        zigzag >>= 7;
    }
    out.push(zigzag as u8);
}

/// Append `value` to `out` as Avro writes a union of `null` and `long`.
fn write_optional_long(out: &mut Vec<u8>, value: Option<i64>) {
    match value {
        None => out.push(0),
        Some(value) => {
            out.push(2);
            write_long(out, value);
        }
    }
}

/// Append `value` to `out` as Avro writes a union of `null` and `string`.
fn write_optional_string(out: &mut Vec<u8>, value: Option<&str>) {
    match value {
        None => out.push(0),
        Some(value) => {
            out.push(2);
            write_long(out, value.len() as i64);
            out.extend_from_slice(value.as_bytes());
        }
    }
}
