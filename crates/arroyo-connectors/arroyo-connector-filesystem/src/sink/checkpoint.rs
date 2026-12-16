use crate::sink::iceberg::metadata::IcebergFileMetadata;
use arroyo_rpc::SerializableBytes;
use arroyo_rpc::errors::StateError;
use arroyo_state::tables::MigratableState;
use arroyo_state::tables::global_keyed_map::BlobRef;
use bincode::{Decode, Encode};
use std::fmt::Debug;

/// A subtask's recovery state, stored in the "r" table (state version 2).
#[derive(Debug, Clone, Encode, Decode, PartialEq, Eq)]
pub struct FilesCheckpointV3 {
    pub open_files: Vec<InProgressFile<FileData>>,
    pub file_index: usize,
    pub delta_version: i64,
}

/// The previous version of [`FilesCheckpointV3`] (state version 1), which always stored file data
/// inline.
#[derive(Debug, Clone, Encode, Decode, PartialEq, Eq)]
pub struct FilesCheckpointV2 {
    pub open_files: Vec<InProgressFile<SerializableBytes>>,
    pub file_index: usize,
    pub delta_version: i64,
}

impl MigratableState for FilesCheckpointV3 {
    const VERSION: u32 = 2;
    type PreviousVersion = FilesCheckpointV2;

    fn migrate(previous: FilesCheckpointV2) -> Result<Self, StateError> {
        Ok(Self {
            open_files: previous
                .open_files
                .into_iter()
                .map(|f| f.map_data(FileData::Inline))
                .collect(),
            file_index: previous.file_index,
            delta_version: previous.delta_version,
        })
    }
}

/// Where the data for an in-progress file (the bytes needed to finish it) is stored
#[derive(Debug, Clone, Encode, Decode, PartialEq, Eq)]
pub enum FileData {
    /// In the checkpoint value itself, as one buffer
    Inline(SerializableBytes),
    /// Out of band, as ranges of blob objects. The file's data is the concatenation of `stream`
    /// and then `trailer`.
    Segments {
        /// The writer's buffered data, which only grows (at the end) or shrinks (from the front,
        /// as parts are uploaded) between checkpoints; it may span several ranges
        stream: Vec<BlobRef>,
        /// Bytes that complete the file after the stream and are rewritten at every checkpoint,
        /// like the parquet footer
        trailer: Option<BlobRef>,
    },
}

impl FileData {
    /// The blob ranges this data refers to, in the order their contents are concatenated
    pub fn blob_refs(&self) -> impl Iterator<Item = &BlobRef> {
        let (stream, trailer): (&[BlobRef], _) = match self {
            FileData::Inline(_) => (&[], None),
            FileData::Segments { stream, trailer } => (stream, trailer.as_ref()),
        };
        stream.iter().chain(trailer)
    }
}

/// A file that was being written at a checkpoint, and the data `D` (which holds or refers to the
/// bytes that haven't yet been uploaded) needed to finish it on recovery.
#[derive(Debug, Clone, Encode, Decode, PartialEq, Eq)]
pub struct InProgressFile<D> {
    pub path: String,
    pub total_size: usize,
    pub data: D,
    pub metadata: Option<IcebergFileMetadata>,
    pub state: InProgressFileState,
}

impl<D> InProgressFile<D> {
    pub fn map_data<E>(self, f: impl FnOnce(D) -> E) -> InProgressFile<E> {
        InProgressFile {
            path: self.path,
            total_size: self.total_size,
            data: f(self.data),
            metadata: self.metadata,
            state: self.state,
        }
    }
}

#[derive(Debug, Clone, Encode, Decode, PartialEq, Eq)]
pub enum InProgressFileState {
    New,
    MultipartStarted {
        multipart_id: String,
        parts: Vec<String>,
    },
    SingleFileToFinish,
}

#[derive(Debug, Clone, Encode, Decode, PartialEq, Eq)]
pub enum FileToCommitType {
    Multipart {
        multipart_id: String,
        parts: Vec<String>,
        total_size: usize,
    },
    Single {
        total_size: usize,
    },
}

#[derive(Debug, Clone, Encode, Decode, PartialEq, Eq)]
pub struct FileToCommit {
    pub path: String,
    pub typ: FileToCommitType,
    pub iceberg_metadata: Option<IcebergFileMetadata>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use bincode::config::standard;
    use bytes::Bytes;
    use std::collections::HashMap;

    /// `InProgressFile` and `FilesCheckpointV2` as they were defined when state version 1 was
    /// written, before `InProgressFile` became generic over its data
    #[derive(Encode)]
    struct InProgressFileV1 {
        path: String,
        total_size: usize,
        data: SerializableBytes,
        metadata: Option<IcebergFileMetadata>,
        state: InProgressFileState,
    }

    #[derive(Encode)]
    struct FilesCheckpointV1 {
        open_files: Vec<InProgressFileV1>,
        file_index: usize,
        delta_version: i64,
    }

    #[test]
    fn migrates_version_1_state() {
        let metadata = IcebergFileMetadata {
            row_count: 5,
            split_offsets: vec![4],
            columns: HashMap::new(),
        };
        let v1 = FilesCheckpointV1 {
            open_files: vec![
                InProgressFileV1 {
                    path: "a".to_string(),
                    total_size: 10,
                    data: SerializableBytes(Bytes::from_static(b"abc")),
                    metadata: Some(metadata.clone()),
                    state: InProgressFileState::MultipartStarted {
                        multipart_id: "m".to_string(),
                        parts: vec!["p1".to_string()],
                    },
                },
                InProgressFileV1 {
                    path: "b".to_string(),
                    total_size: 0,
                    data: SerializableBytes(Bytes::new()),
                    metadata: None,
                    state: InProgressFileState::SingleFileToFinish,
                },
            ],
            file_index: 7,
            delta_version: 3,
        };

        let encoded = bincode::encode_to_vec(&v1, standard()).unwrap();
        let (decoded, read): (FilesCheckpointV2, _) =
            bincode::decode_from_slice(&encoded, standard()).unwrap();
        assert_eq!(read, encoded.len());

        assert_eq!(
            FilesCheckpointV3::migrate(decoded).unwrap(),
            FilesCheckpointV3 {
                open_files: vec![
                    InProgressFile {
                        path: "a".to_string(),
                        total_size: 10,
                        data: FileData::Inline(SerializableBytes(Bytes::from_static(b"abc"))),
                        metadata: Some(metadata),
                        state: InProgressFileState::MultipartStarted {
                            multipart_id: "m".to_string(),
                            parts: vec!["p1".to_string()],
                        },
                    },
                    InProgressFile {
                        path: "b".to_string(),
                        total_size: 0,
                        data: FileData::Inline(SerializableBytes(Bytes::new())),
                        metadata: None,
                        state: InProgressFileState::SingleFileToFinish,
                    },
                ],
                file_index: 7,
                delta_version: 3,
            }
        );
    }
}
