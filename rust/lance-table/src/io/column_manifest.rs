// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Reading and writing column-group manifest objects (unstable).
//!
//! A group manifest is a standalone file with the same trailer framing as a
//! root manifest (length-prefixed protobuf + position + version + magic). The
//! object path is derived from the encoded content, so writing the same group
//! twice is idempotent and an unchanged group keeps its path across versions.

use byteorder::{ByteOrder, LittleEndian};
use object_store::path::Path;
use prost::Message;

use lance_core::{Error, Result};
use lance_io::object_store::ObjectStore;
use lance_io::traits::{WriteExt, Writer};
use lance_io::utils::read_message;

use crate::format::column_manifest::{COLUMN_MANIFESTS_DIR, ColumnManifest};
use crate::format::{MAGIC, MAJOR_VERSION, MINOR_VERSION, pb};

/// Resolve a dataset-root-relative group manifest path against `base`.
///
/// `object_store::path::Path::join` takes one path part, so joining a
/// slash-separated string would percent-encode the separators. Append the
/// parsed parts instead.
pub fn resolve_column_manifest_path(base: &Path, relative: &str) -> Path {
    let mut path = base.clone();
    path.extend(Path::from(relative).parts());
    path
}

/// Path of a group manifest relative to the dataset root, derived from the
/// content so unchanged groups are stable and retries are idempotent.
pub fn column_manifest_path(manifest: &ColumnManifest) -> Result<Path> {
    let proto: pb::ColumnManifest = manifest.into();
    let hash = blake3::hash(&proto.encode_to_vec()).to_hex().to_string();
    Ok(Path::from(format!(
        "{}/{}/{}.manifest",
        COLUMN_MANIFESTS_DIR,
        &hash[..2],
        hash
    )))
}

/// Write a group manifest under `base` and return its dataset-root-relative
/// path and object size.
pub async fn write_column_manifest(
    object_store: &ObjectStore,
    base: &Path,
    manifest: &ColumnManifest,
) -> Result<(Path, u64)> {
    manifest.validate()?;
    let path = column_manifest_path(manifest)?;
    let full_path = resolve_column_manifest_path(base, path.as_ref());
    let proto: pb::ColumnManifest = manifest.into();

    let mut writer = lance_io::object_writer::ObjectWriter::new(object_store, &full_path).await?;
    let pos = writer.write_protobuf(&proto).await?;
    writer
        .write_magics(pos, MAJOR_VERSION, MINOR_VERSION, MAGIC)
        .await?;
    let result = Writer::shutdown(&mut writer).await?;
    Ok((path, result.size as u64))
}

/// Read a group manifest and verify that its content still hashes to the path
/// the root references.
///
/// Group objects are content-addressed, so a path that does not match the
/// decoded content means the object was replaced or the ref was tampered with.
pub async fn read_column_manifest_checked(
    object_store: &ObjectStore,
    full_path: &Path,
    relative_path: &str,
    known_size: Option<u64>,
) -> Result<ColumnManifest> {
    let manifest = read_column_manifest(object_store, full_path, known_size).await?;
    let expected = column_manifest_path(&manifest)?;
    if expected.as_ref() != relative_path {
        return Err(Error::invalid_input(format!(
            "column-group manifest at '{relative_path}' hashes to '{expected}'"
        )));
    }
    Ok(manifest)
}

/// Read a group manifest. `known_size` comes from the root reference and
/// avoids a HEAD request; when absent the size is looked up.
pub async fn read_column_manifest(
    object_store: &ObjectStore,
    path: &Path,
    known_size: Option<u64>,
) -> Result<ColumnManifest> {
    use object_store::ObjectStoreExt;

    let file_size = match known_size {
        Some(size) => size,
        None => object_store.inner.head(path).await?.size,
    };
    if file_size < 16 {
        return Err(Error::corrupt_file(
            path.clone(),
            "column manifest file is smaller than the trailer".to_string(),
        ));
    }

    // Trailer: [position: i64][major: i16][minor: i16][magic: 4].
    let trailer = object_store
        .inner
        .get_range(path, file_size - 16..file_size)
        .await?;
    if !trailer.ends_with(MAGIC) {
        return Err(Error::corrupt_file(
            path.clone(),
            "column manifest magic number does not match".to_string(),
        ));
    }
    let manifest_pos = LittleEndian::read_i64(&trailer[..8]) as usize;

    let reader = object_store
        .open_with_size(path, file_size as usize)
        .await?;
    let proto: pb::ColumnManifest = read_message(reader.as_ref(), manifest_pos).await?;
    ColumnManifest::try_from(proto)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::format::DataFile;
    use crate::format::column_manifest::ColumnFragmentData;
    use lance_file::version::ConcreteFileVersion;

    fn sample() -> ColumnManifest {
        ColumnManifest {
            group_id: 0,
            field_ids: vec![0],
            fragments: vec![ColumnFragmentData {
                fragment_id: 0,
                files: vec![DataFile::new(
                    "data/a.lance".to_string(),
                    vec![0],
                    vec![0],
                    ConcreteFileVersion::V2_1,
                    None,
                    None,
                )],
            }],
            fields: Vec::new(),
            indices: Vec::new(),
        }
    }

    #[tokio::test]
    async fn roundtrip_and_idempotent_path() {
        let store = ObjectStore::memory();
        let base = Path::from("");
        let manifest = sample();
        let expected = column_manifest_path(&manifest).unwrap();
        let (path, size) = write_column_manifest(&store, &base, &manifest)
            .await
            .unwrap();
        assert_eq!(path, expected);
        assert!(size > 0);
        // Writing the same content lands on the same object.
        let (path_again, _) = write_column_manifest(&store, &base, &manifest)
            .await
            .unwrap();
        assert_eq!(path, path_again);
        let full = resolve_column_manifest_path(&base, path.as_ref());
        let back = read_column_manifest(&store, &full, Some(size))
            .await
            .unwrap();
        assert_eq!(back, manifest);
    }

    #[tokio::test]
    async fn resolves_a_nested_base_without_encoding_separators() {
        let store = ObjectStore::memory();
        let base = Path::from("datasets/wide");
        let manifest = sample();
        let (path, size) = write_column_manifest(&store, &base, &manifest)
            .await
            .unwrap();
        let full = resolve_column_manifest_path(&base, path.as_ref());
        assert!(
            !full.as_ref().contains("%2F"),
            "group path separators must not be percent-encoded: {full}"
        );
        assert!(
            full.as_ref()
                .starts_with("datasets/wide/_column_manifests/")
        );
        assert_eq!(full.parts().count(), 5);
        let back = read_column_manifest(&store, &full, Some(size))
            .await
            .unwrap();
        assert_eq!(back, manifest);
    }

    #[tokio::test]
    async fn rejects_content_that_does_not_match_its_path() {
        let store = ObjectStore::memory();
        let base = Path::from("");
        let manifest = sample();
        let (path, size) = write_column_manifest(&store, &base, &manifest)
            .await
            .unwrap();
        let full = resolve_column_manifest_path(&base, path.as_ref());
        let err = read_column_manifest_checked(
            &store,
            &full,
            "_column_manifests/00/not-the-hash.manifest",
            Some(size),
        )
        .await
        .unwrap_err();
        assert!(err.to_string().contains("hashes to"), "{err}");
    }

    #[tokio::test]
    async fn rejects_garbage() {
        let store = ObjectStore::memory();
        let path = Path::from("not_a_group_manifest");
        use object_store::ObjectStoreExt;
        store
            .inner
            .put(&path, object_store::PutPayload::from_static(&[0u8; 32]))
            .await
            .unwrap();
        assert!(read_column_manifest(&store, &path, None).await.is_err());
    }
}
