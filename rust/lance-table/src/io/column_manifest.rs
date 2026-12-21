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
use prost::encoding::{WireType, decode_varint, encode_key, encode_varint};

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

// Field numbers of the map-bearing messages reachable from ColumnManifest.
// If a map field is added to one of these messages, it must be added here or
// the content address will depend on HashMap iteration order again.
const COLUMN_MANIFEST_FIELDS_TAG: u32 = 4;
const COLUMN_MANIFEST_INDICES_TAG: u32 = 5;
const FILE_FIELD_METADATA_TAG: u32 = 10;
const INDEX_METADATA_TAG: u32 = 13;
const INDEX_LOCAL_FRAGMENT_ALIASES_TAG: u32 = 14;
const FILE_FIELD_MAP_TAGS: &[u32] = &[FILE_FIELD_METADATA_TAG];
const INDEX_MAP_TAGS: &[u32] = &[INDEX_METADATA_TAG, INDEX_LOCAL_FRAGMENT_ALIASES_TAG];

struct ProtoField<'a> {
    tag: u32,
    wire_type: WireType,
    raw: &'a [u8],
    payload: &'a [u8],
}

fn invalid_group_manifest_wire(message: impl Into<String>) -> Error {
    Error::internal(format!(
        "invalid column-group manifest protobuf: {}",
        message.into()
    ))
}

fn split_proto_fields(bytes: &[u8]) -> Result<Vec<ProtoField<'_>>> {
    let mut fields = Vec::new();
    let mut pos = 0;
    while pos < bytes.len() {
        let start = pos;
        let mut key_bytes = &bytes[pos..];
        let key = decode_varint(&mut key_bytes)
            .map_err(|err| invalid_group_manifest_wire(format!("invalid field key: {err}")))?;
        pos = bytes.len() - key_bytes.len();
        let tag = u32::try_from(key >> 3)
            .map_err(|_| invalid_group_manifest_wire("field tag does not fit in u32"))?;
        if tag == 0 {
            return Err(invalid_group_manifest_wire("field tag 0 is invalid"));
        }
        let wire_type = WireType::try_from(key & 0x07)
            .map_err(|_| invalid_group_manifest_wire("invalid wire type"))?;
        let mut payload = &bytes[0..0];

        match wire_type {
            WireType::Varint => {
                let mut value = &bytes[pos..];
                decode_varint(&mut value).map_err(|err| {
                    invalid_group_manifest_wire(format!("invalid varint value: {err}"))
                })?;
                pos = bytes.len() - value.len();
            }
            WireType::SixtyFourBit => {
                pos = pos
                    .checked_add(8)
                    .filter(|end| *end <= bytes.len())
                    .ok_or_else(|| invalid_group_manifest_wire("truncated 64-bit field"))?;
            }
            WireType::LengthDelimited => {
                let mut length_bytes = &bytes[pos..];
                let len = decode_varint(&mut length_bytes).map_err(|err| {
                    invalid_group_manifest_wire(format!("invalid length delimiter: {err}"))
                })?;
                pos = bytes.len() - length_bytes.len();
                let len = usize::try_from(len)
                    .map_err(|_| invalid_group_manifest_wire("length does not fit in usize"))?;
                let end = pos
                    .checked_add(len)
                    .filter(|end| *end <= bytes.len())
                    .ok_or_else(|| {
                        invalid_group_manifest_wire("truncated length-delimited field")
                    })?;
                payload = &bytes[pos..end];
                pos = end;
            }
            WireType::ThirtyTwoBit => {
                pos = pos
                    .checked_add(4)
                    .filter(|end| *end <= bytes.len())
                    .ok_or_else(|| invalid_group_manifest_wire("truncated 32-bit field"))?;
            }
            WireType::StartGroup | WireType::EndGroup => {
                return Err(invalid_group_manifest_wire(
                    "protobuf groups are not supported",
                ));
            }
        }

        fields.push(ProtoField {
            tag,
            wire_type,
            raw: &bytes[start..pos],
            payload,
        });
    }
    Ok(fields)
}

/// Sort the entries of the known protobuf maps in a message payload.
///
/// `prost` emits map entries in `HashMap` iteration order. That order is not
/// stable across re-encodings, so hashing those bytes directly makes equal
/// manifests hash differently. Only contiguous runs of the known map fields
/// are sorted; all other fields keep their original bytes and order.
fn sort_map_entries(payload: &[u8], map_tags: &[u32]) -> Result<Vec<u8>> {
    let fields = split_proto_fields(payload)?;
    let mut out = Vec::with_capacity(payload.len());
    let mut index = 0;
    while index < fields.len() {
        let field = &fields[index];
        if field.wire_type == WireType::LengthDelimited && map_tags.contains(&field.tag) {
            let tag = field.tag;
            let start = index;
            while index < fields.len()
                && fields[index].tag == tag
                && fields[index].wire_type == WireType::LengthDelimited
            {
                index += 1;
            }
            let mut entries = fields[start..index]
                .iter()
                .map(|field| field.raw)
                .collect::<Vec<_>>();
            entries.sort_unstable();
            for entry in entries {
                out.extend_from_slice(entry);
            }
        } else {
            out.extend_from_slice(field.raw);
            index += 1;
        }
    }
    Ok(out)
}

/// Encode a column-group manifest for content addressing with stable map order.
///
/// This changes only the bytes used as the hash input. The on-disk manifest is
/// still the normal prost encoding. A manifest without any of these maps hashes
/// exactly as before, preserving paths for existing unsharded/simple groups.
fn canonical_column_manifest_bytes(manifest: &pb::ColumnManifest) -> Result<Vec<u8>> {
    let encoded = manifest.encode_to_vec();
    let fields = split_proto_fields(&encoded)?;
    let mut out = Vec::with_capacity(encoded.len());

    for field in fields {
        let map_tags = match (field.tag, field.wire_type) {
            (COLUMN_MANIFEST_FIELDS_TAG, WireType::LengthDelimited) => Some(FILE_FIELD_MAP_TAGS),
            (COLUMN_MANIFEST_INDICES_TAG, WireType::LengthDelimited) => Some(INDEX_MAP_TAGS),
            _ => None,
        };

        if let Some(map_tags) = map_tags {
            let canonical_payload = sort_map_entries(field.payload, map_tags)?;
            if canonical_payload.as_slice() == field.payload {
                out.extend_from_slice(field.raw);
            } else {
                encode_key(field.tag, WireType::LengthDelimited, &mut out);
                encode_varint(canonical_payload.len() as u64, &mut out);
                out.extend_from_slice(&canonical_payload);
            }
        } else {
            out.extend_from_slice(field.raw);
        }
    }

    Ok(out)
}

/// Path of a group manifest relative to the dataset root, derived from the
/// content so unchanged groups are stable and retries are idempotent.
pub fn column_manifest_path(manifest: &ColumnManifest) -> Result<Path> {
    let proto: pb::ColumnManifest = manifest.into();
    let hash = blake3::hash(&canonical_column_manifest_bytes(&proto)?)
        .to_hex()
        .to_string();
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

    let reader = object_store.open_with_size_u64(path, file_size).await?;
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

    #[test]
    fn path_is_stable_when_field_metadata_maps_are_reencoded() {
        use arrow_schema::DataType;
        use lance_core::datatypes::Field;

        let mut field = Field::new_arrow("label", DataType::Int32, true).unwrap();
        field.id = 1;
        field.metadata = std::collections::HashMap::from([
            (
                "lance.column_group".to_string(),
                "traffic_light".to_string(),
            ),
            ("lance.column_group_version".to_string(), "v1".to_string()),
            (
                "lance.extension.extra.one".to_string(),
                "metadata-one".to_string(),
            ),
            (
                "lance.extension.extra.two".to_string(),
                "metadata-two".to_string(),
            ),
        ]);
        let manifest = ColumnManifest {
            group_id: 1,
            field_ids: vec![1],
            fragments: Vec::new(),
            fields: vec![field],
            indices: Vec::new(),
        };

        let first = column_manifest_path(&manifest).unwrap();
        for attempt in 0..32 {
            assert_eq!(
                column_manifest_path(&manifest).unwrap(),
                first,
                "manifest path changed after re-encoding maps (attempt {attempt})"
            );
        }
    }

    #[test]
    fn canonical_map_entry_order_is_deterministic() {
        fn length_delimited(tag: u32, payload: &[u8]) -> Vec<u8> {
            let mut out = Vec::new();
            encode_key(tag, WireType::LengthDelimited, &mut out);
            encode_varint(payload.len() as u64, &mut out);
            out.extend_from_slice(payload);
            out
        }

        fn string_bytes_entry(key: &str, value: &[u8]) -> Vec<u8> {
            let mut out = length_delimited(1, key.as_bytes());
            out.extend_from_slice(&length_delimited(2, value));
            out
        }

        fn string_string_entry(key: &str, value: &str) -> Vec<u8> {
            let mut out = length_delimited(1, key.as_bytes());
            out.extend_from_slice(&length_delimited(2, value.as_bytes()));
            out
        }

        fn u32_u32_entry(key: u32, value: u32) -> Vec<u8> {
            let mut out = Vec::new();
            encode_key(1, WireType::Varint, &mut out);
            encode_varint(key as u64, &mut out);
            encode_key(2, WireType::Varint, &mut out);
            encode_varint(value as u64, &mut out);
            out
        }

        let name = length_delimited(2, b"label");
        let field_a = length_delimited(
            FILE_FIELD_METADATA_TAG,
            &string_bytes_entry("alpha", b"one"),
        );
        let field_b =
            length_delimited(FILE_FIELD_METADATA_TAG, &string_bytes_entry("beta", b"two"));
        let mut field_ab = name.clone();
        field_ab.extend_from_slice(&field_a);
        field_ab.extend_from_slice(&field_b);
        let mut field_ba = name.clone();
        field_ba.extend_from_slice(&field_b);
        field_ba.extend_from_slice(&field_a);
        assert_eq!(
            sort_map_entries(&field_ab, FILE_FIELD_MAP_TAGS).unwrap(),
            sort_map_entries(&field_ba, FILE_FIELD_MAP_TAGS).unwrap()
        );

        let meta_a = length_delimited(INDEX_METADATA_TAG, &string_string_entry("a", "1"));
        let meta_b = length_delimited(INDEX_METADATA_TAG, &string_string_entry("b", "2"));
        let alias_a = length_delimited(INDEX_LOCAL_FRAGMENT_ALIASES_TAG, &u32_u32_entry(1, 11));
        let alias_b = length_delimited(INDEX_LOCAL_FRAGMENT_ALIASES_TAG, &u32_u32_entry(2, 22));
        let mut index_ab = Vec::new();
        index_ab.extend_from_slice(&meta_a);
        index_ab.extend_from_slice(&meta_b);
        index_ab.extend_from_slice(&alias_a);
        index_ab.extend_from_slice(&alias_b);
        let mut index_ba = Vec::new();
        index_ba.extend_from_slice(&meta_b);
        index_ba.extend_from_slice(&meta_a);
        index_ba.extend_from_slice(&alias_b);
        index_ba.extend_from_slice(&alias_a);
        assert_eq!(
            sort_map_entries(&index_ab, INDEX_MAP_TAGS).unwrap(),
            sort_map_entries(&index_ba, INDEX_MAP_TAGS).unwrap()
        );
    }

    #[test]
    fn manifests_without_maps_keep_their_legacy_hash_input() {
        use arrow_schema::DataType;
        use lance_core::datatypes::Field;

        let mut field = Field::new_arrow("label", DataType::Int32, true).unwrap();
        field.id = 1;
        let manifest = ColumnManifest {
            group_id: 1,
            field_ids: vec![1],
            fragments: Vec::new(),
            fields: vec![field],
            indices: Vec::new(),
        };
        let proto: pb::ColumnManifest = (&manifest).into();
        let encoded = proto.encode_to_vec();
        assert_eq!(canonical_column_manifest_bytes(&proto).unwrap(), encoded);
    }
}
