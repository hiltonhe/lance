// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Column-group definitions (complete column-group layout, unstable).
//!
//! A [`ColumnGroupDefinition`] is the single authority for a group's identity
//! (`group_id`, optional `name`/`version`), members (`field_ids`) and data base
//! (`base_id`). [`ColumnManifestRef`](super::ColumnManifestRef) is only a
//! storage pointer to the group's immutable manifest; it carries neither
//! members nor base.
//!
//! This module is format + per-definition validation only. Allocation, the
//! cross-definition invariants (unique ids, disjoint members, unique
//! `(name, version)`, high-water mark pairing) and the layout feature flags
//! belong to the manifest layer.

use std::collections::HashSet;

use lance_core::deepsize::DeepSizeOf;
use lance_core::{Error, Result};

use crate::format::pb;

/// Authoritative definition of one column group in the column-group layout.
///
/// `Default` is the empty anonymous definition with group id 0; it has no
/// members and is not a valid definition until `field_ids` is set.
#[derive(Debug, Clone, Default, PartialEq, Eq, DeepSizeOf)]
pub struct ColumnGroupDefinition {
    /// Allocator-assigned group id, unique within the dataset. Zero is a valid
    /// id; ids are never reused and need not equal the smallest member field id.
    pub group_id: u32,
    /// Group name; empty together with `version` for an anonymous group.
    pub name: String,
    /// Group version; empty together with `name` for an anonymous group.
    pub version: String,
    /// Top-level field ids owned by this group. Non-empty and distinct.
    pub field_ids: Vec<i32>,
    /// Base path holding the group's data files and its group manifest. `None`
    /// means the dataset root.
    pub base_id: Option<u32>,
}

impl ColumnGroupDefinition {
    /// A definition of an anonymous group whose data lives at the dataset root.
    pub fn anonymous(group_id: u32, field_ids: Vec<i32>) -> Self {
        Self {
            group_id,
            name: String::new(),
            version: String::new(),
            field_ids,
            base_id: None,
        }
    }

    /// A definition of a named group whose data lives at the dataset root.
    pub fn named(
        group_id: u32,
        name: impl Into<String>,
        version: impl Into<String>,
        field_ids: Vec<i32>,
    ) -> Self {
        Self {
            group_id,
            name: name.into(),
            version: version.into(),
            field_ids,
            base_id: None,
        }
    }

    /// Whether this group is anonymous (no name and no version).
    pub fn is_anonymous(&self) -> bool {
        self.name.is_empty() && self.version.is_empty()
    }

    /// Check the invariants one definition must hold wherever it came from.
    ///
    /// These are: at least one member field id, distinct member ids, no
    /// reserved negative field id, and a name/version pair that is either both
    /// empty (anonymous) or both non-empty (named). `group_id` 0 is valid.
    ///
    /// Cross-definition rules (unique ids, disjoint members, unique
    /// `(name, version)`, the group id within the high-water mark, and a
    /// registered `is_dataset_root=false` base) need manifest and schema
    /// context and are checked by the manifest layer.
    pub fn validate(&self) -> Result<()> {
        if self.field_ids.is_empty() {
            return Err(Error::invalid_input(format!(
                "column group {} has no field ids",
                self.group_id
            )));
        }
        if self.name.is_empty() != self.version.is_empty() {
            return Err(Error::invalid_input(format!(
                "column group {} sets name {:?} and version {:?}; an anonymous group leaves both \
                 empty and a named group sets both",
                self.group_id, self.name, self.version
            )));
        }
        let mut seen = HashSet::with_capacity(self.field_ids.len());
        for &field_id in &self.field_ids {
            if field_id < 0 {
                return Err(Error::invalid_input(format!(
                    "column group {} lists field id {field_id}, which is not a user schema field id",
                    self.group_id
                )));
            }
            if !seen.insert(field_id) {
                return Err(Error::invalid_input(format!(
                    "column group {} repeats field id {field_id}",
                    self.group_id
                )));
            }
        }
        Ok(())
    }
}

impl From<&ColumnGroupDefinition> for pb::ColumnGroupDefinition {
    fn from(definition: &ColumnGroupDefinition) -> Self {
        Self {
            group_id: Some(definition.group_id),
            name: definition.name.clone(),
            version: definition.version.clone(),
            field_ids: definition.field_ids.clone(),
            base_id: definition.base_id,
        }
    }
}

impl TryFrom<pb::ColumnGroupDefinition> for ColumnGroupDefinition {
    type Error = Error;

    fn try_from(proto: pb::ColumnGroupDefinition) -> Result<Self> {
        // `group_id` is optional on the wire because zero is a valid id:
        // absence is invalid, not zero.
        let group_id = proto.group_id.ok_or_else(|| {
            Error::corrupt_file_named("manifest", "column group definition does not set group_id")
        })?;
        let definition = Self {
            group_id,
            name: proto.name,
            version: proto.version,
            field_ids: proto.field_ids,
            base_id: proto.base_id,
        };
        definition
            .validate()
            .map_err(|error| Error::corrupt_file_named("manifest", error.to_string()))?;
        Ok(definition)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::format::{pb, pb_actions};
    use prost::Message;
    use prost::encoding::{WireType, decode_key, decode_varint};

    /// Split an encoded protobuf message into its top-level fields. For
    /// length-delimited fields the payload is returned; for other wire types
    /// the payload is empty because only field presence matters here.
    fn wire_fields(mut bytes: &[u8]) -> Vec<(u32, &[u8])> {
        let mut fields = Vec::new();
        while !bytes.is_empty() {
            let (tag, wire_type) = decode_key(&mut bytes).expect("valid field key");
            let payload = match wire_type {
                WireType::Varint => {
                    decode_varint(&mut bytes).expect("valid varint payload");
                    &[][..]
                }
                WireType::SixtyFourBit => {
                    let (head, tail) = bytes.split_at(8);
                    bytes = tail;
                    head
                }
                WireType::LengthDelimited => {
                    let len = usize::try_from(decode_varint(&mut bytes).expect("valid length"))
                        .expect("length fits in usize");
                    let (head, tail) = bytes.split_at(len);
                    bytes = tail;
                    head
                }
                WireType::ThirtyTwoBit => {
                    let (head, tail) = bytes.split_at(4);
                    bytes = tail;
                    head
                }
                WireType::StartGroup | WireType::EndGroup => panic!("unexpected protobuf group"),
            };
            fields.push((tag, payload));
        }
        fields
    }

    fn wire_tags(bytes: &[u8]) -> Vec<u32> {
        wire_fields(bytes).into_iter().map(|(tag, _)| tag).collect()
    }

    fn valid_proto() -> pb::ColumnGroupDefinition {
        pb::ColumnGroupDefinition {
            group_id: Some(0),
            name: "price".into(),
            version: "v1".into(),
            field_ids: vec![2, 5],
            base_id: Some(3),
        }
    }

    #[test]
    fn named_definition_round_trips_with_all_wire_tags() {
        let proto = valid_proto();
        let definition = ColumnGroupDefinition::try_from(proto.clone()).unwrap();
        assert_eq!(definition.group_id, 0);
        assert_eq!(definition.name, "price");
        assert_eq!(definition.version, "v1");
        assert_eq!(definition.field_ids, vec![2, 5]);
        assert_eq!(definition.base_id, Some(3));
        assert!(!definition.is_anonymous());

        // The definition uses message-local tags 1..=5.
        let encoded = proto.encode_to_vec();
        assert_eq!(wire_tags(&encoded), vec![1, 2, 3, 4, 5]);
        assert_eq!(
            pb::ColumnGroupDefinition::decode(encoded.as_slice()).unwrap(),
            proto
        );
        assert_eq!(pb::ColumnGroupDefinition::from(&definition), proto);
        // Re-encoding the runtime value is the same wire message.
        assert_eq!(
            pb::ColumnGroupDefinition::from(&definition).encode_to_vec(),
            encoded
        );
    }

    #[test]
    fn anonymous_definition_omits_name_version_and_base() {
        let proto = pb::ColumnGroupDefinition {
            group_id: Some(0),
            name: String::new(),
            version: String::new(),
            field_ids: vec![0],
            base_id: None,
        };
        let definition = ColumnGroupDefinition::try_from(proto.clone()).unwrap();
        assert!(definition.is_anonymous());
        assert_eq!(definition.group_id, 0, "group id 0 is a valid id");
        assert_eq!(definition.base_id, None);
        assert_eq!(wire_tags(&proto.encode_to_vec()), vec![1, 4]);
        assert_eq!(pb::ColumnGroupDefinition::from(&definition), proto);

        // Absence of the optional message field is distinct from group id 0.
        let no_group_id = pb::ColumnGroupDefinition {
            group_id: None,
            ..proto
        };
        assert!(!wire_tags(&no_group_id.encode_to_vec()).contains(&1));
        let error = ColumnGroupDefinition::try_from(no_group_id).unwrap_err();
        assert!(error.to_string().contains("group_id"), "{error}");
        assert!(matches!(error, Error::CorruptFile { .. }), "{error:?}");
    }

    #[test]
    fn default_definition_is_anonymous_zero_and_fails_validation_until_populated() {
        let definition = ColumnGroupDefinition::default();
        assert_eq!(definition.group_id, 0);
        assert!(definition.is_anonymous());
        assert!(definition.field_ids.is_empty());
        assert_eq!(definition.base_id, None);
        let error = definition.validate().unwrap_err();
        assert!(error.to_string().contains("no field ids"), "{error}");

        let anonymous = ColumnGroupDefinition::anonymous(0, vec![4, 7]);
        assert_eq!(anonymous.group_id, 0);
        assert!(anonymous.is_anonymous());
        assert_eq!(anonymous.field_ids, vec![4, 7]);
        assert_eq!(anonymous.base_id, None);
        anonymous.validate().unwrap();
    }

    #[test]
    fn rejects_invalid_definitions() {
        let cases: Vec<(pb::ColumnGroupDefinition, &str)> = vec![
            (
                pb::ColumnGroupDefinition {
                    field_ids: vec![],
                    ..valid_proto()
                },
                "no field ids",
            ),
            (
                pb::ColumnGroupDefinition {
                    field_ids: vec![2, 5, 2],
                    ..valid_proto()
                },
                "repeats field id 2",
            ),
            (
                pb::ColumnGroupDefinition {
                    field_ids: vec![-3],
                    ..valid_proto()
                },
                "not a user schema field id",
            ),
            (
                pb::ColumnGroupDefinition {
                    version: String::new(),
                    ..valid_proto()
                },
                "sets name",
            ),
            (
                pb::ColumnGroupDefinition {
                    name: String::new(),
                    ..valid_proto()
                },
                "sets name",
            ),
        ];
        for (proto, expected) in cases {
            let error = ColumnGroupDefinition::try_from(proto).unwrap_err();
            assert!(
                error.to_string().contains(expected),
                "expected {expected:?} in {error}"
            );
        }
    }

    /// The column-group fields start at tag 29, avoiding tag 28 (#12768).
    /// `column_manifests` and `schema_directory` moved to 31 and 32.
    #[test]
    #[allow(deprecated)] // the temporary ref fields are written by the old layout
    fn manifest_group_fields_use_provisional_tags_and_round_trip() {
        let definition = valid_proto();
        let reference = pb::ColumnManifestRef {
            group_id: 0,
            field_ids: vec![2, 5],
            manifest_path: "_column_manifests/00/x.manifest".into(),
            base_id: Some(3),
            manifest_size: Some(128),
            has_indices: Some(false),
        };
        let manifest = pb::Manifest {
            version: 7,
            column_groups: vec![definition.clone()],
            max_column_group_id: Some(0),
            column_manifests: vec![reference.clone()],
            schema_directory: vec![pb::SchemaFieldDirectory {
                name: "price".into(),
                id: 2,
            }],
            ..Default::default()
        };

        let encoded = manifest.encode_to_vec();
        let tags = wire_tags(&encoded);
        for expected in [29, 30, 31, 32] {
            assert!(
                tags.contains(&expected),
                "manifest missing provisional field {expected}: {tags:?}"
            );
        }
        assert!(
            !tags.contains(&28),
            "field 28 is claimed by #12768, not the column-group layout: {tags:?}"
        );

        let decoded = pb::Manifest::decode(encoded.as_slice()).unwrap();
        assert_eq!(decoded, manifest);
        assert_eq!(decoded.column_groups, vec![definition]);
        // `Some(0)` must survive as presence, not collapse into absence.
        assert_eq!(decoded.max_column_group_id, Some(0));
        assert_eq!(decoded.column_manifests, vec![reference]);
        assert_eq!(decoded.schema_directory.len(), 1);

        // An absent high-water mark emits no field 30.
        let absent = pb::Manifest::default();
        assert!(!wire_tags(&absent.encode_to_vec()).contains(&30));
    }

    /// The temporary ref members must keep their original packed encoding:
    /// adding an option such as `deprecated` must not change the wire format.
    #[test]
    #[allow(deprecated)] // the temporary ref fields are written by the old layout
    fn legacy_ref_field_ids_keep_packed_wire_encoding() {
        let reference = pb::ColumnManifestRef {
            group_id: 0,
            field_ids: vec![2, 5],
            manifest_path: String::new(),
            base_id: None,
            manifest_size: None,
            has_indices: None,
        };
        let encoded = reference.encode_to_vec();
        let fields = wire_fields(&encoded);
        let field_ids = fields
            .iter()
            .find(|(tag, _)| *tag == 2)
            .expect("field_ids field present");
        assert_eq!(
            field_ids.1,
            [2, 5],
            "field 2 must stay packed, not switch to unpacked single entries"
        );
    }

    /// `IndexMetadata.column_group_id` and `content_digest` use tags 17 and 18;
    /// `IndexFile.digest` uses tag 4.
    #[test]
    fn index_segment_owner_and_digests_use_provisional_tags() {
        let digest = vec![0xAB; 32];
        let file = pb::IndexFile {
            path: "index.idx".into(),
            size_bytes: 4096,
            file_metadata_size_bytes: 256,
            digest: Some(digest.clone()),
        };
        let file_bytes = file.encode_to_vec();
        assert_eq!(wire_tags(&file_bytes), vec![1, 2, 3, 4]);
        assert_eq!(pb::IndexFile::decode(file_bytes.as_slice()).unwrap(), file);

        let segment = pb::IndexMetadata {
            uuid: Some(pb::Uuid { uuid: vec![1; 16] }),
            name: "by_a".into(),
            fields: vec![2],
            column_group_id: Some(0),
            content_digest: Some(digest.clone()),
            files: vec![file.clone()],
            ..Default::default()
        };
        let encoded = segment.encode_to_vec();
        let fields = wire_fields(&encoded);
        let tags: Vec<u32> = fields.iter().map(|(tag, _)| *tag).collect();
        assert!(tags.contains(&17), "column_group_id tag 17: {tags:?}");
        assert!(tags.contains(&18), "content_digest tag 18: {tags:?}");
        let nested = fields
            .iter()
            .find(|(tag, _)| *tag == 10)
            .expect("files field present");
        assert_eq!(wire_tags(nested.1), vec![1, 2, 3, 4]);

        let decoded = pb::IndexMetadata::decode(encoded.as_slice()).unwrap();
        assert_eq!(decoded, segment);
        assert_eq!(
            decoded.column_group_id,
            Some(0),
            "group id 0 is valid and distinct from absence"
        );
        assert_eq!(decoded.content_digest, Some(digest));

        // Absent fields stay off the wire.
        let absent = pb::IndexMetadata::default();
        let absent_tags = wire_tags(&absent.encode_to_vec());
        assert!(!absent_tags.contains(&17));
        assert!(!absent_tags.contains(&18));
        let no_digest = pb::IndexFile {
            digest: None,
            ..file
        };
        assert_eq!(wire_tags(&no_digest.encode_to_vec()), vec![1, 2, 3]);
    }

    /// `AddIndexSegment.column_group` uses tag 16, after the existing tags 1-15.
    #[test]
    fn add_index_segment_column_group_uses_tag_16() {
        let message = pb_actions::AddIndexSegment {
            uuid: Some(pb::Uuid { uuid: vec![1; 16] }),
            name: "by_a".into(),
            fields: vec![pb_actions::FieldRef {
                kind: Some(pb_actions::field_ref::Kind::Committed(2)),
            }],
            covered_fragments: Some(pb_actions::FragmentCoverage {
                fragments: vec![pb_actions::Ref {
                    kind: Some(pb_actions::r#ref::Kind::Committed(0)),
                }],
            }),
            column_group: Some(pb_actions::Ref {
                kind: Some(pb_actions::r#ref::Kind::Committed(7)),
            }),
            ..Default::default()
        };
        let encoded = message.encode_to_vec();
        assert!(
            wire_tags(&encoded).contains(&16),
            "AddIndexSegment.column_group must use tag 16: {:?}",
            wire_tags(&encoded)
        );
        let decoded = pb_actions::AddIndexSegment::decode(encoded.as_slice()).unwrap();
        assert_eq!(decoded, message);
        assert_eq!(
            decoded.column_group,
            Some(pb_actions::Ref {
                kind: Some(pb_actions::r#ref::Kind::Committed(7)),
            })
        );

        // The action wrapper keeps tag 14 for AddIndexSegment and carries
        // field 16 inside it.
        let action = pb_actions::Action {
            action: Some(pb_actions::action::Action::AddIndexSegment(message)),
        };
        let action_bytes = action.encode_to_vec();
        let action_fields = wire_fields(&action_bytes);
        let inner = action_fields
            .iter()
            .find(|(tag, _)| *tag == 14)
            .expect("AddIndexSegment action tag 14");
        assert!(wire_tags(inner.1).contains(&16));

        let absent = pb_actions::AddIndexSegment::default();
        assert!(!wire_tags(&absent.encode_to_vec()).contains(&16));
    }
}
