// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Column-group state as the footprint sees it: compared between the `since`
//! and latest root manifests, never by loading group objects.
//!
//! A group's storage object is content addressed: its `manifest_path` embeds
//! the hash of the canonical payload, so any change to the group's data,
//! indices or coverage changes the path. The summaries here therefore read the
//! root manifest only -- definitions, pointers to group objects, the group-id
//! high-water mark and the sharded schema directory -- and the window diff
//! detects a group-state change whether it was made by a V2 group action or a
//! legacy operation that rewrote a group object.
//!
//! [`ColumnGroupData`](super::Part::ColumnGroupData) and
//! [`ColumnGroupFieldData`](super::Part::ColumnGroupFieldData) add the root
//! fragment files that back a group's members or one field. A B-layout group
//! keeps its files in the group object, not in the root fragments, so those
//! summaries are usually empty; they still cover root and spanning data and
//! legacy files kept in the root.

use std::collections::{BTreeSet, HashMap, HashSet};

use crate::format::column_manifest::{file_top_level_fields, top_level_owner_map};
use crate::format::{ColumnGroupDefinition, ColumnManifestRef, Manifest};

/// The column-group state of one manifest, as [`Part::ColumnGroupSet`] compares
/// it.
///
/// The B layout flag is deliberately left out: it is paired and sticky, so a
/// change of the flag always comes with a change of the definitions, the
/// high-water mark, the references or the schema directory, which are compared
/// here. A plain (L0) manifest has an empty state, which makes the part a
/// no-op in a window between two L0 manifests.
///
/// [`Part::ColumnGroupSet`]: super::Part::ColumnGroupSet
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct GroupStateSummary {
    /// Definitions, sorted by group id, every field included.
    definitions: Vec<DefinitionSummary>,
    /// Pointers to group objects, sorted by group id. Only the pointer is
    /// compared: the object's contents are reflected in the content-addressed
    /// path and the size hint.
    references: Vec<ReferenceSummary>,
    /// `max_column_group_id`; `None` means no group id was ever allocated.
    high_water: Option<u32>,
    /// The sharded schema directory, in manifest order. Membership changes
    /// already change the definitions; comparing the directory as well makes a
    /// sharding-only change visible to the part.
    schema_directory: Vec<(String, i32)>,
}

/// The definition of one group, as [`Part::ColumnGroupDefinition`] and
/// [`Part::ColumnGroupData`] compare it.
///
/// [`Part::ColumnGroupDefinition`]: super::Part::ColumnGroupDefinition
/// [`Part::ColumnGroupData`]: super::Part::ColumnGroupData
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct DefinitionSummary {
    group_id: u32,
    name: String,
    version: String,
    field_ids: Vec<i32>,
    base_id: Option<u32>,
}

/// The pointer to one group's storage object.
#[derive(Debug, Clone, PartialEq, Eq)]
struct ReferenceSummary {
    group_id: u32,
    manifest_path: String,
    manifest_size: Option<u64>,
    has_indices: Option<bool>,
}

/// One root data file: the fragment it belongs to, its base, its path and its
/// field list, with the fields normalized so column order alone is not a
/// change.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct RootFileSummary {
    fragment_id: u64,
    base_id: Option<u32>,
    path: String,
    fields: Vec<i32>,
}

/// What [`Part::ColumnGroupData`] compares for one group: its definition, its
/// object pointer and the root files that carry its member fields.
///
/// [`Part::ColumnGroupData`]: super::Part::ColumnGroupData
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub(super) struct GroupDataSummary {
    definition: Option<DefinitionSummary>,
    reference: Option<ReferenceSummary>,
    /// Root fragment files covering any member field. The member set is decided
    /// by top-level ownership, so a file carrying a struct's leaf columns is
    /// attributed to the struct's group. A file whose field ids are unknown to
    /// the schema (a dropped column or spilled row lineage) stays in the root
    /// and is ignored here.
    root_files: Vec<RootFileSummary>,
}

/// The root files that back one field, as
/// [`Part::ColumnGroupFieldData`] compares them. Root files only: a B-layout
/// group object is detected through [`GroupStateSummary`], not this summary.
///
/// [`Part::ColumnGroupFieldData`]: super::Part::ColumnGroupFieldData
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub(super) struct FieldDataSummary {
    root_files: Vec<FieldRootFile>,
}

/// One root data file backing a single field. `base_id` participates because a
/// path is relative to its base.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct FieldRootFile {
    fragment_id: u64,
    base_id: Option<u32>,
    path: String,
}

/// The whole column-group state of `manifest`.
pub(super) fn group_state_summary(manifest: &Manifest) -> GroupStateSummary {
    let mut definitions: Vec<DefinitionSummary> = manifest
        .column_groups
        .iter()
        .map(DefinitionSummary::of)
        .collect();
    definitions.sort_by_key(|definition| definition.group_id);
    let mut references: Vec<ReferenceSummary> = manifest
        .column_manifests
        .iter()
        .map(ReferenceSummary::of)
        .collect();
    references.sort_by(|left, right| {
        (left.group_id, &left.manifest_path).cmp(&(right.group_id, &right.manifest_path))
    });
    GroupStateSummary {
        definitions,
        references,
        high_water: manifest.max_column_group_id,
        schema_directory: manifest.schema_directory.clone(),
    }
}

/// The definition of group `group_id`, or `None` when the manifest has no such
/// group.
pub(super) fn definition_summary(
    manifest: &Manifest,
    group_id: u32,
) -> Option<DefinitionSummary> {
    manifest
        .column_groups
        .iter()
        .find(|definition| definition.group_id == group_id)
        .map(DefinitionSummary::of)
}

/// The non-empty `(name, version)` keys of the manifest's groups. Anonymous
/// groups contribute nothing: they cannot be addressed by a key, so a named-key
/// conflict does not involve them.
pub(super) fn group_name_keys(manifest: &Manifest) -> BTreeSet<(String, String)> {
    manifest
        .column_groups
        .iter()
        .filter(|definition| !definition.is_anonymous())
        .map(|definition| (definition.name.clone(), definition.version.clone()))
        .collect()
}

/// The definition, object pointer and root member-file summary of `group_id`.
pub(super) fn group_data_summary(manifest: &Manifest, group_id: u32) -> GroupDataSummary {
    let Some(definition) = manifest
        .column_groups
        .iter()
        .find(|definition| definition.group_id == group_id)
    else {
        return GroupDataSummary::default();
    };
    let members: HashSet<i32> = definition.field_ids.iter().copied().collect();
    let root_files = root_files(manifest, |tops| tops.iter().any(|top| members.contains(top)));
    GroupDataSummary {
        definition: Some(DefinitionSummary::of(definition)),
        reference: manifest
            .column_manifests
            .iter()
            .find(|reference| reference.group_id == group_id)
            .map(ReferenceSummary::of),
        root_files,
    }
}

/// The root files backing `field` (as a top-level field or through its
/// descendants).
pub(super) fn group_field_data_summary(manifest: &Manifest, field: i32) -> FieldDataSummary {
    let owners = top_level_owner_map(&manifest.schema.fields);
    let Some(top) = owners.get(&field).copied() else {
        return FieldDataSummary::default();
    };
    let mut root_files = Vec::new();
    for fragment in manifest.fragments.iter() {
        for file in &fragment.files {
            let Some(tops) = file_top_level_fields(file, &owners) else {
                continue;
            };
            if tops.contains(&top) {
                root_files.push(FieldRootFile {
                    fragment_id: fragment.id,
                    base_id: file.base_id,
                    path: file.path.clone(),
                });
            }
        }
    }
    root_files.sort();
    root_files.dedup();
    FieldDataSummary { root_files }
}

/// The root files whose top-level fields satisfy `wanted`, sorted and deduped.
fn root_files(
    manifest: &Manifest,
    wanted: impl Fn(&[i32]) -> bool,
) -> Vec<RootFileSummary> {
    let owners: HashMap<i32, i32> = top_level_owner_map(&manifest.schema.fields);
    let mut files = Vec::new();
    for fragment in manifest.fragments.iter() {
        for file in &fragment.files {
            let Some(tops) = file_top_level_fields(file, &owners) else {
                continue;
            };
            if !wanted(&tops) {
                continue;
            }
            let mut fields: Vec<i32> = file.fields.to_vec();
            fields.sort_unstable();
            fields.dedup();
            files.push(RootFileSummary {
                fragment_id: fragment.id,
                base_id: file.base_id,
                path: file.path.clone(),
                fields,
            });
        }
    }
    files.sort();
    files.dedup();
    files
}

impl DefinitionSummary {
    fn of(definition: &ColumnGroupDefinition) -> Self {
        Self {
            group_id: definition.group_id,
            name: definition.name.clone(),
            version: definition.version.clone(),
            field_ids: definition.field_ids.clone(),
            base_id: definition.base_id,
        }
    }
}

impl ReferenceSummary {
    fn of(reference: &ColumnManifestRef) -> Self {
        Self {
            group_id: reference.group_id,
            manifest_path: reference.manifest_path.clone(),
            manifest_size: reference.manifest_size,
            has_indices: reference.has_indices,
        }
    }
}
