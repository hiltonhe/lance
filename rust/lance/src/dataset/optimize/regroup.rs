// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Rewrite the data files of a dataset into per-column-group files.
//!
//! A fragment rewrite (compaction, deletion cleanup, `add_columns` overflow)
//! writes one file with every column. That file spans every column group and
//! would either stay in the root manifest or force the column-group layout to
//! be dropped. This module reuses the repack task to split those files without
//! moving rows: fragment id, row addresses, deletion files, overlays, and index
//! coverage are preserved.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use lance_core::{Error, Result};
use lance_table::feature_flags::FLAG_COLUMN_GROUP_LAYOUT;
use lance_table::format::{
    COLUMN_GROUPS_PACK_SIZE_KEY, ColumnGroupDefinition, ColumnManifestRef,
    DEFAULT_COLUMN_GROUP_PACK_SIZE, DataFile, Fragment, MAX_COLUMN_GROUP_FILES_PER_FRAGMENT,
    file_top_level_fields, top_level_owner_map,
};

use super::{
    CompactionOptions, RepackFileSpec, RepackFragmentRequest,
    execute_repack_plan_with_output_bases, plan_repack_columns_with_output_bases,
};
use crate::Dataset;

/// What a regroup pass did.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct RegroupMetrics {
    /// Fragments rewritten into per-group files.
    pub fragments: usize,
    /// Data files written.
    pub files_added: usize,
    /// Data files replaced.
    pub files_removed: usize,
}

/// Split every fragment whose files span column groups into one file per group.
///
/// The operation is a no-op when the dataset has no column groups, when every
/// fragment is already group-aligned, or when the fragments that need it cannot
/// be repacked (legacy V1 files, blob columns, spilled row lineage). It commits
/// at most one `DataReplacement` version.
///
/// Callers that rewrite fragments into all-column files (notably
/// [`crate::dataset::optimize::compact_files`]) rely on this to keep the
/// column-group layout instead of silently falling back to a plain manifest.
pub async fn regroup_columns(dataset: &mut Dataset) -> Result<Option<RegroupMetrics>> {
    let options = CompactionOptions::default();
    regroup_columns_with_options(dataset, &options).await
}

/// Restore per-group files without changing the group width.
///
/// Used by maintenance that runs on its own (compaction, update repair). The
/// explicit [`regroup_columns`] may split an oversized group; this variant
/// keeps the persisted groups as they are so a routine compaction does not
/// multiply the group objects behind the caller's back.
pub(super) async fn regroup_columns_preserving_groups(
    dataset: &mut Dataset,
    options: &CompactionOptions,
) -> Result<Option<RegroupMetrics>> {
    regroup_columns_with_mode(dataset, options, false).await
}

pub(super) async fn regroup_columns_with_options(
    dataset: &mut Dataset,
    options: &CompactionOptions,
) -> Result<Option<RegroupMetrics>> {
    regroup_columns_with_mode(dataset, options, true).await
}

async fn regroup_columns_with_mode(
    dataset: &mut Dataset,
    options: &CompactionOptions,
    split_oversized: bool,
) -> Result<Option<RegroupMetrics>> {
    let Some(pack_size) = dataset.manifest.column_groups_pack_size()?.or_else(|| {
        (!dataset.manifest.column_manifests.is_empty()).then_some(DEFAULT_COLUMN_GROUP_PACK_SIZE)
    }) else {
        return Ok(None);
    };

    let groups = if split_oversized {
        dataset
            .manifest
            .column_group_field_sets_for_regroup(pack_size)?
    } else {
        dataset
            .manifest
            .column_group_field_sets_preserving_groups(pack_size)?
    };
    if groups.is_empty() {
        return Ok(None);
    }
    // An explicit regroup may change the layout, so it must not create more
    // files per fragment than the writer is willing to open. Automatic
    // maintenance keeps the groups it was given and is not limited here.
    if split_oversized {
        let grouped: HashSet<i32> = groups.iter().flatten().copied().collect();
        let root_bucket = dataset
            .schema()
            .fields
            .iter()
            .any(|field| !grouped.contains(&field.id));
        let files_per_fragment = groups.len() + usize::from(root_bucket);
        if files_per_fragment > MAX_COLUMN_GROUP_FILES_PER_FRAGMENT {
            // A table can already be above the limit: schema evolution through
            // `add_columns` adds groups through the commit split, not the
            // writer. Regrouping only splits groups, so a wider width cannot
            // bring such a layout down.
            let existing = dataset.manifest.column_manifests.len();
            let hint = if existing > MAX_COLUMN_GROUP_FILES_PER_FRAGMENT {
                format!(
                    "the table already has {existing} column groups, above the limit of \
                     {MAX_COLUMN_GROUP_FILES_PER_FRAGMENT}, and regrouping only splits groups; \
                     recreate the table with a wider width"
                )
            } else {
                format!("use a larger `{COLUMN_GROUPS_PACK_SIZE_KEY}`")
            };
            return Err(Error::invalid_input(format!(
                "regrouping would create {files_per_fragment} data files per fragment, one \
                 per column group, above the limit of {MAX_COLUMN_GROUP_FILES_PER_FRAGMENT}; \
                 {hint}"
            )));
        }
    }

    let mut field_to_group: HashMap<i32, usize> = HashMap::new();
    for (group_idx, group) in groups.iter().enumerate() {
        for field in group {
            field_to_group.insert(*field, group_idx);
        }
    }

    let owners = top_level_owner_map(&dataset.schema().fields);
    let previous_refs = dataset.manifest.column_manifests.clone();
    // Group identity/base comes from the authoritative definitions; a legacy
    // refs-only manifest is synthesized into definitions by
    // `effective_column_groups`.
    let previous_definitions = dataset.manifest.effective_column_groups()?;
    let carried_definitions = carried_definitions(&previous_definitions, &groups);
    // The output base of every planned group, collected while building the
    // repack specs. `None` means no fragment of the group is rewritten.
    let mut group_bases: Vec<Option<Option<u32>>> = vec![None; groups.len()];
    let mut planned: Vec<(Fragment, Vec<(usize, Vec<i32>)>)> = Vec::new();
    for fragment in dataset.manifest.fragments.iter() {
        let Some(file_groups) = fragment_group_sets(fragment, &field_to_group, &groups, &owners)
        else {
            continue;
        };
        if file_groups.is_empty() {
            continue;
        }
        // Already aligned: every file lives in exactly one group. A nested
        // file names leaf columns, so the check resolves each file to the
        // top-level fields it belongs to before comparing groups.
        let aligned = fragment.files.iter().all(|file| {
            let Some(tops) = file_top_level_fields(file, &owners) else {
                return true;
            };
            let mut file_group_ids = tops.iter().filter_map(|field| field_to_group.get(field));
            let Some(first) = file_group_ids.next() else {
                return true;
            };
            file_group_ids.all(|group| group == first)
        });
        if aligned {
            continue;
        }
        // Map each split back to the group it belongs to so the repack spec can
        // keep writing to the base that owns the group's files.
        let mut mapped = Vec::with_capacity(file_groups.len());
        let mut all_groups_found = true;
        for file_group in file_groups {
            match groups
                .iter()
                .position(|group| file_group.iter().all(|field| group.contains(field)))
            {
                Some(group_idx) => mapped.push((group_idx, file_group)),
                None => {
                    all_groups_found = false;
                    break;
                }
            }
        }
        if all_groups_found {
            planned.push((fragment.clone(), mapped));
        }
    }

    if planned.is_empty() {
        return Ok(None);
    }

    // Repack planning accepts only the read/write tuning overrides. Carry those
    // over from the compaction options so a grouped compaction and a standalone
    // regroup use the same batch and file-version settings.
    let repack_options = CompactionOptions {
        batch_size: options.batch_size,
        io_buffer_size: options.io_buffer_size,
        data_cache_bytes: options.data_cache_bytes,
        data_storage_version: options.data_storage_version,
        transaction_properties: options.transaction_properties.clone(),
        ..Default::default()
    };

    // Validate each fragment on its own first: legacy V1 fragments, blob
    // columns, or spilled lineage cannot be repacked and should be left in the
    // root rather than failing the whole maintenance pass.
    let mut requests = Vec::with_capacity(planned.len());
    for (fragment, files) in planned {
        let fragment_files: Vec<(DataFile, Vec<i32>)> = fragment
            .files
            .iter()
            .filter_map(|file| {
                file_top_level_fields(file, &owners).map(|tops| (file.clone(), tops))
            })
            .collect();
        let mut specs = Vec::with_capacity(files.len());
        let mut preserves_base_placement = true;
        for (group_idx, columns) in files {
            let Some(output_base_id) = group_output_base(
                &groups[group_idx],
                carried_definitions[group_idx].as_ref(),
                &fragment_files,
            ) else {
                preserves_base_placement = false;
                break;
            };
            match group_bases[group_idx] {
                Some(existing) if existing != output_base_id => {
                    preserves_base_placement = false;
                    break;
                }
                Some(_) => {}
                None => group_bases[group_idx] = Some(output_base_id),
            }
            specs.push(RepackFileSpec {
                columns,
                output_base_id,
            });
        }
        if !preserves_base_placement {
            log::warn!(
                "regroup: leaving fragment {} in the root manifest: its files span bases and \
                 the group placement cannot be preserved",
                fragment.id
            );
            continue;
        }
        let request = RepackFragmentRequest {
            fragment_id: fragment.id,
            files: specs,
        };
        match plan_repack_columns_with_output_bases(
            dataset,
            vec![request.clone()],
            repack_options.clone(),
        ) {
            Ok(_) => requests.push(request),
            Err(error) => {
                log::warn!(
                    "regroup: leaving fragment {} in the root manifest: {}",
                    fragment.id,
                    error
                );
            }
        }
    }

    if requests.is_empty() {
        return Ok(None);
    }

    let plan = plan_repack_columns_with_output_bases(dataset, requests, repack_options)?;
    let fragments = plan.num_tasks();

    // The commit's storage split derives its groups from the definitions on the
    // manifest it starts with. Publish the regrouped field sets and their
    // definitions first so the commit does not fall back to the old (possibly
    // oversized) groups. A group that kept all of its previous fields carries
    // its old definition (identity, name/version and base) and its old ref
    // (path and index hint) so publish can find the previous group manifest and
    // carry its owned indices forward; a split or new group starts fresh with
    // the legacy min-field-id value (TODO WP3: allocator-assigned ids).
    let planned_definitions: Vec<ColumnGroupDefinition> = groups
        .iter()
        .enumerate()
        .map(|(group_idx, group)| {
            let carried = carried_definitions[group_idx].as_ref();
            let group_id = carried.map_or_else(
                || {
                    group
                        .iter()
                        .copied()
                        .min()
                        .and_then(|field| u32::try_from(field).ok())
                        .unwrap_or(0)
                },
                |definition| definition.group_id,
            );
            let (name, version, base_id) = match carried {
                Some(definition) => (
                    definition.name.clone(),
                    definition.version.clone(),
                    definition.base_id,
                ),
                None => (
                    String::new(),
                    String::new(),
                    group_bases[group_idx].unwrap_or(None),
                ),
            };
            ColumnGroupDefinition {
                group_id,
                name,
                version,
                field_ids: group.clone(),
                base_id,
            }
        })
        .collect();
    let previous_refs_by_id: HashMap<u32, &ColumnManifestRef> = previous_refs
        .iter()
        .map(|reference| (reference.group_id, reference))
        .collect();
    let planned_refs = groups
        .iter()
        .enumerate()
        .map(|(group_idx, group)| {
            let definition = &planned_definitions[group_idx];
            let carried_ref = carried_definitions[group_idx]
                .as_ref()
                .and_then(|carried| previous_refs_by_id.get(&carried.group_id).copied());
            ColumnManifestRef {
                group_id: definition.group_id,
                field_ids: group.clone(),
                // A brand-new or split group has no committed object yet. Give
                // it a unique placeholder path so the pre-commit manifest is a
                // structurally valid grouped manifest; `has_indices=false` lets
                // publish skip reading it, and publish overwrites the path with
                // the content address of the object it writes.
                manifest_path: carried_ref.map_or_else(
                    || format!("_column_manifests/planned/{}.manifest", definition.group_id),
                    |reference| reference.manifest_path.clone(),
                ),
                base_id: definition.base_id,
                manifest_size: carried_ref.and_then(|reference| reference.manifest_size),
                has_indices: match carried_ref {
                    Some(reference) => reference.has_indices,
                    None => Some(false),
                },
            }
        })
        .collect::<Vec<_>>();
    // The commit entry checks validate the manifest they are given, so the
    // pre-commit manifest must be structurally sound: a previous all-spanning
    // fallback may have cleared the group flags, while the planned refs now
    // require them. Put the caller's refs *and* flags back if the commit does
    // not land.
    let previous_flags = (
        dataset.manifest.reader_feature_flags,
        dataset.manifest.writer_feature_flags,
    );
    // Publish the planned definitions alongside the references: the old
    // definitions describe the pre-regroup groups and would not match the
    // planned refs while they are the only manifest state. The high-water mark
    // never decreases, so no planned allocation can reuse an id.
    let previous_definitions = dataset.manifest.column_groups.clone();
    let previous_high_water = dataset.manifest.max_column_group_id;
    // The planned groups will own these ids once the commit lands, so the
    // pre-commit manifest must already cover them; the mark never decreases.
    let planned_high_water = lance_table::format::column_group::column_group_high_water(
        previous_high_water,
        &planned_definitions,
        &planned_refs,
    );
    {
        let manifest = Arc::make_mut(&mut dataset.manifest);
        manifest.column_groups = planned_definitions;
        manifest.column_manifests = planned_refs;
        manifest.max_column_group_id = planned_high_water;
        manifest.reader_feature_flags |= FLAG_COLUMN_GROUP_LAYOUT;
        manifest.writer_feature_flags |= FLAG_COLUMN_GROUP_LAYOUT;
    }
    let metrics = match execute_repack_plan_with_output_bases(dataset, plan).await {
        Ok(metrics) => metrics,
        Err(error) => {
            // The planned refs were only an input to the storage split; put the
            // caller's manifest back if the commit did not land.
            let manifest = Arc::make_mut(&mut dataset.manifest);
            manifest.column_groups = previous_definitions;
            manifest.column_manifests = previous_refs;
            manifest.max_column_group_id = previous_high_water;
            manifest.reader_feature_flags = previous_flags.0;
            manifest.writer_feature_flags = previous_flags.1;
            return Err(error);
        }
    };

    Ok(Some(RegroupMetrics {
        fragments,
        files_added: metrics.files_added,
        files_removed: metrics.files_removed,
    }))
}

/// Match each regrouped field set to the previous group definition it
/// continues.
///
/// A group keeps its identity (group id, name/version and data base) only when
/// every field of the previous definition is still in the group (the group kept
/// or grew its fields). A group that was split into smaller parts, or a new
/// group, continues no definition: inheriting the old path would make publish
/// carry the old group's indices into one of the new groups and point the ref
/// at a manifest describing different fields.
fn carried_definitions(
    previous: &[ColumnGroupDefinition],
    groups: &[Vec<i32>],
) -> Vec<Option<ColumnGroupDefinition>> {
    groups
        .iter()
        .map(|group| {
            previous
                .iter()
                .find(|definition| {
                    definition.field_ids.iter().all(|field| group.contains(field))
                })
                .cloned()
        })
        .collect()
}

/// The base a group's repacked files must be written to.
///
/// Returns `None` when the base cannot be preserved: an existing base-owned
/// group keeps its base even when the rewritten fragment's files came from the
/// root; a new group follows the base of the fragment files that supply its
/// fields, and refuses to guess when those files live on different bases.
fn group_output_base(
    group: &[i32],
    carried: Option<&ColumnGroupDefinition>,
    files: &[(DataFile, Vec<i32>)],
) -> Option<Option<u32>> {
    if let Some(definition) = carried {
        return Some(definition.base_id);
    }
    let mut bases = HashSet::new();
    for (file, tops) in files {
        if tops.iter().any(|field| group.contains(field)) {
            bases.insert(file.base_id);
        }
    }
    match bases.len() {
        1 => bases.into_iter().next(),
        _ => None,
    }
}

/// The column sets a fragment should be split into, or `None` when the
/// fragment cannot be regrouped without losing data.
pub(super) fn fragment_group_sets(
    fragment: &Fragment,
    field_to_group: &HashMap<i32, usize>,
    groups: &[Vec<i32>],
    owners: &HashMap<i32, i32>,
) -> Option<Vec<Vec<i32>>> {
    if fragment.files.is_empty() {
        return None;
    }
    let mut fragment_fields: HashSet<i32> = HashSet::new();
    for file in &fragment.files {
        // Resolve the file's physical ids to top-level fields: a struct or list
        // is stored as leaves, and a rewrite must not leave them behind.
        let tops = file_top_level_fields(file, owners)?;
        for field in tops {
            // Dropped columns and spilled-lineage files are not part of any
            // schema group; rewriting the fragment would leave them behind.
            if !field_to_group.contains_key(&field) {
                return None;
            }
            fragment_fields.insert(field);
        }
    }
    if fragment_fields.is_empty() {
        return None;
    }

    let mut sets = Vec::with_capacity(groups.len());
    let mut covered = HashSet::new();
    for group in groups {
        let subset: Vec<i32> = group
            .iter()
            .copied()
            .filter(|field| fragment_fields.contains(field))
            .collect();
        if subset.is_empty() {
            continue;
        }
        covered.extend(subset.iter().copied());
        sets.push(subset);
    }
    if covered != fragment_fields {
        return None;
    }
    Some(sets)
}
