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
use lance_table::format::{
    COLUMN_GROUPS_PACK_SIZE_KEY, ColumnManifestRef, DEFAULT_COLUMN_GROUP_PACK_SIZE, Fragment,
    MAX_COLUMN_GROUP_FILES_PER_FRAGMENT, file_top_level_fields, top_level_owner_map,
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
    let mut planned: Vec<(Fragment, Vec<Vec<i32>>)> = Vec::new();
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
        planned.push((fragment.clone(), file_groups));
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
        let request = RepackFragmentRequest {
            fragment_id: fragment.id,
            files: files
                .into_iter()
                .map(|columns| RepackFileSpec {
                    columns,
                    output_base_id: None,
                })
                .collect(),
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

    // The commit's storage split derives its groups from the refs on the
    // manifest it starts with. Publish the regrouped field sets first so the
    // commit does not fall back to the old (possibly oversized) groups.
    let planned_refs = groups
        .iter()
        .map(|group| ColumnManifestRef {
            group_id: group
                .iter()
                .copied()
                .min()
                .and_then(|field| u32::try_from(field).ok())
                .unwrap_or(0),
            field_ids: group.clone(),
            manifest_path: String::new(),
            base_id: None,
            manifest_size: None,
            has_indices: None,
        })
        .collect::<Vec<_>>();
    let previous_refs = dataset.manifest.column_manifests.clone();
    Arc::make_mut(&mut dataset.manifest).column_manifests = planned_refs;
    let metrics = match execute_repack_plan_with_output_bases(dataset, plan).await {
        Ok(metrics) => metrics,
        Err(error) => {
            // The planned refs were only an input to the storage split; put the
            // caller's manifest back if the commit did not land.
            Arc::make_mut(&mut dataset.manifest).column_manifests = previous_refs;
            return Err(error);
        }
    };

    Ok(Some(RegroupMetrics {
        fragments,
        files_added: metrics.files_added,
        files_removed: metrics.files_removed,
    }))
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
