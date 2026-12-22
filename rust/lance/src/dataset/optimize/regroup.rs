// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: The Lance Authors

//! Explicit column-group regroup (3A) and per-group repair.
//!
//! [`regroup_column_groups`] executes a caller-stated [`RegroupColumnGroupsRequest`]:
//! its result groups repartition the fields of the source groups, either
//! retaining a source group (same id) or minting a new one. The whole change is
//! one atomic V2 composite:
//!
//! * data actions (`TombstoneFieldData` + `AddDataFile`, both `data_change =
//!   false`) rewrite only the fragments that need new per-result-group files,
//!   keeping fragment ids, row addresses, deletions, overlays and index
//!   coverage;
//! * group actions then `UpdateColumnGroup` the retained groups, `AddColumnGroup`
//!   the new ones (ids allocated by apply from the high-water mark, so replay on
//!   a newer version re-allocates them) and `DropColumnGroup` the unretained
//!   sources.
//!
//! No default retention, width-based packing or name derivation is inferred;
//! [`super::super::regroup_plan`] validates the whole plan before any data file
//! is written.
//!
//! [`regroup_columns_preserving_groups`] is the maintenance repair pass used by
//! compaction and update: it puts cross-group files back into the existing
//! groups without changing their membership, key or base.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use lance_core::{Error, Result};
use lance_table::format::{
    DataFile, Fragment, file_top_level_fields, top_level_owner_map,
};
use lance_table::transaction::action::{
    Action, AddColumnGroup, AddDataFile, CompositeOperation, DropColumnGroup, FieldRef, Ref,
    TombstoneFieldData, UpdateColumnGroup, UserStep,
};

use super::super::regroup_plan::{RegroupColumnGroupsRequest, RegroupPlan};
use super::{
    CompactionOptions, RepackFileSpec, RepackFragmentRequest, RepackedPlanFiles,
    cleanup_repacked_plan_files, execute_repack_plan_files,
    execute_repack_plan_with_output_bases, plan_repack_columns_with_output_bases,
};
use crate::Dataset;
use crate::dataset::transaction::{Operation, TransactionBuilder};
use crate::index::loading::load_all_indices;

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

/// Execute an explicit regroup/split/merge plan.
///
/// Validation runs before anything is written, so a rejected request leaves
/// the dataset and its storage untouched. An identity plan (nothing changes
/// and no data needs rewriting) returns `Ok(None)` without committing a
/// version. See [`crate::Dataset::regroup_column_groups`] for the rules.
pub(crate) async fn regroup_column_groups(
    dataset: &mut Dataset,
    request: RegroupColumnGroupsRequest,
) -> Result<Option<RegroupMetrics>> {
    let indices = load_all_indices(dataset).await?;
    let plan = super::super::regroup_plan::plan_regroup(
        dataset.manifest.as_ref(),
        dataset.schema(),
        indices.as_ref(),
        &request,
    )?;
    if plan.is_noop() {
        return Ok(None);
    }

    // Write the new files first, without committing. A failure here cleans up
    // whatever this call wrote (see `execute_repack_plan_files`).
    let mut repacked = RepackedPlanFiles::empty();
    if !plan.rewrites.is_empty() {
        let requests: Vec<RepackFragmentRequest> = plan
            .rewrites
            .iter()
            .map(|rewrite| RepackFragmentRequest {
                fragment_id: rewrite.fragment_id,
                files: rewrite
                    .files
                    .iter()
                    .map(|file| RepackFileSpec {
                        columns: file.columns.clone(),
                        output_base_id: file.output_base_id,
                    })
                    .collect(),
            })
            .collect();
        let repack_plan = plan_repack_columns_with_output_bases(
            dataset,
            requests,
            CompactionOptions::default(),
        )?;
        repacked = execute_repack_plan_files(dataset, repack_plan).await?;
    }

    let actions = match build_regroup_actions(&plan, &repacked) {
        Ok(actions) => actions,
        Err(error) => {
            // Nothing was committed yet, so the files are certainly unreferenced.
            if !repacked.repacked.is_empty() {
                cleanup_repacked_plan_files(dataset, &repacked).await;
            }
            return Err(error);
        }
    };
    let metrics = RegroupMetrics {
        fragments: plan.rewrites.len(),
        files_added: repacked.metrics.files_added,
        files_removed: repacked.metrics.files_removed,
    };
    let operation = Operation::CompositeOperation(CompositeOperation::new(vec![UserStep::new(
        "regroup column groups",
        actions,
    )]));
    let transaction = TransactionBuilder::new(dataset.manifest.version, operation).build();
    // Once the commit is attempted an error does not prove the new files are
    // unreferenced (it may have landed and only its response been lost), so
    // they are left for dataset GC rather than deleted here.
    dataset
        .apply_commit(transaction, &Default::default(), &Default::default())
        .await?;
    Ok(Some(metrics))
}

/// Build the ordered action list of one regroup composite.
///
/// The order satisfies apply's per-action checks:
///
/// 1. tombstone the source-group fields in every rewritten fragment;
/// 2. remove departing members from retained groups (a retained group that
///    keeps at least one member is never emptied);
/// 3. drop the unretained source groups (their old files are already
///    tombstoned and they own no index, checked by the plan);
/// 4. add the new data files (their fields may be ungrouped at this point);
/// 5. add incoming members / rename / rebase retained groups (their old fields
///    are free after step 2, the dropped groups are gone after step 3, and the
///    new files are visible for placement checks after step 4);
/// 6. mint the new groups (all member fields are free, and the new files are
///    visible for the placement check).
fn build_regroup_actions(plan: &RegroupPlan, repacked: &RepackedPlanFiles) -> Result<Vec<Action>> {
    let mut actions: Vec<Action> = Vec::new();
    let files_by_fragment: HashMap<u64, &Vec<DataFile>> = repacked
        .repacked
        .iter()
        .map(|repacked| (repacked.fragment_id, &repacked.files))
        .collect();

    // 1. Tombstone the source-group data in each rewritten fragment.
    for rewrite in &plan.rewrites {
        actions.push(Action::TombstoneFieldData(TombstoneFieldData::new_unchecked(
            Ref::Committed(rewrite.fragment_id),
            rewrite
                .tombstone_fields
                .iter()
                .map(|field_id| FieldRef::Committed(*field_id))
                .collect(),
            false,
        )));
    }

    // 2. Remove departing members from retained groups.
    for result in &plan.results {
        let Some(group_id) = result.retain else {
            continue;
        };
        let source = plan.source(group_id).ok_or_else(|| {
            Error::internal(format!(
                "retained column group {group_id} is missing from the regroup plan"
            ))
        })?;
        let new: HashSet<i32> = result.field_ids.iter().copied().collect();
        let removed: Vec<FieldRef> = source
            .field_ids
            .iter()
            .filter(|field_id| !new.contains(field_id))
            .map(|field_id| FieldRef::Committed(*field_id))
            .collect();
        if removed.is_empty() {
            continue;
        }
        actions.push(Action::UpdateColumnGroup(UpdateColumnGroup::try_new(
            Ref::Committed(u64::from(group_id)),
            None,
            None,
            Vec::new(),
            removed,
            None,
            false,
        )?));
    }

    // 3. Drop the unretained source groups.
    for group_id in &plan.drops {
        actions.push(Action::DropColumnGroup(DropColumnGroup::new(
            Ref::Committed(u64::from(*group_id)),
        )));
    }

    // 4. Bind the new data files.
    for rewrite in &plan.rewrites {
        let files = files_by_fragment
            .get(&rewrite.fragment_id)
            .ok_or_else(|| {
                Error::internal(format!(
                    "fragment {} was planned for a regroup rewrite but no new files were written",
                    rewrite.fragment_id
                ))
            })?;
        if files.len() != rewrite.files.len() {
            return Err(Error::internal(format!(
                "fragment {} planned {} result-group files but the repack wrote {}",
                rewrite.fragment_id,
                rewrite.files.len(),
                files.len()
            )));
        }
        for file in files.iter() {
            let field_ids: Vec<FieldRef> = file
                .fields
                .iter()
                .map(|field_id| FieldRef::Committed(*field_id))
                .collect();
            if field_ids.is_empty() {
                return Err(Error::internal(format!(
                    "a repacked file for fragment {} carries no field ids",
                    rewrite.fragment_id
                )));
            }
            let mut stripped = file.clone();
            stripped.fields = Arc::from([]);
            stripped.base_id = None;
            let base = file
                .base_id
                .map(|base_id| Ref::Committed(u64::from(base_id)));
            actions.push(Action::AddDataFile(AddDataFile::try_new_unchecked(
                Ref::Committed(rewrite.fragment_id),
                stripped,
                field_ids,
                base,
                false,
            )?));
        }
    }

    // 5. Apply member additions, renames and base changes to retained groups.
    for result in &plan.results {
        let Some(group_id) = result.retain else {
            continue;
        };
        let source = plan.source(group_id).ok_or_else(|| {
            Error::internal(format!(
                "retained column group {group_id} is missing from the regroup plan"
            ))
        })?;
        let old: HashSet<i32> = source.field_ids.iter().copied().collect();
        let added: Vec<FieldRef> = result
            .field_ids
            .iter()
            .filter(|field_id| !old.contains(field_id))
            .map(|field_id| FieldRef::Committed(*field_id))
            .collect();
        let key_changed = result.name != source.name || result.version != source.version;
        let base_changed = result.base_id != source.base_id;
        if added.is_empty() && !key_changed && !base_changed {
            continue;
        }
        let (name, version) = if key_changed {
            (Some(result.name.clone()), Some(result.version.clone()))
        } else {
            (None, None)
        };
        let (base, clear_base) = if base_changed {
            match result.base_id {
                Some(base_id) => (Some(Ref::Committed(u64::from(base_id))), false),
                None => (None, true),
            }
        } else {
            (None, false)
        };
        actions.push(Action::UpdateColumnGroup(UpdateColumnGroup::try_new(
            Ref::Committed(u64::from(group_id)),
            name,
            version,
            added,
            Vec::new(),
            base,
            clear_base,
        )?));
    }

    // 6. Mint the new groups; apply allocates their ids from the high-water
    // mark (and re-allocates on a replay), keyed by the local token.
    let mut next_local = 0u32;
    for result in &plan.results {
        if result.retain.is_some() {
            continue;
        }
        let field_refs: Vec<FieldRef> = result
            .field_ids
            .iter()
            .map(|field_id| FieldRef::Committed(*field_id))
            .collect();
        let base = result
            .base_id
            .map(|base_id| Ref::Committed(u64::from(base_id)));
        let add = AddColumnGroup::try_new(
            next_local,
            result.name.clone(),
            result.version.clone(),
            field_refs,
            base,
        )?;
        next_local += 1;
        actions.push(Action::AddColumnGroup(add));
    }

    Ok(actions)
}

/// Restore per-group files without changing the group layout.
///
/// Used by maintenance that runs on its own (compaction, update repair): every
/// fragment whose files span the persisted groups is rewritten into one file
/// per group on that group's definition base. Group definitions (ids, members,
/// keys, bases) come from the authoritative definitions and never change, so
/// this pass only commits data replacement.
pub(super) async fn regroup_columns_preserving_groups(
    dataset: &mut Dataset,
    options: &CompactionOptions,
) -> Result<Option<RegroupMetrics>> {
    let definitions = dataset.manifest.effective_column_groups()?;
    if definitions.is_empty() {
        // No persisted groups (a plain table or an empty B layout): routine
        // maintenance has no group layout to restore.
        return Ok(None);
    }
    let groups: Vec<Vec<i32>> = definitions
        .iter()
        .map(|definition| definition.field_ids.clone())
        .collect();
    let group_bases: Vec<Option<u32>> = definitions
        .iter()
        .map(|definition| definition.base_id)
        .collect();

    let mut field_to_group: HashMap<i32, usize> = HashMap::new();
    for (group_idx, group) in groups.iter().enumerate() {
        for field in group {
            field_to_group.insert(*field, group_idx);
        }
    }

    let owners = top_level_owner_map(&dataset.schema().fields);
    let mut planned: Vec<(Fragment, Vec<(usize, Vec<i32>)>)> = Vec::new();
    for fragment in dataset.manifest.fragments.iter() {
        let Some(file_groups) = fragment_group_sets(fragment, &field_to_group, &groups, &owners)
        else {
            continue;
        };
        if file_groups.is_empty() {
            continue;
        }
        // Already aligned: every file lives in exactly one group and already on
        // that group's definition base.
        let aligned = fragment.files.iter().all(|file| {
            let Some(tops) = file_top_level_fields(file, &owners) else {
                return true;
            };
            let mut file_group_ids = tops.iter().filter_map(|field| field_to_group.get(field));
            let Some(first) = file_group_ids.next() else {
                return true;
            };
            file_group_ids.all(|group| group == first) && file.base_id == group_bases[*first]
        });
        if aligned {
            continue;
        }
        // Map each split back to the group it belongs to so the repack spec can
        // write to the base that owns the group's files.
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
    // repair use the same batch and file-version settings.
    let repack_options = CompactionOptions {
        batch_size: options.batch_size,
        io_buffer_size: options.io_buffer_size,
        data_cache_bytes: options.data_cache_bytes,
        data_storage_version: options.data_storage_version,
        transaction_properties: options.transaction_properties.clone(),
        ..Default::default()
    };

    // Validate each fragment on its own first: legacy V1 fragments, blob
    // columns, or spilled lineage cannot be repacked and are left for the
    // caller to report rather than failing the whole maintenance pass.
    let mut requests = Vec::with_capacity(planned.len());
    for (fragment, files) in planned {
        let specs: Vec<RepackFileSpec> = files
            .into_iter()
            .map(|(group_idx, columns)| RepackFileSpec {
                columns,
                output_base_id: group_bases[group_idx],
            })
            .collect();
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
                    "regroup: leaving fragment {} in its current files: {}",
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
    let metrics = execute_repack_plan_with_output_bases(dataset, plan).await?;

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
