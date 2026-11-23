// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Delta form of the merge operation.
//!
//! `Operation::Merge` carries the full post-image of every fragment. That is
//! fine for a small table, but on a wide table it makes a one-column change
//! carry `O(columns x fragments)` metadata. [`Operation::MergeDelta`] carries
//! only the data files added to each existing fragment; the builder expands it
//! against the manifest it builds on.

use std::collections::{HashMap, HashSet};

use lance_core::{Error, Result};

use crate::format::{Fragment, Manifest};

/// Expand a delta fragment list against `manifest`.
///
/// Existing fragments keep everything from the current manifest (row counts,
/// deletion files, row ids, overlays, clustering metadata) and only gain the
/// files listed in the delta. Entries with an unassigned (0) or unknown id are
/// new fragments and are appended.
pub(crate) fn apply_merge_delta(manifest: &Manifest, delta: &[Fragment]) -> Result<Vec<Fragment>> {
    let previous_ids: HashSet<u64> = manifest.fragments.iter().map(|f| f.id).collect();
    let mut by_id: HashMap<u64, &Fragment> = HashMap::with_capacity(delta.len());
    for fragment in delta {
        if !previous_ids.contains(&fragment.id) {
            return Err(Error::invalid_input(format!(
                "MergeDelta names unknown fragment {}; new fragments must use Merge",
                fragment.id
            )));
        }
        if by_id.insert(fragment.id, fragment).is_some() {
            return Err(Error::invalid_input(format!(
                "MergeDelta lists fragment {} more than once",
                fragment.id
            )));
        }
    }

    let mut result = Vec::with_capacity(manifest.fragments.len());
    for previous in manifest.fragments.iter() {
        let mut fragment = previous.clone();
        if let Some(patch) = by_id.get(&previous.id) {
            if !patch.overlays.is_empty() {
                return Err(Error::invalid_input(format!(
                    "MergeDelta fragment {} carries overlays; only data files may be added",
                    patch.id
                )));
            }
            let existing_fields: HashSet<i32> = fragment
                .files
                .iter()
                .flat_map(|file| file.fields.iter().copied())
                .collect();
            for file in &patch.files {
                if fragment
                    .files
                    .iter()
                    .any(|existing| existing.path == file.path)
                {
                    return Err(Error::invalid_input(format!(
                        "MergeDelta adds data file '{}' to fragment {} twice",
                        file.path, fragment.id
                    )));
                }
                if file
                    .fields
                    .iter()
                    .any(|field| existing_fields.contains(field))
                {
                    return Err(Error::invalid_input(format!(
                        "MergeDelta file '{}' covers a field already present in fragment {}",
                        file.path, fragment.id
                    )));
                }
                fragment.files.push(file.clone());
            }
        }
        result.push(fragment);
    }
    Ok(result)
}

/// Build the delta form of a full post-image.
///
/// Existing fragments contribute only their files whose path is not in the
/// current manifest; new fragments are carried whole.
pub fn delta_from_full(manifest: &Manifest, full: &[Fragment]) -> Result<Vec<Fragment>> {
    let previous: HashMap<u64, HashSet<&str>> = manifest
        .fragments
        .iter()
        .map(|fragment| {
            (
                fragment.id,
                fragment
                    .files
                    .iter()
                    .map(|file| file.path.as_str())
                    .collect(),
            )
        })
        .collect();

    let mut delta = Vec::with_capacity(full.len());
    for fragment in full {
        let Some(previous_paths) = previous.get(&fragment.id) else {
            return Err(Error::invalid_input(format!(
                "MergeDelta is for existing fragments only; fragment {} is new",
                fragment.id
            )));
        };
        let files = fragment
            .files
            .iter()
            .filter(|file| !previous_paths.contains(file.path.as_str()))
            .cloned()
            .collect::<Vec<_>>();
        if files.is_empty() {
            continue;
        }
        let mut patch = Fragment::new(fragment.id);
        patch.files = files;
        patch.physical_rows = fragment.physical_rows;
        delta.push(patch);
    }
    Ok(delta)
}
