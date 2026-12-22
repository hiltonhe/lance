// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Cleanup safety for column groups and data-only bases.
//!
//! Base-root objects (`_column_manifests/`, index UUID directories) are not
//! covered by the root listing. Distributed cleanup does not transport their
//! references, and local cleanup must apply the same proof, age, tag and fence
//! rules as for root objects instead of deleting by directory name.

use super::*;
use crate::dataset::{
    ColumnGroupKey, ColumnGroupMode, ColumnGroupSpec, ColumnGroupWriteMode, NewColumnTransform,
};
use std::collections::BTreeSet;
use std::num::NonZeroU32;
use std::path::Path as StdPath;
use std::time::{Duration as StdDuration, UNIX_EPOCH};

fn grouped_batch() -> RecordBatch {
    arrow_array::record_batch!(
        ("id", Int32, [1, 2, 3]),
        ("label", Utf8, ["a", "b", "c"]),
        ("value", Int32, [10, 20, 30])
    )
    .unwrap()
}

// Building a grouped table requires a single initial write plus one append so
// cleanup has an expired version whose group manifest/index can be reclaimed.
async fn write_grouped(uri: &str, base: Option<&str>) -> Dataset {
    let batch = grouped_batch();
    let params = WriteParams {
        column_groups: ColumnGroupMode::Fixed(1),
        // Grouped create mints base ids from the high-water mark (the first
        // initial base is 1); the fixture refers to the minted id.
        initial_bases: base.map(|path| vec![BasePath::new(1, path.to_string(), None, false)]),
        skip_auto_cleanup: true,
        ..Default::default()
    };
    let mut dataset = Dataset::write(
        RecordBatchIterator::new([Ok(batch.clone())], batch.schema()),
        uri,
        Some(params),
    )
    .await
    .unwrap();
    if base.is_some() {
        // Register a group whose data and manifest live on the data-only base.
        dataset
            .add_columns_with_groups(
                NewColumnTransform::SqlExpressions(vec![("base_only".into(), "id".into())]),
                None,
                None,
                ColumnGroupSpec {
                    key: ColumnGroupKey {
                        name: "base_group".to_string(),
                        version: "v1".to_string(),
                    },
                    mode: ColumnGroupWriteMode::NewGeneration,
                    columns: vec!["base_only".to_string()],
                    base_id: Some(1),
                },
            )
            .await
            .unwrap();
    }
    if base.is_none() {
        // A second version leaves the initial group manifests on an expired
        // version so cleanup has something to reclaim.
        dataset
            .append(
                RecordBatchIterator::new([Ok(batch.clone())], batch.schema()),
                None,
            )
            .await
            .unwrap();
    }
    dataset
}

async fn write_base_only(uri: &str, base: &str) -> Dataset {
    let batch = grouped_batch();
    let params = WriteParams {
        initial_bases: Some(vec![BasePath::new(7, base.to_string(), None, false)]),
        target_bases: Some(vec![7]),
        skip_auto_cleanup: true,
        ..Default::default()
    };
    let mut dataset = Dataset::write(
        RecordBatchIterator::new([Ok(batch.clone())], batch.schema()),
        uri,
        Some(params),
    )
    .await
    .unwrap();
    dataset
        .append(
            RecordBatchIterator::new([Ok(batch.clone())], batch.schema()),
            None,
        )
        .await
        .unwrap();
    dataset
}

fn files_under(root: &StdPath) -> BTreeSet<String> {
    fn walk(dir: &StdPath, root: &StdPath, out: &mut BTreeSet<String>) {
        let Ok(entries) = std::fs::read_dir(dir) else {
            return;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                walk(&path, root, out);
            } else if let Ok(relative) = path.strip_prefix(root) {
                out.insert(relative.to_string_lossy().into_owned());
            }
        }
    }
    let mut out = BTreeSet::new();
    walk(root, root, &mut out);
    out
}

/// Set a file's modification time in the mocked cleanup clock's epoch.
///
/// `utc_now()` reads `mock_instant` under `cfg(test)`, which starts at
/// `Duration::ZERO`; filesystem times must be expressed in that same epoch for
/// the unverified-retention threshold to compare meaningfully.
fn set_mtime(path: &StdPath, seconds_since_epoch: u64) {
    let file = std::fs::OpenOptions::new().write(true).open(path).unwrap();
    file.set_times(
        std::fs::FileTimes::new()
            .set_modified(UNIX_EPOCH + StdDuration::from_secs(seconds_since_epoch)),
    )
    .unwrap();
}

#[tokio::test]
async fn distributed_cleanup_rejects_grouped_table_with_base_without_deleting() {
    let temp = TempStrDir::default();
    let base = TempStrDir::default();
    let uri = temp.as_str();
    let dataset = write_grouped(uri, Some(base.as_str())).await;
    assert!(!dataset.manifest().column_manifests.is_empty());
    assert!(
        dataset
            .manifest()
            .base_paths
            .values()
            .any(|registered| !registered.is_dataset_root),
        "fixture must register a data-only base"
    );
    let before_root = files_under(StdPath::new(uri));
    let before_base = files_under(StdPath::new(base.as_str()));
    assert!(!before_base.is_empty());

    let policy = CleanupPolicy {
        before_version: Some(dataset.version_id()),
        delete_unverified: true,
        ..Default::default()
    };
    let error = dataset
        .cleanup(policy)
        .plan_distributed(NonZeroU32::new(2).unwrap(), None)
        .await
        .err()
        .unwrap();
    assert!(
        matches!(&error, Error::NotSupported { .. }),
        "expected NotSupported, got {error:?}"
    );
    assert!(
        error.to_string().contains("column groups")
            || error.to_string().contains("data-only base"),
        "unexpected message: {error}"
    );

    // Nothing was removed by planning: the current group manifests, base data
    // and base index/group directories all survive.
    assert_eq!(files_under(StdPath::new(uri)), before_root);
    assert_eq!(files_under(StdPath::new(base.as_str())), before_base);
    assert_eq!(
        Dataset::open(uri).await.unwrap().version_id(),
        dataset.version_id()
    );
}

#[tokio::test]
async fn distributed_cleanup_rejects_root_grouped_table() {
    let temp = TempStrDir::default();
    let uri = temp.as_str();
    let dataset = write_grouped(uri, None).await;
    assert!(!dataset.manifest().column_manifests.is_empty());
    let before = files_under(StdPath::new(uri));

    let policy = CleanupPolicy {
        before_version: Some(dataset.version_id()),
        delete_unverified: true,
        ..Default::default()
    };
    let error = dataset
        .cleanup(policy)
        .plan_distributed(NonZeroU32::new(2).unwrap(), None)
        .await
        .err()
        .unwrap();
    assert!(
        matches!(&error, Error::NotSupported { .. }),
        "expected NotSupported, got {error:?}"
    );
    assert_eq!(files_under(StdPath::new(uri)), before);
}

#[tokio::test]
async fn distributed_cleanup_rejects_data_only_base_without_groups() {
    let temp = TempStrDir::default();
    let base = TempStrDir::default();
    let uri = temp.as_str();
    let dataset = write_base_only(uri, base.as_str()).await;
    assert!(dataset.manifest().column_manifests.is_empty());
    let before_root = files_under(StdPath::new(uri));
    let before_base = files_under(StdPath::new(base.as_str()));

    let policy = CleanupPolicy {
        before_version: Some(dataset.version_id()),
        delete_unverified: true,
        ..Default::default()
    };
    let error = dataset
        .cleanup(policy)
        .plan_distributed(NonZeroU32::new(2).unwrap(), None)
        .await
        .err()
        .unwrap();
    assert!(
        matches!(&error, Error::NotSupported { .. }),
        "expected NotSupported, got {error:?}"
    );
    assert_eq!(files_under(StdPath::new(uri)), before_root);
    assert_eq!(files_under(StdPath::new(base.as_str())), before_base);
}

/// A partial inspection (what the distributed finalizer builds from its scan
/// summary) must fail closed before deleting from a data-only base instead of
/// treating empty retained maps as "nothing is retained".
#[tokio::test]
async fn delete_state_fails_closed_without_base_reference_tracking() {
    let temp = TempStrDir::default();
    let base = TempStrDir::default();
    let uri = temp.as_str();
    let dataset = write_grouped(uri, Some(base.as_str())).await;

    let operation = dataset.cleanup(CleanupPolicy::default());
    let task = CleanupTask::new(&operation, CleanupAction::Execute).unwrap();
    let error = task
        .delete_state(&CleanupInspection::default(), false)
        .err()
        .unwrap();
    assert!(
        matches!(&error, Error::NotSupported { .. }),
        "expected NotSupported, got {error:?}"
    );
    assert!(error.to_string().contains("base"));
}

/// P2-1: `Explain` lists the same base group-manifest candidates that Execute
/// removes, for both verified expired group manifests and aged orphans.
#[tokio::test]
async fn explain_and_execute_agree_on_base_group_manifests() {
    let temp = TempStrDir::default();
    let base = TempStrDir::default();
    let uri = temp.as_str();
    let dataset = write_grouped(uri, Some(base.as_str())).await;
    let current = dataset.version_id();
    let current_manifest_paths = dataset
        .manifest()
        .column_manifests
        .iter()
        .map(|reference| reference.manifest_path.clone())
        .collect::<Vec<_>>();
    let base_manifest_paths = dataset
        .manifest()
        .column_groups
        .iter()
        .filter(|definition| definition.base_id == Some(1))
        .map(|definition| {
            dataset
                .manifest()
                .column_manifests
                .iter()
                .find(|reference| reference.group_id == definition.group_id)
                .expect("every definition has a reference")
                .manifest_path
                .clone()
        })
        .collect::<Vec<_>>();
    assert!(
        !base_manifest_paths.is_empty(),
        "fixture must place a group manifest on the data-only base"
    );

    let manifest_root = StdPath::new(base.as_str()).join("_column_manifests");
    let orphan_dir = manifest_root.join("zz");
    std::fs::create_dir_all(&orphan_dir).unwrap();
    let young_orphan = orphan_dir.join("young.manifest");
    std::fs::write(&young_orphan, b"orphan").unwrap();
    let aged_orphan = orphan_dir.join("aged.manifest");
    std::fs::write(&aged_orphan, b"orphan").unwrap();
    // Cleanup now is day 10; the unverified threshold is day 3. The aged orphan
    // is day 1, while the young orphan keeps its real (future) mtime.
    MockClock::set_system_time(StdDuration::from_secs(10 * 86_400));
    set_mtime(&aged_orphan, 86_400);
    // Default policy: unverified deletion is off, so the young orphan is
    // reported/removed only when it ages past the verification threshold.
    let policy = CleanupPolicy {
        before_version: Some(current),
        ..Default::default()
    };
    let explanation = dataset.cleanup(policy.clone()).explain().await.unwrap();
    assert!(explanation.stats.column_manifests_removed >= 1);
    assert!(
        explanation
            .candidate_files
            .iter()
            .any(|candidate| candidate.path.ends_with("aged.manifest")
                && candidate.kind == CleanupFileKind::GroupManifest
                && candidate.unverified),
        "Explain must list the aged base group manifest: {:?}",
        explanation.candidate_files
    );
    assert!(
        !explanation
            .candidate_files
            .iter()
            .any(|candidate| candidate.path.ends_with("young.manifest")),
        "Explain must not list a young orphan group manifest without delete_unverified"
    );
    assert!(young_orphan.exists(), "Explain must not delete anything");

    let removed = dataset.cleanup(policy).execute().await.unwrap();
    assert_eq!(removed, explanation.stats);
    assert!(!aged_orphan.exists(), "aged orphan should be removed");
    assert!(
        young_orphan.exists(),
        "young orphan must survive delete_unverified=false"
    );

    // Every current group manifest on the base is retained, including any
    // manifest of the root-backed group.
    for relative in &current_manifest_paths {
        if base_manifest_paths.contains(relative) {
            assert!(
                StdPath::new(base.as_str()).join(relative).exists(),
                "retained group manifest {relative} must survive cleanup"
            );
        }
    }
    let reopened = Dataset::open(uri).await.unwrap();
    assert_eq!(reopened.version_id(), current);
    assert_eq!(
        reopened.scan().try_into_batch().await.unwrap().num_rows(),
        3
    );
}

/// P1-1: a verified base group index directory is reclaimed once its version
/// expires, while the current manifest's index directory survives.
#[tokio::test]
async fn base_index_directories_follow_retained_references() {
    let temp = TempStrDir::default();
    let base = TempStrDir::default();
    let uri = temp.as_str();
    let batch = grouped_batch();
    let params = WriteParams {
        column_groups: ColumnGroupMode::Fixed(1),
        initial_bases: Some(vec![BasePath::new(1, base.as_str().to_string(), None, false)]),
        skip_auto_cleanup: true,
        ..Default::default()
    };
    let mut dataset = Dataset::write(
        RecordBatchIterator::new([Ok(batch.clone())], batch.schema()),
        uri,
        Some(params),
    )
    .await
    .unwrap();
    dataset
        .add_columns_with_groups(
            NewColumnTransform::SqlExpressions(vec![("base_only".into(), "id".into())]),
            None,
            None,
            ColumnGroupSpec {
                key: ColumnGroupKey {
                    name: "base_group".to_string(),
                    version: "v1".to_string(),
                },
                mode: ColumnGroupWriteMode::NewGeneration,
                columns: vec!["base_only".to_string()],
                base_id: Some(1),
            },
        )
        .await
        .unwrap();
    dataset
        .create_index_on_base(
            &["base_only"],
            IndexType::BTree,
            Some("base_only_idx".into()),
            &ScalarIndexParams::default(),
            true,
            1,
        )
        .await
        .unwrap();
    // Drop the index so only expired versions still name its base directory:
    // the current manifest must keep the data, not the index files.
    dataset.drop_index("base_only_idx").await.unwrap();
    let current = dataset.version_id();
    let base_path = StdPath::new(base.as_str());
    let index_dirs = std::fs::read_dir(base_path)
        .unwrap()
        .flatten()
        .filter(|entry| entry.path().is_dir())
        .filter(|entry| {
            entry
                .file_name()
                .to_string_lossy()
                .parse::<uuid::Uuid>()
                .is_ok()
        })
        .map(|entry| entry.file_name())
        .collect::<Vec<_>>();
    assert!(
        !index_dirs.is_empty(),
        "fixture must write the base index under a UUID directory"
    );

    let policy = CleanupPolicy {
        before_version: Some(current),
        ..Default::default()
    };
    let explanation = dataset.cleanup(policy.clone()).explain().await.unwrap();
    assert!(
        explanation.stats.index_files_removed >= 1,
        "Explain must include reclaimed base index files: {:?}",
        explanation.stats
    );
    let removed = dataset.cleanup(policy).execute().await.unwrap();
    assert_eq!(removed, explanation.stats);
    for name in &index_dirs {
        assert!(
            !base_path.join(name).exists(),
            "expired base index directory {name:?} should be reclaimed"
        );
    }
    let reopened = Dataset::open(uri).await.unwrap();
    assert_eq!(reopened.version_id(), current);
    assert!(
        reopened
            .load_indices_by_name("base_only_idx")
            .await
            .unwrap()
            .is_empty()
    );
}

/// P2-2: UUID-named directories on a data-only base that are not proven index
/// directories must never be deleted: Blob v2 sidecars and preassigned UUID
/// data-file directories live there too.
#[tokio::test]
async fn base_sweep_preserves_uuid_named_sidecar_and_data_directories() {
    let temp = TempStrDir::default();
    let base = TempStrDir::default();
    let uri = temp.as_str();
    let dataset = write_grouped(uri, Some(base.as_str())).await;
    let current = dataset.version_id();
    let base_path = StdPath::new(base.as_str());

    // Simulates the Blob v2 sidecar directory for a preassigned
    // `{uuid}.lance` data file: `<base>/<uuid>/<blob>.blob`.
    let sidecar_uuid = uuid::Uuid::new_v4();
    let sidecar_dir = base_path.join(sidecar_uuid.to_string());
    std::fs::create_dir_all(&sidecar_dir).unwrap();
    let sidecar_file = sidecar_dir.join("00000000000000000000000000000001.blob");
    std::fs::write(&sidecar_file, b"blob-sidecar").unwrap();
    set_mtime(&sidecar_file, 86_400);

    // Simulates a preassigned data-file target directory created before data
    // is written; it is empty and has no manifest reference.
    let preassigned_uuid = uuid::Uuid::new_v4();
    let preassigned_dir = base_path.join(preassigned_uuid.to_string());
    std::fs::create_dir_all(&preassigned_dir).unwrap();

    let policy = CleanupPolicy {
        before_version: Some(current),
        delete_unverified: true,
        ..Default::default()
    };
    let stats = dataset.cleanup(policy).execute().await.unwrap();
    assert!(
        sidecar_dir.exists(),
        "Blob sidecar directory must survive base index sweep"
    );
    assert!(sidecar_file.exists());
    assert!(
        preassigned_dir.exists(),
        "empty preassigned UUID directory must survive base index sweep"
    );
    let _ = stats;
    assert_eq!(
        Dataset::open(uri).await.unwrap().version_id(),
        current
    );
}

/// P1-1/P2-2: an unreferenced index-only directory (no manifest names its
/// UUID) is unverified: kept while young with `delete_unverified=false`, and
/// reclaimed only when it ages past the verification threshold.
#[tokio::test]
async fn unknown_orphan_index_directory_requires_age_or_delete_unverified() {
    let temp = TempStrDir::default();
    let base = TempStrDir::default();
    let uri = temp.as_str();
    let dataset = write_grouped(uri, Some(base.as_str())).await;
    let current = dataset.version_id();
    let base_path = StdPath::new(base.as_str());
    let orphan_uuid = uuid::Uuid::new_v4();
    let orphan_dir = base_path.join(orphan_uuid.to_string());
    std::fs::create_dir_all(&orphan_dir).unwrap();
    let orphan_index = orphan_dir.join("index.idx");
    std::fs::write(&orphan_index, b"orphan-index").unwrap();
    // Cleanup now is day 10; the unverified threshold is day 3.
    MockClock::set_system_time(StdDuration::from_secs(10 * 86_400));
    set_mtime(&orphan_index, 9 * 86_400);

    // Young orphan: unverified deletion is off, so it must survive.
    let policy = CleanupPolicy {
        before_version: Some(current),
        ..Default::default()
    };
    let explanation = dataset.cleanup(policy.clone()).explain().await.unwrap();
    assert!(
        !explanation
            .candidate_files
            .iter()
            .any(|candidate| candidate.path.ends_with("index.idx")),
        "young unknown index directory must not be a candidate: {:?}",
        explanation.candidate_files
    );
    dataset.cleanup(policy).execute().await.unwrap();
    assert!(orphan_index.exists());

    // Once old enough, the index-only shape plus age makes it an unverified
    // candidate. Explain and Execute agree.
    set_mtime(&orphan_index, 86_400);
    let explanation = dataset.cleanup(CleanupPolicy {
        before_version: Some(current),
        ..Default::default()
    })
    .explain()
    .await
    .unwrap();
    assert!(
        explanation.candidate_files.iter().any(|candidate| {
            candidate.path.ends_with("index.idx")
                && candidate.kind == CleanupFileKind::Index
                && candidate.unverified
                && candidate.size_bytes == b"orphan-index".len() as u64
        }),
        "aged index-only orphan should be a candidate: {:?}",
        explanation.candidate_files
    );
    dataset
        .cleanup(CleanupPolicy {
            before_version: Some(current),
            ..Default::default()
        })
        .execute()
        .await
        .unwrap();
    assert!(!orphan_dir.exists(), "aged index-only orphan should be reclaimed");
}

#[test]
fn base_relative_path_fails_closed_outside_base() {
    let base = Path::parse("tmp/base").unwrap();
    let inside = Path::parse("tmp/base/_column_manifests/ab/hash.manifest").unwrap();
    assert_eq!(
        crate::dataset::cleanup::deletion::base_relative_path(&base, &inside)
            .unwrap()
            .as_ref(),
        "_column_manifests/ab/hash.manifest"
    );
    let outside = Path::parse("tmp/other/_column_manifests/ab/hash.manifest").unwrap();
    let error = crate::dataset::cleanup::deletion::base_relative_path(&base, &outside)
        .unwrap_err();
    assert!(
        error.to_string().contains("outside registered base"),
        "unexpected error: {error}"
    );
}
