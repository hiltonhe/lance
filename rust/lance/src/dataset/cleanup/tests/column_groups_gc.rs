// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! WP7a: base-aware reference protection, orphan grace and explicit cleanup
//! for the scheme-B column-group layout.
//!
//! These tests exercise the cleanup side of the A1 rules: references collected
//! from definitions/refs/group objects protect group objects and indices on
//! every base, missing evidence fails closed, and unknown objects are only
//! reclaimed with age or an explicit `delete_unverified` request.

use super::*;
use crate::dataset::CommitBuilder;
use crate::dataset::{
    ColumnGroupKey, ColumnGroupMode, ColumnGroupSpec, ColumnGroupWriteMode, NewColumnTransform,
};
use lance_table::format::IndexFile;
use lance_table::transaction::action::{
    Action, AddIndexSegment, AddIndexSegmentParts, CompositeOperation, DropIndex, FieldRef, Ref,
    UserStep,
};
use std::collections::BTreeSet;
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

async fn write_root_grouped(uri: &str) -> Dataset {
    let batch = grouped_batch();
    let params = WriteParams {
        column_groups: ColumnGroupMode::Fixed(1),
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

async fn write_base_grouped(uri: &str, base: &str) -> Dataset {
    let batch = grouped_batch();
    let params = WriteParams {
        column_groups: ColumnGroupMode::Fixed(1),
        initial_bases: Some(vec![BasePath::new(7, base.to_string(), None, false)]),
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
                base_id: Some(7),
            },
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

fn set_mtime(path: &StdPath, seconds_since_epoch: u64) {
    let file = std::fs::OpenOptions::new().write(true).open(path).unwrap();
    file.set_times(
        std::fs::FileTimes::new()
            .set_modified(UNIX_EPOCH + StdDuration::from_secs(seconds_since_epoch)),
    )
    .unwrap();
}

fn group_owned_index_action(uuid: Uuid, group_id: u32, fragment_id: u64, file_len: u64) -> Action {
    Action::AddIndexSegment(
        AddIndexSegment::try_new_unchecked(AddIndexSegmentParts {
            uuid,
            name: "root_owned_idx".into(),
            fields: vec![FieldRef::Committed(0)],
            covering_fields: Vec::new(),
            index_details: Some(
                prost_types::Any::from_msg(&lance_index::pbold::BTreeIndexDetails::default())
                    .unwrap()
                    .into(),
            ),
            index_version: 1,
            covered_fragments: Some(vec![Ref::Committed(fragment_id)]),
            files: vec![IndexFile {
                path: "index.idx".into(),
                size_bytes: file_len,
                file_metadata_size_bytes: None,
                digest: Some(vec![0x41; 32]),
            }],
            base: None,
            column_group: Some(Ref::Committed(u64::from(group_id))),
            created_at: None,
            dataset_version: None,
            clustering_id: None,
            metadata: Default::default(),
            data_change: false,
            minor_version: 0,
        })
        .unwrap(),
    )
}

/// A root group's co-located index is stored in the group object, not the root
/// index section. Cleanup must still protect its `_indices/<uuid>/` directory
/// while the group references it, and reclaim it once it is dropped.
#[tokio::test]
async fn root_group_owned_index_is_protected_until_dropped() {
    let temp = TempStrDir::default();
    let uri = temp.as_str();
    let dataset = write_root_grouped(uri).await;
    let group_id = dataset
        .manifest()
        .column_groups
        .iter()
        .find(|definition| definition.field_ids.contains(&0))
        .expect("field 0 must belong to a group")
        .group_id;
    let fragment_id = dataset.manifest().fragments[0].id;

    let index_uuid = Uuid::new_v4();
    let index_dir = StdPath::new(uri)
        .join("_indices")
        .join(index_uuid.to_string());
    std::fs::create_dir_all(&index_dir).unwrap();
    let index_file = index_dir.join("index.idx");
    std::fs::write(&index_file, b"root-group-index").unwrap();

    let transaction = Transaction::new(
        dataset.manifest.version,
        Operation::CompositeOperation(CompositeOperation::new(vec![UserStep::new(
            "add_root_group_index",
            vec![group_owned_index_action(
                index_uuid,
                group_id,
                fragment_id,
                b"root-group-index".len() as u64,
            )],
        )])),
        None,
    );
    let committed = CommitBuilder::new(Arc::new(dataset))
        .with_experimental_composite_operations(true)
        .execute(transaction)
        .await
        .unwrap();

    // Precondition: the index is owned by the group and stored at the root;
    // the root index section does not name it.
    let owned = committed
        .load_indices_by_name("root_owned_idx")
        .await
        .unwrap();
    assert_eq!(owned.len(), 1);
    assert_eq!(owned[0].column_group_id, Some(group_id));
    assert_eq!(owned[0].base_id, None);
    let reference = committed
        .manifest()
        .column_manifests
        .iter()
        .find(|reference| reference.group_id == group_id)
        .expect("group reference");
    assert_eq!(reference.has_indices, Some(true));

    // Aggressive cleanup (delete_unverified) must keep the referenced index.
    let current = committed.version_id();
    let policy = CleanupPolicy {
        before_version: Some(current),
        delete_unverified: true,
        ..Default::default()
    };
    committed.cleanup(policy).execute().await.unwrap();
    assert!(
        index_file.exists(),
        "a root group-owned index referenced by the current group object must survive cleanup"
    );
    let reopened = Dataset::open(uri).await.unwrap();
    assert_eq!(reopened.version_id(), current);
    assert_eq!(
        reopened
            .load_indices_by_name("root_owned_idx")
            .await
            .unwrap()
            .len(),
        1
    );

    // Dropping the group-owned index drops the reference; the next cleanup
    // reclaims the directory through the verified-expired path.
    let drop_txn = Transaction::new(
        reopened.manifest.version,
        Operation::CompositeOperation(CompositeOperation::new(vec![UserStep::new(
            "drop_root_group_index",
            vec![Action::DropIndex(
                DropIndex::try_new("root_owned_idx").unwrap(),
            )],
        )])),
        None,
    );
    let dropped = CommitBuilder::new(Arc::new(reopened))
        .with_experimental_composite_operations(true)
        .execute(drop_txn)
        .await
        .unwrap();
    let after_drop = dropped.version_id();
    dropped
        .cleanup(CleanupPolicy {
            before_version: Some(after_drop),
            ..Default::default()
        })
        .execute()
        .await
        .unwrap();
    assert!(
        !index_file.exists(),
        "the dropped root group-owned index directory should be reclaimed"
    );
    let reopened = Dataset::open(uri).await.unwrap();
    assert_eq!(reopened.version_id(), after_drop);
    assert!(
        reopened
            .load_indices_by_name("root_owned_idx")
            .await
            .unwrap()
            .is_empty()
    );
}

/// A missing group object of a retained (or retained-by-history) old manifest
/// is not proof that its objects are unreferenced. Cleanup must abort without
/// deleting anything instead of skipping the manifest as "removed".
#[tokio::test]
async fn cleanup_refuses_to_skip_a_manifest_whose_group_object_is_missing() {
    let temp = TempStrDir::default();
    let uri = temp.as_str();
    let dataset = write_root_grouped(uri).await;
    let root = StdPath::new(uri);
    let current = dataset.version_id();

    // Delete exactly the group objects of version 1: current refs name the
    // version-2 objects (a different fragment list), so everything else is
    // version 1's.
    let current_refs: BTreeSet<String> = dataset
        .manifest()
        .column_manifests
        .iter()
        .map(|reference| reference.manifest_path.clone())
        .collect();
    let mut removed = 0usize;
    for relative in files_under(&root) {
        if !relative.starts_with("_column_manifests/") || current_refs.contains(&relative) {
            continue;
        }
        std::fs::remove_file(root.join(&relative)).unwrap();
        removed += 1;
    }
    assert!(
        removed >= 1,
        "fixture must have version-1 group objects distinct from version 2"
    );
    let before = files_under(&root);

    let error = dataset
        .cleanup(CleanupPolicy {
            before_version: Some(current),
            delete_unverified: true,
            ..Default::default()
        })
        .execute()
        .await
        .expect_err("cleanup must not skip a manifest whose group object is missing");
    assert!(
        error.is_not_found() || error.to_string().contains("column-group"),
        "unexpected cleanup error: {error:?}"
    );
    assert_eq!(
        files_under(&root),
        before,
        "a failed cleanup must not delete any file"
    );
    let reopened = Dataset::open(uri).await.unwrap();
    assert_eq!(reopened.version_id(), current);
    assert_eq!(
        reopened.scan().try_into_batch().await.unwrap().num_rows(),
        6
    );
}

/// Orphan group objects and index-only directories are retained by default and
/// only removed when explicitly requested (`delete_unverified`) or once they
/// age past the existing unverified threshold.
#[tokio::test]
async fn orphan_group_artifacts_need_age_or_explicit_delete_unverified() {
    let temp = TempStrDir::default();
    let base = TempStrDir::default();
    let uri = temp.as_str();
    let dataset = write_base_grouped(uri, base.as_str()).await;
    let current = dataset.version_id();
    let base_path = StdPath::new(base.as_str());
    let root = StdPath::new(uri);
    let base_manifest_files: BTreeSet<String> = dataset
        .manifest()
        .column_groups
        .iter()
        .filter(|definition| definition.base_id == Some(7))
        .filter_map(|definition| {
            dataset
                .manifest()
                .column_manifests
                .iter()
                .find(|reference| reference.group_id == definition.group_id)
                .map(|reference| reference.manifest_path.clone())
        })
        .collect();
    assert!(
        !base_manifest_files.is_empty(),
        "fixture must place a group object on the data-only base"
    );

    // Young orphans on root and base: an unknown group manifest and an
    // index-only directory that no manifest names.
    let root_orphan = root.join("_column_manifests/zz/root_young.manifest");
    std::fs::create_dir_all(root_orphan.parent().unwrap()).unwrap();
    std::fs::write(&root_orphan, b"root-orphan").unwrap();
    let root_index = root.join("_indices").join(Uuid::new_v4().to_string());
    std::fs::create_dir_all(&root_index).unwrap();
    let root_index_file = root_index.join("index.idx");
    std::fs::write(&root_index_file, b"root-index-orphan").unwrap();

    let base_orphan = base_path.join("_column_manifests/zz/base_young.manifest");
    std::fs::create_dir_all(base_orphan.parent().unwrap()).unwrap();
    std::fs::write(&base_orphan, b"base-orphan").unwrap();
    let base_index = base_path.join(Uuid::new_v4().to_string());
    std::fs::create_dir_all(&base_index).unwrap();
    let base_index_file = base_index.join("index.idx");
    std::fs::write(&base_index_file, b"base-index-orphan").unwrap();

    // Default policy: everything young survives.
    dataset
        .cleanup(CleanupPolicy {
            before_version: Some(current),
            ..Default::default()
        })
        .execute()
        .await
        .unwrap();
    for path in [
        &root_orphan,
        &root_index_file,
        &base_orphan,
        &base_index_file,
    ] {
        assert!(
            path.exists(),
            "young orphan {} must survive the default policy",
            path.display()
        );
    }
    for relative in &base_manifest_files {
        assert!(
            base_path.join(relative).exists(),
            "referenced base group object {relative} must survive"
        );
    }

    // Explicit cleanup (`delete_unverified`) reclaims the young orphans.
    dataset
        .cleanup(CleanupPolicy {
            before_version: Some(current),
            delete_unverified: true,
            ..Default::default()
        })
        .execute()
        .await
        .unwrap();
    assert!(!root_orphan.exists());
    assert!(!root_index.exists());
    assert!(!base_orphan.exists());
    assert!(!base_index.exists());
    // References still protect the current group objects, data and index.
    for relative in &base_manifest_files {
        assert!(
            base_path.join(relative).exists(),
            "referenced base group object {relative} must still survive the explicit sweep"
        );
    }
    let reopened = Dataset::open(uri).await.unwrap();
    assert_eq!(reopened.version_id(), current);
    assert_eq!(
        reopened.scan().try_into_batch().await.unwrap().num_rows(),
        3
    );
}

/// Referenced base group objects, base group-owned indices and data files are
/// protected from even an aggressive (`delete_unverified`) cleanup while the
/// current manifest names them.
#[tokio::test]
async fn aggressive_cleanup_keeps_referenced_base_groups_indices_and_data() {
    let temp = TempStrDir::default();
    let base = TempStrDir::default();
    let uri = temp.as_str();
    let mut dataset = write_base_grouped(uri, base.as_str()).await;
    dataset
        .create_index_on_base(
            &["base_only"],
            IndexType::BTree,
            Some("base_only_idx".into()),
            &ScalarIndexParams::default(),
            true,
            7,
        )
        .await
        .unwrap();
    let current = dataset.version_id();
    let base_path = StdPath::new(base.as_str());
    let root = StdPath::new(uri);

    // Every object the current version references must survive, while objects
    // of expired versions are reclaimed in the same pass.
    let mut referenced: Vec<std::path::PathBuf> = Vec::new();
    for definition in &dataset.manifest().column_groups {
        let reference = dataset
            .manifest()
            .column_manifests
            .iter()
            .find(|reference| reference.group_id == definition.group_id)
            .expect("every definition has a reference");
        let directory = match definition.base_id {
            Some(7) => base_path.to_path_buf(),
            None => root.to_path_buf(),
            other => panic!("unexpected group base {other:?}"),
        };
        referenced.push(directory.join(&reference.manifest_path));
    }
    // Index files live in UUID-named directories on the base (and the root
    // `_indices` namespace). Every current index directory file must survive.
    let before_base = files_under(base_path);
    let before_root = files_under(root);
    let index_dir_files: Vec<std::path::PathBuf> = before_base
        .iter()
        .filter(|relative| {
            relative
                .split('/')
                .next()
                .and_then(|name| Uuid::parse_str(name).ok())
                .is_some()
        })
        .map(|relative| base_path.join(relative))
        .chain(
            before_root
                .iter()
                .filter(|relative| relative.starts_with("_indices/"))
                .map(|relative| root.join(relative)),
        )
        .collect();
    assert!(
        index_dir_files
            .iter()
            .any(|path| path.starts_with(base_path) && path.is_file()),
        "fixture must have index files on the base: {index_dir_files:?}"
    );
    referenced.extend(index_dir_files);
    for fragment in dataset.manifest().fragments.iter() {
        for file in &fragment.files {
            let path = match file.base_id {
                Some(7) => base_path.join(&file.path),
                None => root.join("data").join(&file.path),
                other => panic!("unexpected data base {other:?}"),
            };
            referenced.push(path);
        }
    }
    assert!(
        referenced
            .iter()
            .any(|path| path.to_string_lossy().contains("_column_manifests/")),
        "fixture must reference group objects"
    );
    for path in &referenced {
        assert!(
            path.exists(),
            "fixture object {} must exist",
            path.display()
        );
    }

    let policy = CleanupPolicy {
        before_version: Some(current),
        delete_unverified: true,
        ..Default::default()
    };
    let explanation = dataset.cleanup(policy.clone()).explain().await.unwrap();
    let removed = dataset.cleanup(policy).execute().await.unwrap();
    assert_eq!(removed, explanation.stats);

    for path in &referenced {
        assert!(
            path.exists(),
            "referenced object {} must survive aggressive cleanup",
            path.display()
        );
    }
    let reopened = Dataset::open(uri).await.unwrap();
    assert_eq!(reopened.version_id(), current);
    assert_eq!(
        reopened
            .load_indices_by_name("base_only_idx")
            .await
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        reopened.scan().try_into_batch().await.unwrap().num_rows(),
        3
    );
}

/// Orphan grace on a base group object: a young orphan is kept even with
/// `delete_unverified=false`, while an orphan aged past the existing
/// unverified threshold is reclaimed and reported identically by Explain and
/// Execute.
#[tokio::test]
async fn aged_base_group_orphan_is_reclaimed_after_the_grace_period() {
    let temp = TempStrDir::default();
    let base = TempStrDir::default();
    let uri = temp.as_str();
    let dataset = write_base_grouped(uri, base.as_str()).await;
    let current = dataset.version_id();
    let base_path = StdPath::new(base.as_str());
    let orphan = base_path.join("_column_manifests/zz/aged.manifest");
    std::fs::create_dir_all(orphan.parent().unwrap()).unwrap();
    std::fs::write(&orphan, b"aged-orphan").unwrap();
    // Cleanup now is day 10; the unverified threshold is day 3.
    MockClock::set_system_time(StdDuration::from_secs(10 * 86_400));
    set_mtime(&orphan, 86_400);

    let policy = CleanupPolicy {
        before_version: Some(current),
        ..Default::default()
    };
    let explanation = dataset.cleanup(policy.clone()).explain().await.unwrap();
    assert!(
        explanation.candidate_files.iter().any(|candidate| {
            candidate.path.ends_with("aged.manifest")
                && candidate.kind == CleanupFileKind::GroupManifest
                && candidate.unverified
        }),
        "Explain must list the aged base group orphan: {:?}",
        explanation.candidate_files
    );
    let removed = dataset.cleanup(policy).execute().await.unwrap();
    assert_eq!(removed, explanation.stats);
    assert!(!orphan.exists());
    assert_eq!(Dataset::open(uri).await.unwrap().version_id(), current);
}

/// A publish that fails before submitting the manifest is confirmed
/// `NotPublished`: the group objects it created must be reclaimed (per base),
/// while pre-existing/retained objects are untouched and a later retry works.
#[tokio::test]
async fn failed_publish_reclaims_only_the_group_objects_it_created() {
    let fixture = MockDatasetFixture::try_new().unwrap();
    let batch = grouped_batch();
    let params = WriteParams {
        column_groups: ColumnGroupMode::Fixed(1),
        skip_auto_cleanup: true,
        store_params: Some(fixture.os_params()),
        commit_handler: Some(Arc::new(RenameCommitHandler)),
        ..Default::default()
    };
    let mut dataset = Dataset::write(
        RecordBatchIterator::new([Ok(batch.clone())], batch.schema()),
        &fixture.dataset_path,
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
    let dataset_root = StdPath::new(fixture.tmpdir.as_str()).join("my_db");
    let manifests_dir = dataset_root.join("_column_manifests");
    let before_manifests = files_under(&manifests_dir);
    let before_version = Dataset::open(&fixture.dataset_path)
        .await
        .unwrap()
        .version_id();
    assert!(
        before_manifests.len() >= 3,
        "fixture must have group objects for several groups: {before_manifests:?}"
    );

    // Let the first group-object write succeed and fail the second, so a
    // partial publish has something to reclaim.
    let put_attempts = Arc::new(AtomicUsize::new(0));
    let attempts = put_attempts.clone();
    fixture.mock_store.policy.lock().unwrap().set_before_policy(
        "fail_second_group_object_write",
        Arc::new(move |operation, path| {
            if operation.starts_with("put") && path.as_ref().contains("_column_manifests/") {
                let attempt = attempts.fetch_add(1, Ordering::SeqCst);
                if attempt >= 1 {
                    return Err(Error::io("injected column-group object write failure"));
                }
            }
            Ok(())
        }),
    );

    let mut dataset = fixture.open().await.unwrap();
    let error = dataset
        .append(
            RecordBatchIterator::new([Ok(batch.clone())], batch.schema()),
            None,
        )
        .await
        .expect_err("the injected group-object write failure must fail the commit");
    assert!(
        error
            .to_string()
            .contains("injected column-group object write failure")
            || error.to_string().contains("injected"),
        "unexpected error: {error:?}"
    );
    assert!(
        put_attempts.load(Ordering::SeqCst) >= 2,
        "fixture must have attempted at least two group-object writes"
    );
    let after_manifests = files_under(&manifests_dir);
    assert_eq!(
        after_manifests, before_manifests,
        "a NotPublished publish must reclaim the group object it created and keep every retained object"
    );
    // Retained objects are still readable and the version did not advance.
    let reopened = Dataset::open(&fixture.dataset_path).await.unwrap();
    assert_eq!(reopened.version_id(), before_version);
    assert_eq!(
        reopened.scan().try_into_batch().await.unwrap().num_rows(),
        6
    );

    // A retry after clearing the failure publishes normally and writes the
    // missing group objects again.
    fixture
        .mock_store
        .policy
        .lock()
        .unwrap()
        .clear_before_policy("fail_second_group_object_write");
    let mut retried = fixture.open().await.unwrap();
    retried
        .append(
            RecordBatchIterator::new([Ok(batch.clone())], batch.schema()),
            None,
        )
        .await
        .unwrap();
    assert_eq!(retried.version_id(), before_version + 1);
    let after_retry = files_under(&manifests_dir);
    assert!(
        after_retry.len() > before_manifests.len(),
        "retry must write the new group objects: before={before_manifests:?} after={after_retry:?}"
    );
}
