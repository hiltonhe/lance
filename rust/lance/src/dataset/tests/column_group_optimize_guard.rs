// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Optimize maintenance on the B (column-group) layout:
//!
//! * the public distributed `plan_optimize_indices` / `commit_optimize_indices`
//!   entry points must apply the same placement guard as
//!   `Dataset::optimize_indices`, and the guard must respect `index_names`;
//! * root/global indexes (which the guard allows on B tables) must still be
//!   optimizable: covering FTS rebuilds and split scalar merges have to pin the
//!   new files' digests and content digest before the B-layout commit.

use std::sync::Arc;

use arrow_array::{ArrayRef, Int32Array, RecordBatch, RecordBatchIterator, StringArray};
use arrow_schema::{DataType, Field as ArrowField, Schema as ArrowSchema};
use lance_index::IndexType;
use lance_index::optimize::OptimizeOptions;
use lance_index::scalar::{FullTextSearchQuery, InvertedIndexParams, ScalarIndexParams};
use lance_table::format::{BasePath, IndexMetadata, content_digest_of};
use tempfile::tempdir;
use uuid::Uuid;

use crate::Dataset;
use crate::dataset::{ColumnGroupMode, CreateColumnGroupSpec, WriteParams};
use crate::index::DatasetIndexExt;
use crate::index::optimize::{IndexSegmentResult, commit_optimize_indices, plan_optimize_indices};

const ROWS: usize = 8;

fn spec(name: &str, columns: &[&str], base_id: Option<u32>) -> CreateColumnGroupSpec {
    CreateColumnGroupSpec {
        name: Some(name.to_string()),
        version: Some("v1".to_string()),
        columns: columns.iter().map(|column| (*column).to_string()).collect(),
        base_id,
    }
}

fn int_schema() -> Arc<ArrowSchema> {
    Arc::new(ArrowSchema::new(vec![
        ArrowField::new("id", DataType::Int32, false),
        ArrowField::new("val", DataType::Int32, true),
        ArrowField::new("spare", DataType::Int32, true),
    ]))
}

fn int_batch(schema: &Arc<ArrowSchema>, offset: i32) -> RecordBatch {
    let ids = (0..ROWS as i32).map(|row| offset + row).collect::<Vec<_>>();
    let vals = ids.iter().map(|id| id * 10).collect::<Vec<_>>();
    let spares = vec![42; ROWS];
    RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int32Array::from_iter_values(ids)) as ArrayRef,
            Arc::new(Int32Array::from_iter_values(vals)) as ArrayRef,
            Arc::new(Int32Array::from_iter_values(spares)) as ArrayRef,
        ],
    )
    .unwrap()
}

/// A grouped B table (one group `g` owning every int column on false base 1)
/// with `fragments` fragments of `ROWS` rows each.
async fn int_b_table(uri: &str, base: &std::path::Path, fragments: usize) -> Dataset {
    let schema = int_schema();
    let batches = (0..fragments)
        .map(|fragment| int_batch(&schema, (fragment * ROWS) as i32))
        .collect::<Vec<_>>();
    Dataset::write(
        RecordBatchIterator::new(batches.into_iter().map(Ok), schema),
        uri,
        Some(WriteParams {
            max_rows_per_file: ROWS,
            column_groups: ColumnGroupMode::Disabled,
            column_group_specs: vec![spec("g", &["id", "val", "spare"], Some(1))],
            initial_bases: Some(vec![BasePath::new(
                1,
                format!("file://{}", base.display()),
                Some("base-1".into()),
                false,
            )]),
            skip_auto_cleanup: true,
            ..Default::default()
        }),
    )
    .await
    .unwrap()
}

fn text_schema() -> Arc<ArrowSchema> {
    Arc::new(ArrowSchema::new(vec![
        ArrowField::new("id", DataType::Int32, false),
        ArrowField::new("text", DataType::Utf8, false),
    ]))
}

fn text_batch(schema: &Arc<ArrowSchema>, offset: i32) -> RecordBatch {
    let ids = (0..ROWS as i32).map(|row| offset + row).collect::<Vec<_>>();
    let words = (0..ROWS)
        .map(|row| {
            if row % 2 == 0 {
                "alpha".to_string()
            } else {
                "beta".to_string()
            }
        })
        .collect::<Vec<_>>();
    RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int32Array::from_iter_values(ids)) as ArrayRef,
            Arc::new(StringArray::from(words)) as ArrayRef,
        ],
    )
    .unwrap()
}

/// A grouped B table with text + id owned by group `g` on false base 1.
async fn text_b_table(uri: &str, base: &std::path::Path, fragments: usize) -> Dataset {
    let schema = text_schema();
    let batches = (0..fragments)
        .map(|fragment| text_batch(&schema, (fragment * ROWS) as i32))
        .collect::<Vec<_>>();
    Dataset::write(
        RecordBatchIterator::new(batches.into_iter().map(Ok), schema),
        uri,
        Some(WriteParams {
            max_rows_per_file: ROWS,
            column_groups: ColumnGroupMode::Disabled,
            column_group_specs: vec![spec("g", &["id", "text"], Some(1))],
            enable_stable_row_ids: true,
            initial_bases: Some(vec![BasePath::new(
                1,
                format!("file://{}", base.display()),
                Some("base-1".into()),
                false,
            )]),
            skip_auto_cleanup: true,
            ..Default::default()
        }),
    )
    .await
    .unwrap()
}

async fn index_named(dataset: &Dataset, name: &str) -> IndexMetadata {
    let mut indices = dataset.load_indices_by_name(name).await.unwrap();
    assert_eq!(indices.len(), 1, "index '{name}' should have one segment");
    indices.remove(0)
}

fn assert_b_root_digests(segment: &IndexMetadata) {
    assert_eq!(segment.base_id, None, "root index stays on the root");
    assert_eq!(
        segment.column_group_id, None,
        "root index stays root/global"
    );
    let files = segment
        .files
        .as_deref()
        .expect("a B-layout segment persists its file list");
    assert!(!files.is_empty());
    assert!(
        files.iter().all(|file| file
            .digest
            .as_ref()
            .is_some_and(|digest| digest.len() == 32)),
        "B-layout files must carry 32-byte digests"
    );
    assert_eq!(
        segment.content_digest.as_deref(),
        Some(content_digest_of(files).unwrap().as_slice()),
        "the content digest must match the pinned files"
    );
}

/// The public distributed planning and commit entry points must enforce the
/// same placement guard as `Dataset::optimize_indices`, while an explicit
/// `index_names` selection may still optimize an allowed root/global index on a
/// table that also has a placed index.
#[tokio::test]
async fn distributed_optimize_refuses_placed_indexes_and_honors_index_names() {
    let dir = tempdir().unwrap();
    let base = tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let mut dataset = int_b_table(uri, base.path(), 2).await;
    let group_id = dataset
        .list_column_groups()
        .unwrap()
        .into_iter()
        .find(|group| group.name.as_deref() == Some("g"))
        .unwrap()
        .group_id;

    // A placed group-owned index on base 1 and a root/global index.
    let placed = dataset
        .create_group_index(
            group_id,
            &["val"],
            IndexType::BTree,
            Some("placed_idx".to_string()),
            &ScalarIndexParams::default(),
            false,
            None,
        )
        .await
        .unwrap();
    assert_eq!(placed.base_id, Some(1));
    assert_eq!(placed.column_group_id, Some(group_id));
    let global = dataset
        .create_index(
            &["id"],
            IndexType::BTree,
            Some("global_idx".to_string()),
            &ScalarIndexParams::default(),
            false,
        )
        .await
        .unwrap();
    assert_eq!(global.base_id, None);
    assert_eq!(global.column_group_id, None);

    // New rows leave work for both indexes.
    let schema = int_schema();
    dataset
        .append(
            RecordBatchIterator::new([Ok(int_batch(&schema, 16))], schema),
            None,
        )
        .await
        .unwrap();

    // Default selection (all indices) must refuse because a placed index is in
    // scope, on both the local and the public distributed plan entry points.
    let error = dataset
        .optimize_indices(&OptimizeOptions::default())
        .await
        .unwrap_err();
    assert!(
        matches!(error, lance_core::Error::NotSupported { .. }),
        "{error}"
    );
    let error = plan_optimize_indices(&dataset, &OptimizeOptions::default())
        .await
        .unwrap_err();
    assert!(
        matches!(error, lance_core::Error::NotSupported { .. }),
        "{error}"
    );

    // Naming only the placed index is still refused.
    let options = OptimizeOptions::default().index_names(vec!["placed_idx".to_string()]);
    let error = plan_optimize_indices(&dataset, &options).await.unwrap_err();
    assert!(
        matches!(error, lance_core::Error::NotSupported { .. }),
        "{error}"
    );

    // Naming only the allowed root/global index must work even though the
    // table also carries a placed index (the guard must honor index_names).
    let options = OptimizeOptions::default().index_names(vec!["global_idx".to_string()]);
    let plan = plan_optimize_indices(&dataset, &options).await.unwrap();
    assert!(!plan.tasks.is_empty(), "the named global index needs work");
    let mut task_results = Vec::new();
    for task in &plan.tasks {
        if let Some(result) = task.execute(&dataset).await.unwrap() {
            task_results.push(result);
        }
    }
    let mut results = Vec::new();
    for merge in &plan.merges {
        if let Some(result) = merge.execute(&dataset, &task_results).await.unwrap() {
            results.push(result);
        }
    }
    assert!(
        !results.is_empty(),
        "the planned optimize must produce a segment"
    );
    commit_optimize_indices(&mut dataset, results, &options)
        .await
        .unwrap();
    let after = index_named(&dataset, "global_idx").await;
    assert_b_root_digests(&after);
    let placed_after = index_named(&dataset, "placed_idx").await;
    assert_eq!(
        placed_after.uuid, placed.uuid,
        "the unselected placed index must not be rewritten"
    );

    // The public commit entry point must also refuse a result that touches a
    // placed index: both a placed output segment and a neutral segment that
    // replaces a placed source.
    let placed_now = index_named(&dataset, "placed_idx").await;
    let placed_result = IndexSegmentResult {
        plan_id: Uuid::new_v4(),
        read_version: dataset.version_id(),
        group: 0,
        segment: placed_now.clone(),
        replaces: vec![placed_now.uuid],
    };
    let error = commit_optimize_indices(
        &mut dataset,
        vec![placed_result],
        &OptimizeOptions::default(),
    )
    .await
    .unwrap_err();
    assert!(
        matches!(error, lance_core::Error::NotSupported { .. }),
        "{error}"
    );

    let mut neutral = placed_now.clone();
    neutral.uuid = Uuid::new_v4();
    neutral.base_id = None;
    neutral.column_group_id = None;
    let neutral_result = IndexSegmentResult {
        plan_id: Uuid::new_v4(),
        read_version: dataset.version_id(),
        group: 0,
        segment: neutral,
        replaces: vec![placed_now.uuid],
    };
    let error = commit_optimize_indices(
        &mut dataset,
        vec![neutral_result],
        &OptimizeOptions::default(),
    )
    .await
    .unwrap_err();
    assert!(
        matches!(error, lance_core::Error::NotSupported { .. }),
        "replacing a placed source must be refused: {error}"
    );
    assert_eq!(
        index_named(&dataset, "placed_idx").await.uuid,
        placed_now.uuid,
        "refused commits leave the placed index untouched"
    );

    // Sanity: the two indexes still answer their queries.
    let mut scanner = dataset.scan();
    scanner.filter("val = 10").unwrap();
    let count = scanner.try_into_stream().await.unwrap();
    futures::pin_mut!(count);
    let mut rows = 0;
    use futures::TryStreamExt;
    while let Some(batch) = count.try_next().await.unwrap() {
        rows += batch.num_rows();
    }
    assert_eq!(rows, 1, "the placed index's rows remain queryable");
}

/// A covering FTS rebuild on a B table's root/global index must pin the new
/// files' digests before commit; otherwise the commit rejects the stale or
/// missing content digest.
#[tokio::test]
async fn covering_fts_rebuild_on_b_root_index_commits_with_digests() {
    let dir = tempdir().unwrap();
    let base = tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let mut dataset = text_b_table(uri, base.path(), 2).await;
    let params = InvertedIndexParams::default().with_covering_columns(vec!["id".into()]);
    let created = dataset
        .create_index(
            &["text"],
            IndexType::Inverted,
            Some("fts_idx".to_string()),
            &params,
            false,
        )
        .await
        .unwrap();
    assert_b_root_digests(&created);
    assert!(!created.covering_fields.is_empty());

    // Deleting a row from a covered fragment changes its deletion file, so the
    // stored covering population goes stale and forces the covering-FTS
    // rebuild path during optimize. (New fragments alone are not in the
    // segment's population.)
    dataset.delete("id = 1").await.unwrap();
    assert!(
        dataset
            .load_indices_by_name("fts_idx")
            .await
            .unwrap()
            .iter()
            .any(|segment| crate::index::fts_covering::needs_rescan(&dataset, segment)),
        "the covering population must be stale before optimize"
    );

    dataset
        .optimize_indices(&OptimizeOptions::default())
        .await
        .expect("covering FTS rebuild on a B root/global index must commit");

    let rebuilt = index_named(&dataset, "fts_idx").await;
    assert_b_root_digests(&rebuilt);
    assert_eq!(
        rebuilt.fragment_bitmap.as_ref().map(|bitmap| bitmap.len()),
        Some(dataset.get_fragments().len() as u64),
        "the rebuilt covering index must cover every fragment"
    );
    assert!(
        !crate::index::fts_covering::needs_rescan(&dataset, &rebuilt),
        "the rebuilt population must be current"
    );

    let result = dataset
        .scan()
        .project(&["id"])
        .unwrap()
        .full_text_search(FullTextSearchQuery::new("alpha".to_string()))
        .unwrap()
        .limit(Some(64), None)
        .unwrap()
        .try_into_batch()
        .await
        .unwrap();
    let mut ids = result["id"]
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap()
        .values()
        .to_vec();
    ids.sort_unstable();
    assert_eq!(ids, vec![0, 2, 4, 6, 8, 10, 12, 14]);
}

/// A bounded split optimize on a B table's root/global scalar index merges
/// task outputs; the merged segment must pin digests before commit.
#[tokio::test]
async fn split_scalar_merge_on_b_root_index_commits_with_digests() {
    let dir = tempdir().unwrap();
    let base = tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let mut dataset = int_b_table(uri, base.path(), 4).await;
    let params = ScalarIndexParams::default();
    let created = dataset
        .create_index_builder(&["id"], IndexType::BTree, &params)
        .name("global_idx".to_string())
        .fragments(vec![0, 1])
        .await
        .unwrap();
    assert_b_root_digests(&created);
    assert_eq!(
        created.fragment_bitmap.as_ref().unwrap().len(),
        2,
        "the initial index covers the first two fragments"
    );

    let options = OptimizeOptions::merge(2).max_rows_per_task(Some(4));
    let plan = plan_optimize_indices(&dataset, &options).await.unwrap();
    assert!(
        plan.tasks.len() >= 2,
        "bounded split must produce at least two build tasks: {:?}",
        plan.tasks
    );
    assert!(
        plan.merges
            .iter()
            .any(|merge| !merge.old_segments.is_empty() || !plan.tasks.is_empty()),
        "bounded split must merge task outputs"
    );

    dataset.optimize_indices(&options).await.unwrap();

    let merged = index_named(&dataset, "global_idx").await;
    assert_b_root_digests(&merged);
    assert_eq!(
        merged.fragment_bitmap.as_ref().map(|bitmap| bitmap.len()),
        Some(4),
        "the split merge must cover every fragment"
    );
    let mut scanner = dataset.scan();
    scanner.filter("id >= 0").unwrap();
    let mut rows = 0;
    use futures::TryStreamExt;
    futures::pin_mut!(scanner);
    let mut stream = scanner.try_into_stream().await.unwrap();
    while let Some(batch) = stream.try_next().await.unwrap() {
        rows += batch.num_rows();
    }
    assert_eq!(rows, 32);
}

/// The local `Dataset::optimize_indices` entry point must honor `index_names`
/// as well: selecting only a root/global index stays allowed even when the
/// table also carries a placed index.
#[tokio::test]
async fn local_optimize_honors_index_names_with_a_placed_index() {
    let dir = tempdir().unwrap();
    let base = tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let mut dataset = int_b_table(uri, base.path(), 2).await;
    let group_id = dataset
        .list_column_groups()
        .unwrap()
        .into_iter()
        .find(|group| group.name.as_deref() == Some("g"))
        .unwrap()
        .group_id;
    let placed = dataset
        .create_group_index(
            group_id,
            &["val"],
            IndexType::BTree,
            Some("placed_idx".to_string()),
            &ScalarIndexParams::default(),
            false,
            None,
        )
        .await
        .unwrap();
    let global = dataset
        .create_index(
            &["id"],
            IndexType::BTree,
            Some("global_idx".to_string()),
            &ScalarIndexParams::default(),
            false,
        )
        .await
        .unwrap();
    let schema = int_schema();
    dataset
        .append(
            RecordBatchIterator::new([Ok(int_batch(&schema, 16))], schema),
            None,
        )
        .await
        .unwrap();

    // Naming only the root/global index must work; the placed index is left
    // untouched.
    let named = OptimizeOptions::default().index_names(vec!["global_idx".to_string()]);
    dataset.optimize_indices(&named).await.unwrap();
    assert_b_root_digests(&index_named(&dataset, "global_idx").await);
    assert_ne!(
        index_named(&dataset, "global_idx").await.uuid,
        global.uuid,
        "the named global index must be optimized"
    );
    assert_eq!(
        index_named(&dataset, "placed_idx").await.uuid,
        placed.uuid,
        "the unselected placed index must not be rewritten"
    );

    // Default selection includes the placed index and is refused.
    let error = dataset
        .optimize_indices(&OptimizeOptions::default())
        .await
        .unwrap_err();
    assert!(
        matches!(error, lance_core::Error::NotSupported { .. }),
        "{error}"
    );
    assert_eq!(index_named(&dataset, "placed_idx").await.uuid, placed.uuid);
}
