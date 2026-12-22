// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! WP7c: multi-segment FM-Index on the column-group layout.
//!
//! A whole-table FM build with `num_segments` > 1 writes one segment per
//! fragment chunk. On the column-group layout those segments may live at the
//! dataset root, on a group's data base, or on an explicit fast base, and each
//! must record its placement, owner, file list, per-file digests and
//! `content_digest` before commit. These tests cover the full path:
//!
//! * commit successful multi-segment FM indexes across root/global, false-base
//!   groups, root-group-owned and explicit-fast placements, and verify the
//!   persisted root section / group objects, reopen, querying and the read-only
//!   index artifact listing;
//! * cleanup protects live base-local and root FM files, then reclaims them
//!   once their versions expire;
//! * a build error on a later segment reclaims every directory it minted and a
//!   retry commits;
//! * the definition-only (empty) FM build path commits on the column-group
//!   layout;
//! * single-segment FM on a base still commits, and the legacy layout keeps
//!   its root-only, digest-less behavior;
//! * invalid placements (true base, non-root group at the root, explicit owner
//!   that does not cover the column, relocation to root/true base) fail with
//!   clear errors and leave no objects behind.

use super::*;
use crate::dataset::cleanup::CleanupPolicy;
use crate::dataset::{CreateColumnGroupSpec, WriteParams};
use crate::index::artifacts::ArtifactWarningCode;
use arrow_array::ArrayRef;
use lance_index::scalar::BuiltinIndexType;
use lance_table::format::{
    BasePath, CONTENT_DIGEST_LEN, ColumnManifest, IndexMetadata, content_digest_of, file_digest,
};
use lance_table::io::column_manifest::read_column_manifest_checked;
use lance_table::io::manifest::read_manifest_indexes;
use std::collections::{HashMap, HashSet};
use std::path::{Path as StdPath, PathBuf};
use tempfile::TempDir;

const ROWS_PER_FRAGMENT: usize = 4;
const FRAGMENTS: usize = 4;
const ROWS: usize = ROWS_PER_FRAGMENT * FRAGMENTS;
const FM_SEGMENTS: usize = 2;

/// Rows whose prefixed text contains `needle`; row 0 is NULL and row 5 is the
/// empty string, so the FM query exercises NULL and empty documents too.
fn needle_rows() -> Vec<i32> {
    (0..ROWS)
        .filter(|row| *row != 0 && row % 3 == 0)
        .map(|row| row as i32)
        .collect()
}

fn text_value(prefix: &str, row: usize) -> Option<String> {
    match row {
        0 => None,
        5 => Some(String::new()),
        row if row % 3 == 0 => Some(format!("{prefix} needle document {row}")),
        row => Some(format!("{prefix} filler text {row}")),
    }
}

fn multi_segment_fm_params() -> ScalarIndexParams {
    ScalarIndexParams::for_builtin(BuiltinIndexType::Fm)
        .with_params(&serde_json::json!({ "num_segments": FM_SEGMENTS }))
}

fn fm_base(base_id: u32, path: &StdPath, is_dataset_root: bool) -> BasePath {
    BasePath::new(
        base_id,
        format!("file://{}", path.display()),
        Some(format!("wp7c-fm-base-{base_id}")),
        is_dataset_root,
    )
}

fn group_spec(name: &str, columns: &[&str], base_id: Option<u32>) -> CreateColumnGroupSpec {
    CreateColumnGroupSpec {
        name: Some(name.to_string()),
        version: Some("v1".to_string()),
        columns: columns.iter().map(|column| column.to_string()).collect(),
        base_id,
    }
}

fn fm_text_columns(prefixes: &[&'static str]) -> Vec<ArrowField> {
    prefixes
        .iter()
        .map(|prefix| ArrowField::new(*prefix, DataType::Utf8, true))
        .collect()
}

/// The columns of the multi-base fixture, in schema order.
const FM_TEXT_COLUMNS: [&str; 6] = [
    "root_text",
    "root_fast_text",
    "base_a_text",
    "fast_text",
    "base_b_text",
    "global_text",
];

/// A grouped (B layout) table with 4 fragments across three groups and four
/// registered bases:
///
/// * `root_group` owns `id`, `root_text`, `root_fast_text` and `global_text`
///   at the dataset root;
/// * `base_a_group` owns `base_a_text` and `fast_text` on false base 1;
/// * `base_b_group` owns `base_b_text` on false base 2;
/// * base 3 is a `true` (`is_dataset_root=true`) base that must never be a
///   write or relocation target.
struct FmFixture {
    dataset: Dataset,
    root: TempDir,
    base1: TempDir,
    base2: TempDir,
    true_base: TempDir,
    root_group: u32,
    base_a_group: u32,
    base_b_group: u32,
    base1_id: u32,
    base2_id: u32,
    true_base_id: u32,
}

impl FmFixture {
    fn uri(&self) -> &str {
        self.root.path().to_str().unwrap()
    }

    /// The local filesystem directory of `uuid`'s index files on `base_id`.
    fn local_index_dir(&self, base_id: Option<u32>, uuid: Uuid) -> PathBuf {
        match base_id {
            None => self.root.path().join("_indices").join(uuid.to_string()),
            Some(base_id) if base_id == self.base1_id => self.base1.path().join(uuid.to_string()),
            Some(base_id) if base_id == self.base2_id => self.base2.path().join(uuid.to_string()),
            Some(base_id) if base_id == self.true_base_id => {
                self.true_base.path().join(uuid.to_string())
            }
            Some(other) => panic!("fixture has no local directory for base {other}"),
        }
    }
}

fn group_id_for_name(dataset: &Dataset, name: &str) -> u32 {
    dataset
        .manifest()
        .column_groups
        .iter()
        .find(|definition| definition.name == name)
        .unwrap_or_else(|| panic!("missing column group {name}"))
        .group_id
}

async fn b_table_fm_fixture() -> FmFixture {
    let root = tempfile::tempdir().unwrap();
    let base1 = tempfile::tempdir().unwrap();
    let base2 = tempfile::tempdir().unwrap();
    let true_base = tempfile::tempdir().unwrap();

    let mut fields = vec![ArrowField::new("id", DataType::Int32, true)];
    fields.extend(fm_text_columns(&FM_TEXT_COLUMNS));
    let schema = Arc::new(ArrowSchema::new(fields));

    let batches = (0..FRAGMENTS)
        .map(|fragment| {
            let rows = fragment * ROWS_PER_FRAGMENT..(fragment + 1) * ROWS_PER_FRAGMENT;
            let ids = Int32Array::from_iter_values(rows.clone().map(|row| row as i32));
            let mut columns = vec![Arc::new(ids) as ArrayRef];
            for column in FM_TEXT_COLUMNS {
                columns.push(Arc::new(StringArray::from_iter(
                    rows.clone().map(|row| text_value(column, row)),
                )) as ArrayRef);
            }
            RecordBatch::try_new(schema.clone(), columns).unwrap()
        })
        .collect::<Vec<_>>();

    let dataset = Dataset::write(
        RecordBatchIterator::new(batches.into_iter().map(Ok), schema),
        root.path().to_str().unwrap(),
        Some(WriteParams {
            max_rows_per_file: ROWS_PER_FRAGMENT,
            column_groups: ColumnGroupMode::Disabled,
            column_group_specs: vec![
                group_spec(
                    "root_group",
                    &["id", "root_text", "root_fast_text", "global_text"],
                    None,
                ),
                group_spec("base_a_group", &["base_a_text", "fast_text"], Some(1)),
                group_spec("base_b_group", &["base_b_text"], Some(2)),
            ],
            initial_bases: Some(vec![
                fm_base(1, base1.path(), false),
                fm_base(2, base2.path(), false),
                fm_base(3, true_base.path(), true),
            ]),
            skip_auto_cleanup: true,
            ..Default::default()
        }),
    )
    .await
    .unwrap();
    assert_eq!(
        dataset.get_fragments().len(),
        FRAGMENTS,
        "fixture must build one fragment per batch so multi-segment FM splits it"
    );

    FmFixture {
        root_group: group_id_for_name(&dataset, "root_group"),
        base_a_group: group_id_for_name(&dataset, "base_a_group"),
        base_b_group: group_id_for_name(&dataset, "base_b_group"),
        base1_id: 1,
        base2_id: 2,
        true_base_id: 3,
        dataset,
        root,
        base1,
        base2,
        true_base,
    }
}

/// Expected placement of one multi-segment FM logical index.
struct FmCase {
    name: &'static str,
    column: &'static str,
    owner: Option<u32>,
    base: Option<u32>,
    /// Group object that must carry the segments; `None` for the root section.
    group_object: Option<u32>,
}

async fn build_all_fm_indices(mut dataset: Dataset, fx: &FmFixture) -> (Dataset, Vec<FmCase>) {
    let params = multi_segment_fm_params();
    let cases = vec![
        FmCase {
            name: "root_fm",
            column: "root_text",
            owner: None,
            base: None,
            group_object: None,
        },
        FmCase {
            name: "root_group_fm",
            column: "root_fast_text",
            owner: Some(fx.root_group),
            base: Some(fx.base1_id),
            group_object: Some(fx.root_group),
        },
        FmCase {
            name: "base_a_fm",
            column: "base_a_text",
            owner: Some(fx.base_a_group),
            base: Some(fx.base1_id),
            group_object: Some(fx.base_a_group),
        },
        FmCase {
            name: "fast_fm",
            column: "fast_text",
            owner: Some(fx.base_a_group),
            base: Some(fx.base2_id),
            group_object: Some(fx.base_a_group),
        },
        FmCase {
            name: "base_b_fm",
            column: "base_b_text",
            owner: Some(fx.base_b_group),
            base: Some(fx.base2_id),
            group_object: Some(fx.base_b_group),
        },
        FmCase {
            name: "global_on_base_fm",
            column: "global_text",
            owner: None,
            base: Some(fx.base1_id),
            group_object: None,
        },
    ];

    // Root/global at the dataset root.
    let created = dataset
        .create_index_builder(&["root_text"], IndexType::Fm, &params)
        .name("root_fm".into())
        .await
        .unwrap();
    assert_fm_metadata(&created, "root_fm", None, None);

    // A root group's index placed on a false base.
    let created = dataset
        .create_group_index(
            fx.root_group,
            &["root_fast_text"],
            IndexType::Fm,
            Some("root_group_fm".into()),
            &params,
            false,
            Some(fx.base1_id),
        )
        .await
        .unwrap();
    assert_fm_metadata(
        &created,
        "root_group_fm",
        Some(fx.root_group),
        Some(fx.base1_id),
    );

    // A non-root group's co-located index on its data base.
    let created = dataset
        .create_group_index(
            fx.base_a_group,
            &["base_a_text"],
            IndexType::Fm,
            Some("base_a_fm".into()),
            &params,
            false,
            Some(fx.base1_id),
        )
        .await
        .unwrap();
    assert_fm_metadata(
        &created,
        "base_a_fm",
        Some(fx.base_a_group),
        Some(fx.base1_id),
    );

    // Explicit fast base: owned by group A, placed on base 2.
    let created = dataset
        .create_group_index(
            fx.base_a_group,
            &["fast_text"],
            IndexType::Fm,
            Some("fast_fm".into()),
            &params,
            false,
            Some(fx.base2_id),
        )
        .await
        .unwrap();
    assert_fm_metadata(
        &created,
        "fast_fm",
        Some(fx.base_a_group),
        Some(fx.base2_id),
    );

    // `create_index_on_base` infers the owner from the complete dependency set.
    let created = dataset
        .create_index_on_base(
            &["base_b_text"],
            IndexType::Fm,
            Some("base_b_fm".into()),
            &params,
            false,
            fx.base2_id,
        )
        .await
        .unwrap();
    assert_fm_metadata(
        &created,
        "base_b_fm",
        Some(fx.base_b_group),
        Some(fx.base2_id),
    );

    // Explicit root/global owner placed on a false base.
    let created = dataset
        .create_index_builder(&["global_text"], IndexType::Fm, &params)
        .name("global_on_base_fm".into())
        .base_id(Some(fx.base1_id))
        .column_group_id(None)
        .await
        .unwrap();
    assert_fm_metadata(&created, "global_on_base_fm", None, Some(fx.base1_id));

    (dataset, cases)
}

/// Every multi-segment FM build returns one of its segments carrying the
/// placement, owner and pinned content identity of the logical index.
fn assert_fm_metadata(created: &IndexMetadata, name: &str, owner: Option<u32>, base: Option<u32>) {
    assert_eq!(created.name, name);
    assert_eq!(created.column_group_id, owner, "{name} owner");
    assert_eq!(created.base_id, base, "{name} base");
    let digest = created
        .content_digest
        .as_deref()
        .unwrap_or_else(|| panic!("{name}: multi-segment FM segment must record content_digest"));
    assert_eq!(digest.len(), CONTENT_DIGEST_LEN);
}

fn files_under(dir: &StdPath) -> Vec<PathBuf> {
    fn walk(dir: &StdPath, out: &mut Vec<PathBuf>) {
        if let Ok(entries) = std::fs::read_dir(dir) {
            for entry in entries.flatten() {
                let path = entry.path();
                if path.is_dir() {
                    walk(&path, out);
                } else {
                    out.push(path);
                }
            }
        }
    }
    let mut out = Vec::new();
    walk(dir, &mut out);
    out
}

async fn assert_full_digests(dataset: &Dataset, segment: &IndexMetadata) {
    let files = segment.files.as_deref().unwrap_or_else(|| {
        panic!(
            "{}: segment {} must persist its file list",
            segment.name, segment.uuid
        )
    });
    assert!(
        !files.is_empty(),
        "{}: multi-segment FM writes files",
        segment.name
    );
    for file in files {
        let digest = file
            .digest
            .as_deref()
            .unwrap_or_else(|| panic!("{}: file {} has no digest", segment.name, file.path));
        assert_eq!(digest.len(), CONTENT_DIGEST_LEN);
    }
    let recorded = segment.content_digest.as_deref().unwrap_or_else(|| {
        panic!(
            "{}: segment {} has no content_digest",
            segment.name, segment.uuid
        )
    });
    assert_eq!(recorded.len(), CONTENT_DIGEST_LEN);
    assert_eq!(
        recorded,
        content_digest_of(files).unwrap().as_slice(),
        "{}: content_digest must match its file list",
        segment.name
    );

    let store = dataset.object_store(segment.base_id).await.unwrap();
    let dir = dataset
        .index_dir_for_base(segment.base_id)
        .unwrap()
        .join(segment.uuid.to_string());
    for file in files {
        let path = dir.clone().join(file.path.as_str());
        let bytes = store.read_one_all(&path).await.unwrap_or_else(|error| {
            panic!(
                "{}: file '{}' must be readable at '{}': {error}",
                segment.name, file.path, path
            )
        });
        assert_eq!(bytes.len() as u64, file.size_bytes);
        assert_eq!(
            file.digest.as_deref(),
            Some(file_digest(&bytes).as_slice()),
            "{}: file digest must be the BLAKE3-256 of stored bytes",
            segment.name
        );
    }
}

/// Assert a segment's files live only on its recorded base (or the root), with
/// matching local directories on disk.
fn assert_segment_placement(fx: &FmFixture, segment: &IndexMetadata) {
    let local_dir = fx.local_index_dir(segment.base_id, segment.uuid);
    assert!(
        local_dir.is_dir(),
        "{}: segment {} must have its local directory at '{}'",
        segment.name,
        segment.uuid,
        local_dir.display()
    );
    for file in segment.files.as_deref().unwrap() {
        assert!(
            local_dir.join(&file.path).is_file(),
            "{}: expected file '{}' under '{}'",
            segment.name,
            file.path,
            local_dir.display()
        );
    }
    if segment.base_id.is_some() {
        let root_dir = fx
            .root
            .path()
            .join("_indices")
            .join(segment.uuid.to_string());
        assert!(
            !root_dir.exists(),
            "{}: base-local segment {} must not also exist under root _indices",
            segment.name,
            segment.uuid
        );
    } else {
        for (label, dir) in [
            ("base 1", fx.base1.path()),
            ("base 2", fx.base2.path()),
            ("true base", fx.true_base.path()),
        ] {
            assert!(
                !dir.join(segment.uuid.to_string()).exists(),
                "{}: root segment {} must not exist on {label}",
                segment.name,
                segment.uuid
            );
        }
    }
}

async fn assert_fm_query(dataset: &Dataset, column: &str, expected: &[i32]) {
    let filter = format!("contains({column}, 'needle')");
    let mut scan = dataset.scan();
    scan.project(&["id"]).unwrap().filter(&filter).unwrap();
    let plan = scan.explain_plan(false).await.unwrap();
    assert!(
        plan.contains("ScalarIndexQuery") && plan.contains("Fm"),
        "expected the FM index in the plan for {column}, got:\n{plan}"
    );
    let batch = scan.try_into_batch().await.unwrap();
    let mut indexed = batch["id"].as_primitive::<Int32Type>().values().to_vec();
    indexed.sort_unstable();
    assert_eq!(indexed, expected, "indexed FM query for {column}");

    let unindexed = dataset
        .scan()
        .use_scalar_index(false)
        .project(&["id"])
        .unwrap()
        .filter(&filter)
        .unwrap()
        .try_into_batch()
        .await
        .unwrap();
    let mut unindexed_ids = unindexed["id"]
        .as_primitive::<Int32Type>()
        .values()
        .to_vec();
    unindexed_ids.sort_unstable();
    assert_eq!(unindexed_ids, expected, "unindexed query for {column}");
}

async fn read_root_indices(dataset: &Dataset) -> Vec<IndexMetadata> {
    read_manifest_indexes(
        dataset.table_state.object_store.as_ref(),
        dataset.manifest_location(),
        dataset.manifest(),
    )
    .await
    .unwrap()
}

async fn read_group_object(dataset: &Dataset, group_id: u32) -> ColumnManifest {
    let reference = dataset
        .manifest()
        .column_manifests
        .iter()
        .find(|reference| reference.group_id == group_id)
        .unwrap_or_else(|| panic!("no column manifest reference for group {group_id}"));
    let (store, path) = crate::dataset::group_manifest_location(
        dataset.table_state.object_store.as_ref(),
        &dataset.table_state.base,
        dataset.manifest(),
        reference,
    )
    .await
    .unwrap();
    read_column_manifest_checked(
        store.as_ref(),
        &path,
        &reference.manifest_path,
        reference.manifest_size,
    )
    .await
    .unwrap()
}

/// Assert one logical index's committed segments: count, placement, owner,
/// digests, non-overlapping full coverage, and storage locations.
async fn assert_fm_case(dataset: &Dataset, fx: &FmFixture, case: &FmCase) {
    let segments = dataset.load_indices_by_name(case.name).await.unwrap();
    assert_eq!(
        segments.len(),
        FM_SEGMENTS,
        "{}: expected {FM_SEGMENTS} segments",
        case.name
    );
    let mut uuids = HashSet::new();
    let mut covered = RoaringBitmap::new();
    for segment in &segments {
        assert!(
            uuids.insert(segment.uuid),
            "{}: duplicate segment uuid {}",
            case.name,
            segment.uuid
        );
        assert_eq!(segment.name, case.name);
        assert_eq!(segment.base_id, case.base, "{} segment base", case.name);
        assert_eq!(
            segment.column_group_id, case.owner,
            "{} segment owner",
            case.name
        );
        let fragments = segment
            .fragment_bitmap
            .as_ref()
            .unwrap_or_else(|| panic!("{}: segment {} has no coverage", case.name, segment.uuid));
        assert!(
            covered.is_disjoint(fragments),
            "{}: segments must cover disjoint fragments",
            case.name
        );
        covered |= fragments.clone();
        assert_full_digests(dataset, segment).await;
        assert_segment_placement(fx, segment);
    }
    assert_eq!(
        covered,
        dataset.table_state.fragment_bitmap.as_ref().clone(),
        "{}: segments must cover every current fragment",
        case.name
    );
    assert_ne!(
        segments[0].content_digest, segments[1].content_digest,
        "{}: segments with different content must pin different digests",
        case.name
    );
}

/// Assert the committed segments are split across persisted storage exactly as
/// ownership requires: root/global in the root index section, group-owned in
/// the owning group's object (on the group's definition base).
async fn assert_persisted_placement(dataset: &Dataset, fx: &FmFixture, cases: &[FmCase]) {
    let root_indices = read_root_indices(dataset).await;
    let mut group_objects: HashMap<u32, ColumnManifest> = HashMap::new();
    for group_id in [fx.root_group, fx.base_a_group, fx.base_b_group] {
        group_objects.insert(group_id, read_group_object(dataset, group_id).await);
    }

    for case in cases {
        let segments = dataset.load_indices_by_name(case.name).await.unwrap();
        match case.group_object {
            None => {
                for segment in &segments {
                    let persisted = root_indices
                        .iter()
                        .find(|index| index.uuid == segment.uuid)
                        .unwrap_or_else(|| {
                            panic!(
                                "{}: segment {} is missing from the persisted root index section",
                                case.name, segment.uuid
                            )
                        });
                    assert_eq!(persisted.files, segment.files, "{} root files", case.name);
                    assert_eq!(
                        persisted.content_digest, segment.content_digest,
                        "{} root digest",
                        case.name
                    );
                    assert_eq!(persisted.base_id, case.base, "{} root base", case.name);
                    assert_eq!(persisted.column_group_id, None, "{} root owner", case.name);
                    for group in group_objects.values() {
                        assert!(
                            !group.indices.iter().any(|index| index.uuid == segment.uuid),
                            "{}: root/global segment {} must not be duplicated in a group object",
                            case.name,
                            segment.uuid
                        );
                    }
                }
            }
            Some(group_id) => {
                let group = group_objects
                    .get(&group_id)
                    .unwrap_or_else(|| panic!("missing group object {group_id}"));
                for segment in &segments {
                    let persisted = group
                        .indices
                        .iter()
                        .find(|index| index.uuid == segment.uuid)
                        .unwrap_or_else(|| {
                            panic!(
                                "{}: segment {} is missing from group {group_id}'s object",
                                case.name, segment.uuid
                            )
                        });
                    assert_eq!(persisted.files, segment.files, "{} group files", case.name);
                    assert_eq!(
                        persisted.content_digest, segment.content_digest,
                        "{} group digest",
                        case.name
                    );
                    assert_eq!(persisted.base_id, case.base, "{} group base", case.name);
                    assert_eq!(
                        persisted.column_group_id,
                        Some(group_id),
                        "{} group owner",
                        case.name
                    );
                    assert!(
                        !root_indices.iter().any(|index| index.uuid == segment.uuid),
                        "{}: group-owned segment {} must not be in the root index section",
                        case.name,
                        segment.uuid
                    );
                }
            }
        }
    }

    // Exact split: only root/global indices in the root section, and each group
    // object carries exactly the indices it owns.
    assert_eq!(
        root_indices.len(),
        2 * FM_SEGMENTS,
        "root index section must carry only root_fm and global_on_base_fm"
    );
    assert_eq!(
        group_objects[&fx.root_group].indices.len(),
        FM_SEGMENTS,
        "root group object must carry only root_group_fm"
    );
    assert_eq!(
        group_objects[&fx.base_a_group].indices.len(),
        2 * FM_SEGMENTS,
        "base_a group object must carry base_a_fm and fast_fm"
    );
    assert_eq!(
        group_objects[&fx.base_b_group].indices.len(),
        FM_SEGMENTS,
        "base_b group object must carry only base_b_fm"
    );
}

async fn assert_index_artifacts(dataset: &Dataset, cases: &[FmCase]) {
    let artifacts = dataset.index_artifacts(None).await.unwrap();
    assert_eq!(artifacts.schema_version, 1);
    assert_eq!(
        artifacts.logical_indices.len(),
        cases.len(),
        "every FM logical index must appear in the artifact listing"
    );
    assert!(
        !artifacts
            .warnings
            .iter()
            .any(|warning| warning.code == ArtifactWarningCode::DigestUnavailable),
        "multi-segment FM segments must expose full content identity: {:?}",
        artifacts.warnings
    );
    for case in cases {
        let logical = artifacts
            .logical_indices
            .iter()
            .find(|index| index.name == case.name)
            .unwrap_or_else(|| panic!("{} missing from artifact listing", case.name));
        assert_eq!(
            logical.column_group_id, case.owner,
            "{} artifact owner",
            case.name
        );
        assert_eq!(logical.base_id, case.base, "{} artifact base", case.name);
        assert_eq!(
            logical.segments.len(),
            FM_SEGMENTS,
            "{} artifact segments",
            case.name
        );
        for segment in &logical.segments {
            assert_eq!(
                segment.base_id, case.base,
                "{} artifact segment base",
                case.name
            );
            assert_eq!(
                segment.content_digest.as_deref().map(str::len),
                Some(64),
                "{} artifact segment digest must be 64 hex chars",
                case.name
            );
            let files = segment
                .files
                .as_deref()
                .unwrap_or_else(|| panic!("{} artifact segment must list files", case.name));
            assert!(
                !files.is_empty(),
                "{} artifact segment must list at least one file",
                case.name
            );
            for file in files {
                assert_eq!(
                    file.digest.as_deref().map(str::len),
                    Some(64),
                    "{} artifact file digest must be 64 hex chars",
                    case.name
                );
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Positive coverage: all ownership/placement combinations
// ---------------------------------------------------------------------------

#[tokio::test]
async fn b_table_multi_segment_fmindex_commits_across_owners_and_false_bases() {
    let mut fx = b_table_fm_fixture().await;
    let (dataset, cases) = build_all_fm_indices(fx.dataset.clone(), &fx).await;
    fx.dataset = dataset;
    let expected = needle_rows();

    let opened = Dataset::open(fx.uri()).await.unwrap();
    for case in &cases {
        assert_fm_case(&opened, &fx, case).await;
        assert_fm_query(&opened, case.column, &expected).await;
    }
    assert_persisted_placement(&opened, &fx, &cases).await;
    assert_index_artifacts(&opened, &cases).await;

    // Replacing a committed multi-segment FM index swaps both segments for
    // freshly minted UUIDs while the old files stay for the old version.
    let before = opened.load_indices_by_name("root_fm").await.unwrap();
    let mut replacing = Dataset::open(fx.uri()).await.unwrap();
    let created = replacing
        .create_index_builder(&["root_text"], IndexType::Fm, &multi_segment_fm_params())
        .name("root_fm".into())
        .replace(true)
        .await
        .unwrap();
    assert_fm_metadata(&created, "root_fm", None, None);
    let after = replacing.load_indices_by_name("root_fm").await.unwrap();
    assert_eq!(after.len(), 2);
    for segment in &after {
        assert_eq!(segment.base_id, None);
        assert_eq!(segment.column_group_id, None);
        assert_full_digests(&replacing, segment).await;
        assert!(
            before.iter().all(|old| old.uuid != segment.uuid),
            "replace must mint fresh segment UUIDs"
        );
    }
    for old in &before {
        let dir = fx.local_index_dir(old.base_id, old.uuid);
        assert!(
            !files_under(&dir).is_empty(),
            "replaced FM segment files must remain for the old version until cleanup"
        );
    }
    assert_fm_query(&replacing, "root_text", &expected).await;
}

// ---------------------------------------------------------------------------
// Cleanup protection and reclamation
// ---------------------------------------------------------------------------

#[tokio::test]
async fn b_table_multi_segment_fmindex_cleanup_protects_then_reclaims() {
    let mut fx = b_table_fm_fixture().await;
    let (dataset, cases) = build_all_fm_indices(fx.dataset.clone(), &fx).await;
    fx.dataset = dataset;
    let uri = fx.uri().to_string();

    let opened = Dataset::open(&uri).await.unwrap();
    let mut live_segments: Vec<IndexMetadata> = Vec::new();
    for case in &cases {
        live_segments.extend(opened.load_indices_by_name(case.name).await.unwrap());
    }
    let expected_files: usize = live_segments
        .iter()
        .map(|segment| segment.files.as_ref().unwrap().len())
        .sum();
    for segment in &live_segments {
        let dir = fx.local_index_dir(segment.base_id, segment.uuid);
        assert!(
            !files_under(&dir).is_empty(),
            "precondition: {} segment {} has files at '{}'",
            segment.name,
            segment.uuid,
            dir.display()
        );
    }

    // A cleanup that keeps the current version must not touch any live FM
    // index file, whether root/global, group-owned, explicit-fast or root-group.
    let current = opened.version_id();
    let policy = CleanupPolicy {
        before_version: Some(current),
        ..Default::default()
    };
    let explanation = opened.cleanup(policy.clone()).explain().await.unwrap();
    let live_uuids: Vec<String> = live_segments
        .iter()
        .map(|segment| segment.uuid.to_string())
        .collect();
    for candidate in &explanation.candidate_files {
        for uuid in &live_uuids {
            assert!(
                !candidate.path.contains(uuid),
                "live FM index file '{}' must not be a cleanup candidate",
                candidate.path
            );
        }
    }
    let stats = opened.cleanup(policy).execute().await.unwrap();
    assert_eq!(
        stats.index_files_removed, 0,
        "cleanup must not remove live FM index files: {stats:?}"
    );
    for segment in &live_segments {
        let dir = fx.local_index_dir(segment.base_id, segment.uuid);
        assert_eq!(
            files_under(&dir).len(),
            segment.files.as_ref().unwrap().len(),
            "{} segment {} must keep every file after cleanup",
            segment.name,
            segment.uuid
        );
    }
    let reopened = Dataset::open(&uri).await.unwrap();
    assert_eq!(reopened.version_id(), current);
    for case in &cases {
        assert_fm_query(&reopened, case.column, &needle_rows()).await;
    }

    // Drop the FM indices and expire their versions: cleanup reclaims both
    // root-resident and base-resident index files.
    let mut dropped = Dataset::open(&uri).await.unwrap();
    for case in &cases {
        dropped.drop_index(case.name).await.unwrap();
    }
    let after_drop = dropped.version_id();
    let policy = CleanupPolicy {
        before_version: Some(after_drop),
        ..Default::default()
    };
    let stats = dropped.cleanup(policy).execute().await.unwrap();
    assert!(
        stats.index_files_removed >= expected_files as u64,
        "expected at least {expected_files} expired FM files reclaimed, removed {}: {stats:?}",
        stats.index_files_removed
    );
    for segment in &live_segments {
        let dir = fx.local_index_dir(segment.base_id, segment.uuid);
        assert!(
            files_under(&dir).is_empty(),
            "expired FM index directory '{}' must be reclaimed",
            dir.display()
        );
        if segment.base_id.is_some() {
            assert!(
                !dir.exists(),
                "expired base FM index directory '{}' must be removed",
                dir.display()
            );
        }
    }
    let reopened = Dataset::open(&uri).await.unwrap();
    assert_eq!(reopened.version_id(), after_drop);
    assert!(reopened.load_indices().await.unwrap().is_empty());
}

// ---------------------------------------------------------------------------
// Build-error reclamation and retry
// ---------------------------------------------------------------------------

#[tokio::test]
async fn b_table_multi_segment_fmindex_failure_reclaims_and_retry_commits() {
    let mut fx = b_table_fm_fixture().await;
    let params = multi_segment_fm_params();
    let root_before = index_dir_names(&fx.dataset).await;
    let base1_before = uuid_dirs(fx.base1.path());
    let base2_before = uuid_dirs(fx.base2.path());

    // Root/global failure on the second segment reclaims every minted root
    // directory; retry commits both segments.
    let progress = Arc::new(FailAfterStage {
        stage: "build_fmindex_partitions",
        skip: 1,
        completed: AtomicUsize::new(0),
    });
    let error = fx
        .dataset
        .create_index_builder(&["root_text"], IndexType::Fm, &params)
        .name("root_fm".into())
        .progress(progress.clone())
        .await
        .unwrap_err();
    assert!(matches!(error, Error::IO { .. }), "{error:?}");
    assert!(
        error
            .to_string()
            .contains("injected failure after index write"),
        "{error}"
    );
    assert_eq!(
        progress.completed.load(Ordering::SeqCst),
        2,
        "the first segment must have been written before the second failed"
    );
    assert_eq!(
        index_dir_names(&fx.dataset).await,
        root_before,
        "a failed root FM build must reclaim its segment directories"
    );
    assert_eq!(uuid_dirs(fx.base1.path()), base1_before);
    assert_eq!(uuid_dirs(fx.base2.path()), base2_before);
    assert!(fx.dataset.load_indices().await.unwrap().is_empty());

    let created = fx
        .dataset
        .create_index_builder(&["root_text"], IndexType::Fm, &params)
        .name("root_fm".into())
        .await
        .unwrap();
    assert_fm_metadata(&created, "root_fm", None, None);
    let root_cases = [FmCase {
        name: "root_fm",
        column: "root_text",
        owner: None,
        base: None,
        group_object: None,
    }];
    for case in &root_cases {
        assert_fm_case(&fx.dataset, &fx, case).await;
    }

    // A base-local explicit-fast failure reclaims only the directories it
    // minted on its base; the root and the other base stay untouched.
    let root_after = index_dir_names(&fx.dataset).await;
    let base1_after = uuid_dirs(fx.base1.path());
    let progress = Arc::new(FailAfterStage {
        stage: "build_fmindex_partitions",
        skip: 1,
        completed: AtomicUsize::new(0),
    });
    let error = fx
        .dataset
        .create_index_builder(&["fast_text"], IndexType::Fm, &params)
        .base_id(Some(fx.base2_id))
        .column_group_id(Some(fx.base_a_group))
        .name("fast_fm".into())
        .progress(progress.clone())
        .await
        .unwrap_err();
    assert!(matches!(error, Error::IO { .. }), "{error:?}");
    assert!(
        error
            .to_string()
            .contains("injected failure after index write"),
        "{error}"
    );
    assert_eq!(progress.completed.load(Ordering::SeqCst), 2);
    assert_eq!(
        uuid_dirs(fx.base2.path()),
        base2_before,
        "a failed base-local FM build must reclaim every segment directory it minted"
    );
    assert_eq!(uuid_dirs(fx.base1.path()), base1_after);
    assert_eq!(index_dir_names(&fx.dataset).await, root_after);
    assert!(
        fx.dataset
            .load_indices_by_name("fast_fm")
            .await
            .unwrap()
            .is_empty()
    );

    let created = fx
        .dataset
        .create_group_index(
            fx.base_a_group,
            &["fast_text"],
            IndexType::Fm,
            Some("fast_fm".into()),
            &params,
            false,
            Some(fx.base2_id),
        )
        .await
        .unwrap();
    assert_fm_metadata(
        &created,
        "fast_fm",
        Some(fx.base_a_group),
        Some(fx.base2_id),
    );
    let fast_case = FmCase {
        name: "fast_fm",
        column: "fast_text",
        owner: Some(fx.base_a_group),
        base: Some(fx.base2_id),
        group_object: Some(fx.base_a_group),
    };
    assert_fm_case(&fx.dataset, &fx, &fast_case).await;
    assert_fm_query(&fx.dataset, "fast_text", &needle_rows()).await;
}

// ---------------------------------------------------------------------------
// Definition-only (empty) build path
// ---------------------------------------------------------------------------

#[tokio::test]
async fn b_table_untrained_multi_segment_fmindex_commits_empty_segment() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let schema = Arc::new(ArrowSchema::new(vec![
        ArrowField::new("id", DataType::Int32, true),
        ArrowField::new("text", DataType::Utf8, true),
    ]));
    let batches = (0..2)
        .map(|fragment| {
            let rows = fragment * 4..(fragment + 1) * 4;
            RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(Int32Array::from_iter_values(rows.clone().map(|r| r as i32)))
                        as ArrayRef,
                    Arc::new(StringArray::from_iter(
                        rows.map(|row| text_value("untrained", row)),
                    )) as ArrayRef,
                ],
            )
            .unwrap()
        })
        .collect::<Vec<_>>();
    let mut dataset = Dataset::write(
        RecordBatchIterator::new(batches.into_iter().map(Ok), schema),
        uri,
        Some(WriteParams {
            max_rows_per_file: 4,
            column_groups: ColumnGroupMode::Fixed(1),
            skip_auto_cleanup: true,
            ..Default::default()
        }),
    )
    .await
    .unwrap();

    // `train(false)` takes the definition-only branch of the multi-segment FM
    // path; it still has to pin a file list and content digest on the B layout.
    let params = multi_segment_fm_params();
    let created = dataset
        .create_index_builder(&["text"], IndexType::Fm, &params)
        .train(false)
        .name("untrained_fm".into())
        .await
        .unwrap();
    assert_fm_metadata(&created, "untrained_fm", None, None);

    let segments = dataset.load_indices_by_name("untrained_fm").await.unwrap();
    assert_eq!(segments.len(), 1, "definition-only FM writes one segment");
    let segment = &segments[0];
    assert_eq!(segment.base_id, None);
    assert_eq!(segment.column_group_id, None);
    assert!(
        segment
            .fragment_bitmap
            .as_ref()
            .is_some_and(RoaringBitmap::is_empty),
        "definition-only FM covers no fragment"
    );
    assert_full_digests(&dataset, segment).await;

    // The table remains readable and a filter on the column falls back to the
    // unindexed rows without error.
    let indexed = dataset
        .scan()
        .filter("contains(text, 'needle')")
        .unwrap()
        .try_into_batch()
        .await
        .unwrap();
    let unindexed = dataset
        .scan()
        .use_scalar_index(false)
        .filter("contains(text, 'needle')")
        .unwrap()
        .try_into_batch()
        .await
        .unwrap();
    assert_eq!(indexed.num_rows(), unindexed.num_rows());

    let opened = Dataset::open(uri).await.unwrap();
    let reopened = opened.load_indices_by_name("untrained_fm").await.unwrap();
    assert_eq!(reopened.len(), 1);
    assert_eq!(reopened[0].files, segment.files);
    assert_eq!(reopened[0].content_digest, segment.content_digest);
}

// ---------------------------------------------------------------------------
// Single-segment FM regression on the column-group layout
// ---------------------------------------------------------------------------

#[tokio::test]
async fn b_table_single_segment_fmindex_on_base_still_commits() {
    let mut fx = b_table_fm_fixture().await;
    let params = ScalarIndexParams::for_builtin(BuiltinIndexType::Fm);
    let created = fx
        .dataset
        .create_index_on_base(
            &["base_a_text"],
            IndexType::Fm,
            Some("single_fm".into()),
            &params,
            false,
            fx.base1_id,
        )
        .await
        .unwrap();
    assert_fm_metadata(
        &created,
        "single_fm",
        Some(fx.base_a_group),
        Some(fx.base1_id),
    );

    let opened = Dataset::open(fx.uri()).await.unwrap();
    let segments = opened.load_indices_by_name("single_fm").await.unwrap();
    assert_eq!(segments.len(), 1, "single-segment FM must not split");
    let segment = &segments[0];
    assert_eq!(segment.base_id, Some(fx.base1_id));
    assert_eq!(segment.column_group_id, Some(fx.base_a_group));
    assert_full_digests(&opened, segment).await;
    assert_segment_placement(&fx, segment);
    assert_fm_query(&opened, "base_a_text", &needle_rows()).await;
}

// ---------------------------------------------------------------------------
// Legacy (L0) layout regression
// ---------------------------------------------------------------------------

#[tokio::test]
async fn l0_multi_segment_fmindex_keeps_legacy_behavior() {
    let dir = tempfile::tempdir().unwrap();
    let base = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let schema = Arc::new(ArrowSchema::new(vec![
        ArrowField::new("id", DataType::Int32, true),
        ArrowField::new("root_text", DataType::Utf8, true),
        ArrowField::new("base_text", DataType::Utf8, true),
        ArrowField::new("single_text", DataType::Utf8, true),
    ]));
    let batches = (0..FRAGMENTS)
        .map(|fragment| {
            let rows = fragment * ROWS_PER_FRAGMENT..(fragment + 1) * ROWS_PER_FRAGMENT;
            RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(Int32Array::from_iter_values(rows.clone().map(|r| r as i32)))
                        as ArrayRef,
                    Arc::new(StringArray::from_iter(
                        rows.clone().map(|row| text_value("root", row)),
                    )) as ArrayRef,
                    Arc::new(StringArray::from_iter(
                        rows.clone().map(|row| text_value("base", row)),
                    )) as ArrayRef,
                    Arc::new(StringArray::from_iter(
                        rows.map(|row| text_value("single", row)),
                    )) as ArrayRef,
                ],
            )
            .unwrap()
        })
        .collect::<Vec<_>>();
    let written = Dataset::write(
        RecordBatchIterator::new(batches.into_iter().map(Ok), schema),
        uri,
        Some(WriteParams {
            max_rows_per_file: ROWS_PER_FRAGMENT,
            skip_auto_cleanup: true,
            ..Default::default()
        }),
    )
    .await
    .unwrap();
    assert!(!written.manifest().has_column_groups());
    let base_id = 1;
    let dataset = Arc::new(written)
        .add_bases(vec![fm_base(base_id, base.path(), false)], None)
        .await
        .unwrap();
    let mut dataset = dataset;
    let params = multi_segment_fm_params();

    // Root multi-segment FM keeps the legacy digest-less metadata.
    dataset
        .create_index_builder(&["root_text"], IndexType::Fm, &params)
        .name("root_fm".into())
        .await
        .unwrap();
    let root_segments = dataset.load_indices_by_name("root_fm").await.unwrap();
    assert_eq!(root_segments.len(), 2);
    for segment in &root_segments {
        assert_eq!(segment.base_id, None);
        assert_eq!(segment.column_group_id, None);
        assert_eq!(segment.content_digest, None, "L0 keeps no content_digest");
        let files = segment.files.as_deref().expect("L0 lists its files");
        assert!(!files.is_empty());
        assert!(files.iter().all(|file| file.digest.is_none()));
    }
    assert_fm_query(&dataset, "root_text", &needle_rows()).await;

    // Base-local multi-segment FM on L0 lists its files from the base and
    // keeps `base_id`, without inventing B-layout digests.
    dataset
        .create_index_on_base(
            &["base_text"],
            IndexType::Fm,
            Some("base_fm".into()),
            &params,
            false,
            base_id,
        )
        .await
        .unwrap();
    let base_segments = dataset.load_indices_by_name("base_fm").await.unwrap();
    assert_eq!(base_segments.len(), 2);
    for segment in &base_segments {
        assert_eq!(segment.base_id, Some(base_id));
        assert_eq!(segment.column_group_id, None);
        assert_eq!(segment.content_digest, None, "L0 keeps no content_digest");
        let files = segment
            .files
            .as_deref()
            .expect("base-local L0 lists its files");
        assert!(
            !files.is_empty(),
            "base-local L0 FM must list files from the base, not the root"
        );
        assert!(files.iter().all(|file| file.digest.is_none()));
    }
    assert_fm_query(&dataset, "base_text", &needle_rows()).await;
    let root_names = index_dir_names(&dataset).await;
    for segment in &base_segments {
        assert!(
            !root_names.contains(&segment.uuid.to_string()),
            "base-local L0 segment must live on the base, not under root _indices"
        );
    }

    // Single-segment L0 FM still commits one root segment.
    dataset
        .create_index_builder(
            &["single_text"],
            IndexType::Fm,
            &ScalarIndexParams::for_builtin(BuiltinIndexType::Fm),
        )
        .name("single_fm".into())
        .await
        .unwrap();
    let single = dataset.load_indices_by_name("single_fm").await.unwrap();
    assert_eq!(single.len(), 1);
    assert_eq!(single[0].base_id, None);
    assert_eq!(single[0].content_digest, None);
    assert_fm_query(&dataset, "single_text", &needle_rows()).await;

    // Reopening the legacy table still reads all three FM indexes.
    let opened = Dataset::open(uri).await.unwrap();
    assert_eq!(
        opened.load_indices_by_name("root_fm").await.unwrap().len(),
        2
    );
    assert_eq!(
        opened.load_indices_by_name("base_fm").await.unwrap().len(),
        2
    );
    assert_eq!(
        opened
            .load_indices_by_name("single_fm")
            .await
            .unwrap()
            .len(),
        1
    );
}

// ---------------------------------------------------------------------------
// Invalid placements, ownership and relocations
// ---------------------------------------------------------------------------

#[tokio::test]
async fn b_table_multi_segment_fmindex_rejects_invalid_placements_and_moves() {
    let mut fx = b_table_fm_fixture().await;
    let params = multi_segment_fm_params();
    let root_before = index_dir_names(&fx.dataset).await;
    let base1_before = uuid_dirs(fx.base1.path());
    let base2_before = uuid_dirs(fx.base2.path());
    let true_before = uuid_dirs(fx.true_base.path());

    // A true (`is_dataset_root=true`) base is never a write target.
    let error = fx
        .dataset
        .create_index_builder(&["base_a_text"], IndexType::Fm, &params)
        .base_id(Some(fx.true_base_id))
        .name("true_base_fm".into())
        .await
        .unwrap_err();
    assert!(matches!(error, Error::InvalidInput { .. }), "{error:?}");
    assert!(
        error.to_string().contains("is_dataset_root=true"),
        "unexpected error: {error}"
    );

    // A non-root group's index cannot be built at the dataset root.
    let error = fx
        .dataset
        .create_index_builder(&["base_a_text"], IndexType::Fm, &params)
        .column_group_id(Some(fx.base_a_group))
        .name("root_placed_group_fm".into())
        .await
        .unwrap_err();
    assert!(matches!(error, Error::InvalidInput { .. }), "{error:?}");
    assert!(
        error.to_string().contains("dataset root"),
        "unexpected error: {error}"
    );
    assert!(
        error.to_string().contains("base 1") || error.to_string().contains("is_dataset_root=false"),
        "unexpected error: {error}"
    );

    // An explicit owner must cover the indexed column's complete dependency set.
    let error = fx
        .dataset
        .create_index_builder(&["root_text"], IndexType::Fm, &params)
        .base_id(Some(fx.base1_id))
        .column_group_id(Some(fx.base_a_group))
        .name("cross_group_fm".into())
        .await
        .unwrap_err();
    assert!(matches!(error, Error::InvalidInput { .. }), "{error:?}");
    assert!(
        error
            .to_string()
            .contains("is not a member of column group"),
        "unexpected error: {error}"
    );

    // Nothing was written by any rejected request.
    assert_eq!(index_dir_names(&fx.dataset).await, root_before);
    assert_eq!(uuid_dirs(fx.base1.path()), base1_before);
    assert_eq!(uuid_dirs(fx.base2.path()), base2_before);
    assert_eq!(uuid_dirs(fx.true_base.path()), true_before);
    assert!(fx.dataset.load_indices().await.unwrap().is_empty());

    // After a valid build, a non-root group's index still cannot be relocated
    // to the root or to a true base.
    let created = fx
        .dataset
        .create_group_index(
            fx.base_a_group,
            &["base_a_text"],
            IndexType::Fm,
            Some("base_a_fm".into()),
            &params,
            false,
            Some(fx.base1_id),
        )
        .await
        .unwrap();
    assert_fm_metadata(
        &created,
        "base_a_fm",
        Some(fx.base_a_group),
        Some(fx.base1_id),
    );
    let error = fx
        .dataset
        .move_index_to_root("base_a_fm")
        .await
        .unwrap_err();
    assert!(matches!(error, Error::InvalidInput { .. }), "{error:?}");
    assert!(
        error.to_string().contains("non-root column group"),
        "unexpected error: {error}"
    );
    let error = fx
        .dataset
        .move_index_to_base("base_a_fm", fx.true_base_id)
        .await
        .unwrap_err();
    assert!(matches!(error, Error::InvalidInput { .. }), "{error:?}");
    assert!(
        error.to_string().contains("is_dataset_root=true"),
        "unexpected error: {error}"
    );
    let after = fx.dataset.load_indices_by_name("base_a_fm").await.unwrap();
    assert_eq!(after.len(), 2);
    for segment in &after {
        assert_eq!(segment.base_id, Some(fx.base1_id));
        assert_eq!(segment.column_group_id, Some(fx.base_a_group));
    }
    assert!(
        fx.local_index_dir(Some(fx.base1_id), after[0].uuid)
            .is_dir()
    );
}

/// A B-layout multi-segment FM build that loses a concurrent commit race
/// reclaims every directory it minted and leaves the winner intact.
#[tokio::test]
async fn b_table_multi_segment_fmindex_commit_conflict_reclaims_loser_directories() {
    let fx = b_table_fm_fixture().await;
    let uri = fx.uri().to_string();
    let read_version = fx.dataset.version_id();
    let mut winner = fx.dataset.checkout_version(read_version).await.unwrap();
    let mut loser = fx.dataset.checkout_version(read_version).await.unwrap();
    let params = multi_segment_fm_params();

    let first = winner
        .create_index_on_base(
            &["base_a_text"],
            IndexType::Fm,
            Some("base_a_fm".into()),
            &params,
            false,
            fx.base1_id,
        )
        .await
        .unwrap();
    assert_fm_metadata(
        &first,
        "base_a_fm",
        Some(fx.base_a_group),
        Some(fx.base1_id),
    );
    let base_dirs_before = uuid_dirs(fx.base1.path());
    assert_eq!(base_dirs_before.len(), 2, "winner minted two segment dirs");

    let loser_error = loser
        .create_index_on_base(
            &["base_a_text"],
            IndexType::Fm,
            Some("base_a_fm".into()),
            &params,
            false,
            fx.base1_id,
        )
        .await
        .unwrap_err();
    assert!(
        matches!(loser_error, Error::RetryableCommitConflict { .. }),
        "second multi-segment FM create_index should be retryable, got {loser_error:?}"
    );
    assert_eq!(
        uuid_dirs(fx.base1.path()),
        base_dirs_before,
        "the rejected multi-segment FM build must reclaim its minted segment directories"
    );
    let committed = winner.load_indices_by_name("base_a_fm").await.unwrap();
    assert_eq!(committed.len(), 2);
    let opened = Dataset::open(&uri).await.unwrap();
    assert_eq!(
        opened
            .load_indices_by_name("base_a_fm")
            .await
            .unwrap()
            .len(),
        2
    );
    assert_fm_query(&opened, "base_a_text", &needle_rows()).await;
}
