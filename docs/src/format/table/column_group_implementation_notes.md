# Column-Group Manifest: Implementation Notes (Unstable)

This page records the implementation status that accompanies the
[format specification](column_group_manifest.md). It is not part of the stable
format contract.

## Read paths

| API | Behavior |
|---|---|
| `Dataset::open` | Reassembles every group; the in-memory manifest is complete. |
| `ProjectedDataset::open(uri, columns)` | Loads only groups intersecting `columns`; read-only. |
| `LazyDataset::open(uri)` | Reads only the root manifest; loads groups per scan. |
| `Dataset::open_lazy(uri)` | Convenience wrapper for `LazyDataset::open`. |
| `DatasetBuilder::load_lazy()` | Configurable root-only open (version/session/options/branches). |
| `DatasetBuilder::load_projected(columns)` | Configurable projection-scoped open; same settings as `load()`. |
| `LazyDataset::scan_with_filter` | Filter columns must be part of the scan projection. |
| `ProjectedDataset::scan_with_filter` | Same contract as the lazy variant. |

Projection-scoped scans narrow the schema to the requested columns. A filter on
any other column fails during planning instead of reading absent files as nulls.

## Metadata cost (measured)

The root manifest message and one group dominate a projected open. Measured on
a 64-fragment fixture (`root_metadata_composition`):

| Fixture | Root message | of which schema | One group | Full open | Projected open |
|---|---:|---:|---:|---:|---:|
| 544 columns | 21.4 KB | 18.3 KB (85%) | 42.3 KB | 299 KB | **63.7 KB (4.7×)** |
| 1,056 columns | 40.9 KB | 35.7 KB (87%) | 42.3 KB | 451 KB | **83.2 KB (5.4×)** |

Two consequences:

- The **group object**, not the schema, is the largest part of a projected read
  at this width. Its size is driven by the number of files per fragment: one
  singleton file per added column means eight file entries for an eight-column
  group. Writing one file per group would cut both the group object and the
  data-file count by roughly the same factor.
- The **schema** is 85–87% of the root message and grows with the column count.
  `lance.column_groups.shard_schema=true` moves the field definitions into the
  group objects and leaves an ordered top-level directory in the root (see
  below).

The inline transaction in the manifest object is not read when a dataset is
opened (the reader fetches the manifest message range), so moving it out of line
does not change open cost.

## Schema sharding

Set `lance.column_groups.shard_schema=true` on a grouped dataset. The next
commit writes the root manifest with an ordered top-level `schema_directory`
and no field definitions; each column-group manifest carries the definitions of
its own fields. The split is by top-level field: a group's `fields` is the flat,
pre-order list of its top-level fields and all their descendants, and the root
directory lists one `(name, id)` per top-level field. The commit sets
`FLAG_COLUMN_GROUP_SCHEMA`, so a reader that does not understand the layout
refuses the dataset.

- `Dataset::open` loads every group and assembles the full schema. Total bytes
  are similar to the unsharded layout; the root object itself shrinks.
- `ProjectedDataset` and `LazyDataset` resolve column names through the
  directory and assemble only the projected fields. On the 544-column fixture
  the root manifest object drops from 45,959 B to 10,126 B, the root message
  from 21,394 B to 2,063 B, and a projected open from 63,741 B to 52,658 B.
  The remaining cost is the group's file table, which consolidation reduces.
- Dictionary-encoded schemas keep the unsharded layout: their dictionaries are
  populated from the manifest object before groups are read.
- A later `add_columns`, `compact_files`, or `drop_columns` keeps the sharded
  layout; the directory and the group definitions are rebuilt from the schema
  each commit.

## Nested columns

Group membership is decided on **top-level** fields: a group's `field_ids` and
the root `schema_directory` only ever list top-level ids. Data files record
physical column ids, so a struct or list file stores its leaf ids (`s.a`, `s.b`)
rather than `s`. Before a file is placed, its ids are mapped to the top-level
field that owns them:

- a file covering a single top-level field moves into that field's group, even
  when the field is a struct or list;
- a file covering fields from several groups stays in the root, as before;
- a file naming a dropped column or spilled lineage stays in the root.

The mapping needs the field tree, so a group that owns a struct or list carries
its field definitions (`ColumnManifest.fields`) even when schema sharding is off.
Flat groups keep the legacy empty-`fields` layout, so the persisted bytes of a
flat table are unchanged. `compact_files` consolidation and `regroup` use the
same mapping, so a nested group is merged and repacked like a flat one.

Every top-level field ends up in a group, including one with no data file: an
all-null column added as metadata has nothing to derive a group from, so the
first split packs any field the files do not cover into the remaining room (or a
new group). A sharded root's `schema_directory` therefore always resolves.

## Write paths

- Creating a table with `ColumnGroupMode::Auto` or `ColumnGroupMode::Fixed`
  writes one file per group while the rows are being written: the writer opens
  one file per group (plus a root file for blob and spilled lineage), and the
  fragmentation loop closes them together so all files of a fragment share
  their rows. The commit places each file in its group, and the create-time
  regroup finds nothing to rewrite.
- Appends and compaction/update rewrites to a grouped table reuse the persisted
  groups, so their new fragments are one file per group as well; a rewrite no
  longer needs the post-commit regrouping pass to rebuild the layout. Writes
  that cannot be grouped (V1 files, dictionary-typed columns, a fixed output
  file name, target bases, overwrite) keep the single-file path.
- A table created without rows has no fragments to anchor its groups, so its
  create commit persists no group refs. The first write derives the groups from
  the width stored in `lance.column_groups.pack_size`, so it still produces one
  file per group instead of one all-column file that the commit would place in
  a single group covering every column.
- A derived layout that would open more than
  `MAX_COLUMN_GROUP_FILES_PER_FRAGMENT` (256) data files per fragment is
  rejected with an error instead of falling back to one all-column file. An
  existing layout is always honored, even if it predates the limit, so
  maintenance never silently stops writing the groups it was given. An explicit
  `Dataset::regroup_column_groups()` is held to the same limit. Schema evolution
  through `add_columns` adds groups through the commit split rather than the
  writer, so it can still produce a layout above the limit; later writes honor
  it, and an explicit regroup cannot shrink it because regrouping only splits
  groups.
- `add_columns` uses `Operation::MergeDelta` on grouped data and keeps refs.
  A single call that adds columns from several groups writes one file per
  group, so no file spans groups and none falls back to the root.
- `compaction` rewrites fragments and runs `regroup_columns` automatically. That
  pass keeps the persisted group width: it only repacks files whose fields span
  groups. Splitting an oversized (anchored) group is left to the explicit
  `Dataset::regroup_column_groups()`, which targets the configured width.
- `update` rewrites fragments and runs `regroup_columns` when it would otherwise
  drop the groups.
- A plain table keeps all-column files until an explicit
  `Dataset::regroup_column_groups()`; `WriteParams::regroup_column_groups` asks
  an append or overwrite to run that pass after its commit.
- `add_columns_with_groups` places one batch in a business-named group: the new
  fields carry `lance.column_group` / `lance.column_group_version` metadata, the
  commit split joins or creates the group by that key, and a legacy unkeyed
  `add_columns` never fills a named group (it opens anonymous groups instead).
  One group per call is supported for now.
- A group's data files can be written to a registered base by setting
  `ColumnGroupSpec::base_id`; the group object stays at the dataset root and
  readers resolve each data file through its `DataFile::base_id`. This is the
  multi-OSS placement path.
  The multi-base test uses local `file://` bases by default and switches to
  external object stores when `LANCE_OSS_BASE_1` / `LANCE_OSS_BASE_2` are set
  (`oss://bucket/prefix` for the Aliyun OSS provider).
- P2 adds `Dataset::list_column_groups`, `drop_column_group`, and
  `name_column_group`. Drop goes through `drop_columns`; naming only changes
  field metadata and commits a projection.
- `Dataset::move_column_group` copies an existing group's data files to another
  registered base and commits the new paths/base ids with a no-value-change
  merge. Co-located group indices follow in a second commit: their files are
  copied to the target base and their `IndexMetadata::base_id` is updated.
  Root/global indices stay in place. The old objects remain for time travel and
  are removed by normal GC.
- Index entries use fragment ids/row addresses, not data-file paths, so moving
  a group's data files to another base does not invalidate its index; the
  reader resolves the moved file through `DataFile::base_id`.
- P3a can copy index files to a registered base (`create_index_on_base` /
  `move_index_to_base`) and set `IndexMetadata::base_id`.
- P3b/P3c add `indices` to `ColumnManifest`: a group's manifest is written on
  its data base and owns the index metadata whose files/fields are colocated;
  `load_all_indices` merges root global indices with group-local ones. Root
  manifests keep only global indices. Group indices are carried across later
  commits, follow `move_column_group`, and are removed by `drop_index`.
- Blob files, spilled-lineage files, and files with unknown/dropped field ids
  stay in the root and are never moved into a group.
- A manually written multi-file fragment (one file per group) is covered by a
  test.

## Consolidation

Every `add_columns` backfill appends one file per fragment, so a table that adds
columns one at a time accumulates many small files per group. An explicit
`compact_files` call consolidates them: when a column group holds at least
`CompactionOptions::max_data_files_per_column_group` files in a fragment
(default 8), its files are repacked into one file for that group. The repack
keeps rows, fragment ids, deletion files, overlays, and index coverage
(`data_change: false`) and reads only that group's columns.

The threshold is also a dataset config key,
`lance.compaction.max_data_files_per_column_group`; `none` disables
consolidation. Writes never consolidate on their own: the flush happens when the
application calls `compact_files`, so the caller controls when the additional
I/O happens. A group with one file is never rewritten.

## Cleanup / GC

Cleanup lists `_column_manifests/`, records refs from retained and expiring
manifests, and deletes objects that no retained manifest references. Objects
referenced only by expiring manifests are deleted as verified files; orphaned
objects follow the normal unverified-age rule. Removal counts are exposed as
`RemovalStats::column_manifests_removed`.

## Compatibility

- Raw readers fail closed on a grouped root.
- Branch and shallow clone of grouped data are refused.
- Restore is group-aware.
- Java, Python, namespace, and CLI round-trips are covered; Java/Python require
  `LANCE_ENABLE_UNSTABLE_COLUMN_GROUP_MANIFEST=1` for release builds.
- Non-primary `base_id` is refused.

## Group width at creation

`WriteParams::column_groups` selects the width for a table created in
`WriteMode::Create`:

- `Disabled` (default): no `pack_size` config is written.
- `Auto`: derives a width from the schema with
  `default_column_group_pack_size`; the width is a power of two that targets
  about 16 groups, narrowed when the average top-level column expands into many
  physical columns, and clamped to 8..128.
- `Fixed(n)`: uses `n` top-level columns per group.

The value is persisted as `lance.column_groups.pack_size`. Creation also runs
the post-write regroup, so the initial all-column files are rewritten into
files of the chosen width instead of staying in one anchored group. The mode
is ignored for appends and overwrites; changing the config on an existing
dataset only affects groups created later, not the already-materialized ones.

## Python entry points

- `lance.write_dataset(..., column_groups="auto" | "disabled" | <positive int>)`
  forwards the creation mode above; an integer width is passed as
  `ColumnGroupMode::Fixed(n)`. `initial_bases` registers the target bases.
- `lance.write_dataset(..., regroup_column_groups=True)` forwards the post-write
  regroup option. On overwrite of a grouped table this re-applies the persisted
  group layout; without it the overwrite writes all-column fragments and drops
  the group refs. The grouped append writer already aligns new fragments to
  existing groups.
- `LanceDataset.add_columns_with_groups` accepts SQL-expression dicts, batch
  UDFs, or `ReaderLike` inputs (the reader path uses `add_columns_from_reader`
  with a `ColumnGroupSpec`); `base_id` selects a registered target base.
- `LanceDataset.add_columns_with_group_specs` accepts `ColumnGroupSpec` objects
  (or mappings) and writes several groups in one commit, preserving the input
  schema order. Every new column must be assigned to exactly one group.
- `LanceDataset.list_column_groups()` reports each group's `base_id` (`None`
  for primary storage) in addition to names, fields, and manifest location.
- `LanceDataset.create_index(..., base_id=N)` and
  `LanceDataset.create_scalar_index(..., base_id=N)` write index files and
  metadata to a registered base (the Python equivalent of
  `create_index_on_base`). If the indexed column belongs to a column group,
  `base_id` must match the group's base.
- `LanceDataset.regroup_column_groups()` rewrites fragments that span groups and
  returns `None` or `{"fragments", "files_added", "files_removed"}`.

## Java entry points

- `Dataset.write()` / `WriteParams.Builder` accept `columnGroups(ColumnGroupMode)`
  (`disabled`, `auto`, or `fixed(width)`) for CREATE and
  `regroupColumnGroups(boolean)` for the post-write regroup pass.
- `Dataset.addColumnsWithGroupSpecs(SqlExpressions | ArrowArrayStream,
  List<ColumnGroupSpec>, Optional<Long>)` writes several groups in one atomic
  commit. `ColumnGroupSpec` carries `name`, `version`, mode
  (`NEW_GENERATION`/`APPEND`/`ENSURE`) and an optional `baseId`; every new
  column must be assigned to exactly one group.
- `Dataset.listColumnGroups()` returns `ColumnGroupInfo` objects (with optional
  `name`, `version`, `baseId`, field names/ids, manifest path/size).
  `dropColumnGroup`, `nameColumnGroup`, `moveColumnGroup` and
  `regroupColumnGroups()` expose the lifecycle operations; the latter returns
  `Optional<RegroupMetrics>`. Moving a group to another base performs data and
  index relocation as two idempotent commits; if interrupted, call
  `moveColumnGroup` again, and note that root/global indices stay in place.
- `IndexOptions.Builder.withBaseId(int)` writes index files and metadata to a
  registered base, mirroring Rust `create_index_on_base`; for a grouped column
  the base must match the group's base.

## Defaults

Two defaults are intentionally not enabled:

1. **Eager open remains the default.** `Dataset` has synchronous manifest
   accessors; making it lazy by default would change the meaning of
   `manifest()`, `count_rows`, and every maintenance API. The root-only view is
   explicit (`LazyDataset`).
2. **The writer still writes one all-column file per fragment.** A true
   group-aware writer needs a multi-writer fragment abstraction; the design
   review recommends doing that only after the format/proto/flag review settles.
   Post-write regroup is the opt-in bridge.

## Verification

- `lance`: 11,156 passed
- `lance-table`: 1,690 passed
- `lance-tools`: 33 passed
- `lance-namespace-impls`: 483 passed
- Java grouped roundtrip: passed with the unstable flag
- Python grouped pickle: passed with the unstable flag
- `dataset_column_groups`: 30 e2e + 2 ignored large fixtures
