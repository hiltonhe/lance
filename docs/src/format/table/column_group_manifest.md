# Column-Group Manifests (Unstable)

> **Status: unstable.** This extension is guarded by reader feature flag
> `FLAG_COLUMN_GROUP_MANIFEST` (bit 20) and is not part of the stable table
> format yet. A reader that does not understand the flag must reject the
> manifest instead of treating grouped files as absent.

## Motivation

A Lance manifest stores the complete file list for every fragment. On a wide
table the manifest grows as `O(columns × fragments)`, even when a commit adds a
single column. Column-group manifests split that snapshot into:

- a **root manifest** that keeps the schema, row/fragment dimension, and
  references to group objects; and
- immutable **group manifests** that hold the data files for a subset of
  top-level fields.

The in-memory `Manifest` stays complete. Splitting happens only at the storage
boundary, so scans, deletes, compaction, and index metadata do not need a second
data model.

## Wire Format

`Manifest.column_manifests` is repeated `ColumnManifestRef`:

```protobuf
message ColumnManifestRef {
  uint32 group_id = 1;              // min top-level field id in the group
  repeated int32 field_ids = 2;     // top-level fields owned by this group
  string manifest_path = 3;         // dataset-relative object path
  optional uint32 base_id = 4;      // reserved; non-primary bases are refused
  optional uint64 manifest_size = 5;
}

message ColumnManifest {
  uint32 group_id = 1;
  repeated int32 field_ids = 2;
  repeated ColumnFragmentData fragments = 3;
}

message ColumnFragmentData {
  uint64 fragment_id = 1;
  repeated DataFile files = 2;
}
```

`ColumnManifestRef.group_id` is the smallest top-level field id in the group, so
adding a new group never renumbers existing groups. Field ids appear in exactly
one ref.

Group manifests use the same file framing as the root manifest (length-prefixed
protobuf, position, version, magic). Their object path is content-addressed
over a canonical protobuf encoding:

```
_column_manifests/{blake3(canonical(pb))[..2]}/{blake3(canonical(pb))}.manifest
```

Canonicalization preserves every protobuf field. Entries of the maps reachable
from `ColumnManifest` (`Field.metadata`, `IndexMetadata.metadata`, and
`IndexMetadata.local_fragment_aliases`) are sorted by their encoded entry bytes,
because protobuf map iteration order is not stable across re-encodings. Messages
without these maps encode byte-for-byte as before.

Writing the same group twice is idempotent. A reader MUST verify that the decoded
group hashes to the path in the ref and MUST reject a mismatch.

`manifest_path` is dataset-relative and must start with `_column_manifests/`.
Readers reject absolute paths, backslashes, empty segments, `.` and `..`.

## Splitting Rules

A writer derives groups from the current manifest:

1. **Anchors.** Fields that co-occur in a multi-column data file stay together.
   This keeps files that already share a row layout in one group.
2. **Singleton files.** Fields that only appear in single-column files are
   packed into groups of `lance.column_groups.pack_size` (default 8).
3. **Root-resident files.** Files whose fields span groups stay in the root.
   Files with blob columns, spilled-lineage fields, or unknown/dropped field ids
   also stay in the root and are never moved into a group.
4. **All-spanning fallback.** If no file can move into a group, the writer
   clears the refs and writes a plain root manifest. Grouping is a storage
   optimization, not a correctness requirement.

When group refs already exist, `groups_from_refs` preserves them and appends
groups for fields added since the last commit. Dropped fields are removed from
the group definition; their remaining files stay in the root until a rewrite.

The split writes group objects before the root commit. The root commit is the
only atomic point; group objects are immutable and reference-counted by root
manifests.

## Reading

The default read path reassembles the full manifest:

```
root pb ──> fragments with root-resident files
                + every group's files
                ──> complete Manifest
```

Group objects are cached by path in the session metadata cache. The version-keyed
manifest cache only stores complete manifests; a partial (projection-scoped)
manifest must never be inserted there.

A **projection-scoped** read may load only groups whose `field_ids` intersect the
projection. It assembles a partial manifest for a read-only scan; it must not be
used for writes, maintenance, or a scan over other columns.

## Maintenance

- **Compaction** rewrites fragments into all-column files. After a rewrite the
  writer runs a regroup pass (`CompactionTaskKind::RepackColumns`) to split those
  files without moving rows. Fragment ids, row addresses, deletions, overlays,
  and index coverage are preserved.
- **Update** rewrites whole fragments, so it also runs regroup when the input had
  groups and the output lost them.
- **Append / overwrite** produce all-column files. Callers can opt in to
  `WriteParams::regroup_column_groups` or run
  `Dataset::regroup_column_groups()` later. Until then new fragments stay in the
  root (a valid mixed layout).
- **Cleanup** lists `_column_manifests/`, collects refs from every manifest, and
  deletes objects that no retained manifest references. Objects referenced only
  by expiring versions are deleted as verified files; unreferenced orphans are
  protected by the unverified-age rule unless `delete_unverified` is set.

## Schema Evolution

`add_columns` stores only the new files. When the dataset already has group refs,
the transaction uses `Operation::MergeDelta` (transaction arm 117), which carries
new files for existing fragments and expands them against the current manifest at
build time. Other schema changes go through `Merge`.

`ColumnManifestRef.base_id` is reserved. This implementation refuses a non-primary
`base_id`; group objects must live under the dataset's primary base.

## Compatibility

- A reader that does not know `FLAG_COLUMN_GROUP_MANIFEST` must reject the
  manifest. The raw reader fails closed rather than returning a manifest whose
  grouped files look absent.
- Branch and shallow clone of a grouped dataset are refused until path
  relocations are modeled.
- Restore reads the target manifest with the group-aware reader and republishes a
  complete manifest.
- Python `Dataset.serialize()` exports the reassembled manifest with refs and the
  feature flag stripped, so byte-based re-import remains complete.

## Not Yet Stable

The following are known gaps before this can be declared stable:

- multi-base group objects;
- a migration/cleanup tool for the earlier percent-encoded prototype layout;
- default group-aware append/overwrite (currently opt-in regroup);
- default lazy open (projection-scoped reads are an explicit API);
- a complete benchmark matrix for 512+ columns and 64+ fragments.
