// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use futures::future::BoxFuture;
use lance_core::utils::backoff::Backoff;

use lance_core::utils::tracing::{AUDIT_MODE_DELETE, AUDIT_TYPE_TRANSACTION, TRACE_FILE_AUDIT};
use lance_core::{Error, Result};
use lance_io::object_store::ObjectStore;
use lance_table::feature_flags::{
    FLAG_COLUMN_GROUP_LAYOUT, apply_feature_flags, apply_index_minor_versions,
    apply_index_object_metadata_flag, ensure_can_read_manifest,
    validate_non_reusable_field_id_flags, validate_paired_feature_flags,
};
use lance_table::format::{
    ColumnGroupDefinition, DEFAULT_COLUMN_GROUP_PACK_SIZE, IndexMetadata, Manifest,
    ManifestBuildConfig, pb, storage_contract::finalize_manifest_storage_version,
};
use lance_table::io::column_manifest::{
    column_manifest_path, read_column_manifest_checked, write_column_manifest,
};
use lance_table::io::commit::{
    CommitError, CommitHandler, InitialManifestPublication, ManifestLocation, ManifestNamingScheme,
    write_manifest_file_to_path,
};
use lance_table::io::manifest::{GroupManifestResolver, read_manifest_with_groups_on_bases};
use lance_table::system_index::is_system_index;
use lance_table::transaction::Transaction;
use object_store::path::Path;
use prost::Message;
use uuid::Uuid;

use crate::blob::thresholds::validate_blob_threshold_metadata;
use crate::caches::{ColumnManifestKey, DSMetadataCache};
use crate::frag_reuse::{
    apply_frag_reuse_with_stable_row_ids_flag, validate_stable_row_id_fri_shape,
};
use crate::paths::TRANSACTIONS_DIR;
use crate::write::schema::validate_decimal32_and_decimal64;
use crate::TableStorage;

use super::CommitHooks;
use super::conflict_resolver::AppendIdempotencyKey;

/// Read the raw protobuf transaction from a transaction file.
async fn read_transaction_file_pb(
    object_store: &ObjectStore,
    base_path: &Path,
    transaction_file: &str,
) -> Result<pb::Transaction> {
    let path = base_path
        .clone()
        .join(TRANSACTIONS_DIR)
        .join(transaction_file);
    let result = object_store.read_object(&path).await?;
    let data = result.bytes().await?;
    Ok(pb::Transaction::decode(data)?)
}

/// Read the transaction data from a transaction file.
pub async fn read_transaction_file(
    object_store: &ObjectStore,
    base_path: &Path,
    transaction_file: &str,
) -> Result<Transaction> {
    read_transaction_file_pb(object_store, base_path, transaction_file)
        .await?
        .try_into()
}

/// Best-effort delete of a transaction file that is no longer needed.
///
/// Logs a warning on failure rather than propagating the error, since the
/// primary operation has already failed and the orphaned file will eventually
/// be removed by GC.
///
/// Callers must only invoke this for attempts whose commit is confirmed to
/// have NOT landed (see [`verify_commit_outcome`]): a landed manifest
/// references its transaction file by path, so deleting it would corrupt the
/// version.
pub(super) async fn cleanup_transaction_file(
    object_store: &ObjectStore,
    base_path: &Path,
    transaction_file: &str,
) {
    if transaction_file.is_empty() {
        return;
    }
    let path = base_path
        .clone()
        .join(TRANSACTIONS_DIR)
        .join(transaction_file);
    match object_store.delete(&path).await {
        Ok(()) => {
            tracing::info!(
                target: TRACE_FILE_AUDIT,
                mode = AUDIT_MODE_DELETE,
                r#type = AUDIT_TYPE_TRANSACTION,
                path = transaction_file,
            );
        }
        Err(e) => {
            log::warn!(
                "Failed to clean up orphaned transaction file '{}': {}",
                transaction_file,
                e
            );
        }
    }
}

/// Best-effort removal of files a shallow clone staged in the target before
/// its commit conclusively failed (the relocated FRI entry's spilled
/// `details.binpb`). Never called when the commit outcome is unknown: the
/// clone may have landed and still need them.
pub(super) async fn cleanup_spilled_clone_files(
    object_store: &ObjectStore,
    spilled_files: &[Path],
) {
    for path in spilled_files {
        if let Err(e) = object_store.delete(path).await {
            log::warn!("Failed to clean up staged clone file '{}': {}", path, e);
        }
    }
}

/// Who owns the manifest at a version, checked after a failed commit attempt.
#[derive(Debug)]
pub(super) enum CommitOutcome {
    /// The manifest at the version is the one this attempt wrote: the commit
    /// actually landed even though the store reported a failure (e.g. the
    /// response to a successful conditional PUT was lost and an internal
    /// retry surfaced "already exists").
    Ours {
        manifest: Box<Manifest>,
        location: ManifestLocation,
    },
    /// A manifest exists at the attempted key and belongs to another writer.
    /// Only a write-once handler guarantees that our outstanding write cannot replace it.
    Foreign { duplicate_append: bool },
    /// No manifest was visible at verification time. An outstanding write
    /// may still complete after this observation.
    Absent,
    /// The verification reads themselves kept failing; whether the commit
    /// landed cannot be determined. Callers must not run destructive cleanup
    /// in this state.
    Unknown,
}

/// Maximum verification read attempts in [`verify_commit_outcome`].
const COMMIT_VERIFICATION_ATTEMPTS: u32 = 3;

/// Determine whether a failed commit attempt actually landed, by comparing
/// the manifest at `version` with this attempt. A keyed append has a unique
/// transaction file, which identifies the attempt even if another writer
/// submitted the same transaction.
///
/// For unkeyed commits, compare the durable (protobuf) forms. The in-memory
/// [`Transaction`] can carry state that is intentionally not serialized (e.g.
/// the frag reuse payload attached to a rewrite).
///
/// Never returns an error. Read failures and non-definitive not-found results
/// are retried briefly, then collapse to [`CommitOutcome::Unknown`].
pub(super) async fn verify_commit_outcome(
    object_store: &ObjectStore,
    commit_handler: &dyn CommitHandler,
    base_path: &Path,
    version: u64,
    required_scheme: Option<ManifestNamingScheme>,
    transaction: &Transaction,
    keyed_append: Option<(AppendIdempotencyKey<'_>, &str)>,
    resolver: &dyn GroupManifestResolver,
) -> CommitOutcome {
    enum VerificationFailure {
        NotFound,
        Read(Error),
    }

    // Durable form of this attempt's transaction, matching what the commit
    // path serialized. The commit path already rejected anything that fails
    // to serialize, so this cannot fail in practice; stay conservative if it does.
    let Ok(transaction_pb) = pb::Transaction::try_from(transaction) else {
        return CommitOutcome::Unknown;
    };

    let mut backoff = Backoff::default();
    let failure = loop {
        let failure = match try_read_manifest_at(
            object_store,
            commit_handler,
            base_path,
            version,
            resolver,
        )
        .await
        {
            Ok(Some((manifest, location))) => {
                // Only a guarded first publication can rule out a pending write
                // at the other key before inspecting the winner there.
                if required_scheme.is_some_and(|scheme| location.naming_scheme != scheme)
                    || validate_paired_feature_flags(&manifest).is_err()
                {
                    return CommitOutcome::Unknown;
                }
                if keyed_append
                    .is_some_and(|(_, file)| manifest.transaction_file.as_deref() == Some(file))
                {
                    return CommitOutcome::Ours {
                        manifest: Box::new(manifest),
                        location,
                    };
                }
                match read_manifest_transaction(object_store, base_path, &manifest, &location).await
                {
                    Ok(Some(committed_transaction)) => {
                        return if keyed_append.is_none() && committed_transaction == transaction_pb
                        {
                            CommitOutcome::Ours {
                                manifest: Box::new(manifest),
                                location,
                            }
                        } else {
                            let duplicate_append = keyed_append.is_some_and(|(key, _)| {
                                matches!(
                                    committed_transaction.operation,
                                    Some(pb::transaction::Operation::Append(_))
                                ) && key.matches_properties(
                                    &committed_transaction.transaction_properties,
                                )
                            });
                            CommitOutcome::Foreign { duplicate_append }
                        };
                    }
                    Ok(None) => {
                        return CommitOutcome::Foreign {
                            duplicate_append: false,
                        };
                    }
                    Err(error) => VerificationFailure::Read(error),
                }
            }
            Ok(None) if commit_handler.is_version_not_found_definitive() => {
                return CommitOutcome::Absent;
            }
            Ok(None) => VerificationFailure::NotFound,
            Err(error) => VerificationFailure::Read(error),
        };

        if backoff.attempt() + 1 >= COMMIT_VERIFICATION_ATTEMPTS {
            break failure;
        }
        tokio::time::sleep(backoff.next_backoff()).await;
    };

    match failure {
        VerificationFailure::NotFound => {
            log::warn!(
                "The manifest for version {} was not visible after {} commit verification \
                 attempts, and the commit handler does not guarantee definitive not-found \
                 results; treating the commit status as unknown",
                version,
                COMMIT_VERIFICATION_ATTEMPTS
            );
            CommitOutcome::Unknown
        }
        VerificationFailure::Read(error) => {
            log::warn!(
                "Could not verify the outcome of the commit attempt for version {} after {} \
                 tries; treating the commit status as unknown: {}",
                version,
                COMMIT_VERIFICATION_ATTEMPTS,
                error
            );
            CommitOutcome::Unknown
        }
    }
}

async fn read_manifest_transaction(
    object_store: &ObjectStore,
    base_path: &Path,
    manifest: &Manifest,
    location: &ManifestLocation,
) -> Result<Option<pb::Transaction>> {
    if let Some(position) = manifest.transaction_section {
        let reader = if let Some(size) = location.size {
            object_store
                .open_with_size_u64(&location.path, size)
                .await?
        } else {
            object_store.open(&location.path).await?
        };
        let transaction: pb::Transaction =
            lance_io::utils::read_message(reader.as_ref(), position).await?;
        Ok(Some(transaction))
    } else if let Some(transaction_file) = manifest.transaction_file.as_deref() {
        read_transaction_file_pb(object_store, base_path, transaction_file)
            .await
            .map(Some)
    } else {
        Ok(None)
    }
}

/// Read the manifest at `version`, distinguishing "no such version"
/// (`Ok(None)`) from transient read failures (`Err`).
async fn try_read_manifest_at(
    object_store: &ObjectStore,
    commit_handler: &dyn CommitHandler,
    base_path: &Path,
    version: u64,
    resolver: &dyn GroupManifestResolver,
) -> Result<Option<(Manifest, ManifestLocation)>> {
    let location = match commit_handler
        .resolve_version_location(base_path, version, &object_store.inner)
        .await
    {
        Ok(location) => location,
        Err(Error::NotFound { .. }) => return Ok(None),
        Err(e) => return Err(e),
    };
    match read_manifest_with_groups_on_bases(
        object_store,
        &location.path,
        base_path,
        location.size,
        resolver,
    )
    .await
    {
        Ok(read) => Ok(Some((read.manifest, location))),
        Err(Error::NotFound { .. }) => Ok(None),
        Err(e) => Err(e),
    }
}

/// Write a transaction to a file and return the relative path.
///
/// Each call writes a new file. The same transaction can be submitted more
/// than once, and a failed attempt deletes its file, so sharing a name would
/// let it delete a committed version's transaction record.
pub async fn write_transaction_file(
    object_store: &ObjectStore,
    base_path: &Path,
    transaction: &pb::Transaction,
) -> Result<String> {
    let file_name = new_transaction_file_name(transaction);
    put_transaction_file(object_store, base_path, &file_name, transaction).await?;
    Ok(file_name)
}

/// A fresh name for a transaction file, unique to this call for the reason
/// given on [`write_transaction_file`].
pub(super) fn new_transaction_file_name(transaction: &pb::Transaction) -> String {
    format!("{}-{}.txn", transaction.read_version, uuid::Uuid::new_v4())
}

pub(super) async fn put_transaction_file(
    object_store: &ObjectStore,
    base_path: &Path,
    file_name: &str,
    transaction: &pb::Transaction,
) -> Result<()> {
    let path = base_path.clone().join(TRANSACTIONS_DIR).join(file_name);
    object_store
        .put(&path, &transaction.encode_to_vec())
        .await?;
    Ok(())
}

/// Transactions serialized above this size are not inlined into the manifest.
#[cfg(not(test))]
pub const MAX_INLINE_TRANSACTION_BYTES: usize = 20 * 1024 * 1024;
/// Smaller threshold for unit tests so spill coverage does not need
/// multi-megabyte payloads.
#[cfg(test)]
pub const MAX_INLINE_TRANSACTION_BYTES: usize = 64 * 1024;

/// Commit a manifest file and create a copy at the latest manifest path.
///
/// The commit handler is called through [`CommitHandler::commit`], so it is
/// not told which transaction is published. Lance's own commit paths call
/// [`CommitHandler::commit_with_transaction_id`] instead.
#[allow(clippy::too_many_arguments)]
pub async fn write_manifest_file(
    object_store: &ObjectStore,
    commit_handler: &dyn CommitHandler,
    base_path: &Path,
    manifest: &mut Manifest,
    indices: Option<Vec<IndexMetadata>>,
    config: &ManifestBuildConfig,
    naming_scheme: ManifestNamingScheme,
    transaction: Option<lance_table::format::Transaction>,
    may_change_schema: bool,
    hooks: CommitHooks<'_>,
) -> std::result::Result<ManifestLocation, CommitError> {
    Box::pin(publish_manifest(
        object_store,
        commit_handler,
        base_path,
        manifest,
        indices,
        // The public helper has no separate live-index list: when it supplies
        // an index section, that list is the live set; `None` leaves the
        // inherited group ownership alone.
        None,
        config,
        naming_scheme,
        transaction,
        None,
        || {
            crate::TableStorage::simple(
                std::sync::Arc::new(object_store.clone()),
                base_path.clone(),
                base_path.to_string(),
            )
        },
        None,
        may_change_schema,
        None,
        hooks,
        None,
    ))
    .await
}

/// [`write_manifest_file`] for a publication attempt of `attempted`, whose
/// uuid and read version reach the handler through
/// [`CommitHandler::commit_with_transaction_id`] whether or not `transaction`
/// carries an inline copy.
/// Sets `submitted` only after the manifest has passed local validation.
#[allow(clippy::too_many_arguments)]
pub(super) async fn write_manifest_file_for_transaction(
    storage: impl FnOnce() -> crate::TableStorage,
    object_store: &ObjectStore,
    commit_handler: &dyn CommitHandler,
    base_path: &Path,
    manifest: &mut Manifest,
    prev_manifest: Option<&Manifest>,
    indices: Option<Vec<IndexMetadata>>,
    live_index_uuids: Option<HashSet<Uuid>>,
    config: &ManifestBuildConfig,
    naming_scheme: ManifestNamingScheme,
    transaction: Option<lance_table::format::Transaction>,
    attempted: &Transaction,
    submitted: &mut bool,
    initial_publication: Option<&mut InitialManifestPublication>,
    may_change_schema: bool,
    group_manifest_cache: Option<&DSMetadataCache>,
    hooks: CommitHooks<'_>,
) -> std::result::Result<ManifestLocation, CommitError> {
    Box::pin(publish_manifest(
        object_store,
        commit_handler,
        base_path,
        manifest,
        indices,
        live_index_uuids,
        config,
        naming_scheme,
        transaction,
        prev_manifest,
        storage,
        Some((attempted, submitted, initial_publication)),
        may_change_schema,
        group_manifest_cache,
        hooks,
        None,
    ))
    .await
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn write_manifest_file_for_transaction_with_barrier(
    storage: impl FnOnce() -> crate::TableStorage,
    object_store: &ObjectStore,
    commit_handler: &dyn CommitHandler,
    base_path: &Path,
    manifest: &mut Manifest,
    prev_manifest: Option<&Manifest>,
    indices: Option<Vec<IndexMetadata>>,
    live_index_uuids: Option<HashSet<Uuid>>,
    config: &ManifestBuildConfig,
    naming_scheme: ManifestNamingScheme,
    transaction: Option<lance_table::format::Transaction>,
    attempted: &Transaction,
    submitted: &mut bool,
    initial_publication: Option<&mut InitialManifestPublication>,
    may_change_schema: bool,
    group_manifest_cache: Option<&DSMetadataCache>,
    hooks: CommitHooks<'_>,
    durability_barrier: Option<BoxFuture<'static, Result<()>>>,
) -> std::result::Result<ManifestLocation, CommitError> {
    Box::pin(publish_manifest(
        object_store,
        commit_handler,
        base_path,
        manifest,
        indices,
        live_index_uuids,
        config,
        naming_scheme,
        transaction,
        prev_manifest,
        storage,
        Some((attempted, submitted, initial_publication)),
        may_change_schema,
        group_manifest_cache,
        hooks,
        durability_barrier,
    ))
    .await
}

/// Read the index metadata owned by the previous group manifests. It is not in
/// the root index section, so a commit has to carry it forward explicitly.
///
/// This compatibility entry point has no storage-authority context; it resolves
/// groups through a bare primary store. Commit paths use
/// [`read_group_indices_for_commit_with_storage`] so groups on an external base
/// are read through the base's authorized binding.
pub async fn read_group_indices_for_commit(
    object_store: &ObjectStore,
    base: &Path,
    manifest: &Manifest,
    group_manifest_cache: Option<&DSMetadataCache>,
) -> Result<HashMap<u32, Vec<IndexMetadata>>> {
    let storage = TableStorage::simple(
        Arc::new(object_store.clone()),
        base.clone(),
        base.to_string(),
    );
    read_group_indices_for_commit_with_storage(&storage, manifest, group_manifest_cache).await
}

/// Read the index metadata owned by the previous group manifests, resolving
/// each group object on its registered base through `storage`.
pub async fn read_group_indices_for_commit_with_storage(
    storage: &TableStorage,
    manifest: &Manifest,
    group_manifest_cache: Option<&DSMetadataCache>,
) -> Result<HashMap<u32, Vec<IndexMetadata>>> {
    // The per-ref hint is the only signal now that the separate group-index
    // flag is retired: `Some(false)` proves a group owns no index metadata,
    // while `None` (unknown) is treated conservatively and opened. Avoid
    // opening every group manifest when all hints say there is nothing to
    // carry forward.
    if manifest
        .column_manifests
        .iter()
        .all(|reference| reference.has_indices == Some(false))
    {
        return Ok(HashMap::new());
    }
    // The group's data base comes from its definition: the reference only
    // carries the object path/size relative to that base.
    let definitions = manifest.effective_column_groups()?;
    let base_by_group: HashMap<u32, Option<u32>> = definitions
        .iter()
        .map(|definition| (definition.group_id, definition.base_id))
        .collect();
    let mut previous = HashMap::new();
    for reference in &manifest.column_manifests {
        if reference.manifest_path.is_empty() || reference.has_indices == Some(false) {
            continue;
        }
        let base_id = base_by_group.get(&reference.group_id).copied().ok_or_else(|| {
            Error::invalid_input(format!(
                "column group {} has no definition to resolve its data base",
                reference.group_id
            ))
        })?;
        let cached = if let Some(cache) = group_manifest_cache {
            let key = ColumnManifestKey {
                path: &reference.manifest_path,
                base_id,
            };
            cache
                .get_with_key(&key)
                .await
                .filter(|group| group.group_id == reference.group_id)
        } else {
            None
        };
        let group = if let Some(group) = cached {
            group
        } else {
            let (store, path) = storage
                .group_manifest_location(manifest, reference)
                .await?;
            Arc::new(
                read_column_manifest_checked(
                    store.as_ref(),
                    &path,
                    &reference.manifest_path,
                    reference.manifest_size,
                )
                .await?,
            )
        };
        if !group.indices.is_empty() {
            previous.insert(reference.group_id, group.indices.clone());
        }
    }
    Ok(previous)
}

#[allow(clippy::too_many_arguments)]
async fn publish_manifest(
    object_store: &ObjectStore,
    commit_handler: &dyn CommitHandler,
    base_path: &Path,
    manifest: &mut Manifest,
    mut indices: Option<Vec<IndexMetadata>>,
    live_index_uuids: Option<HashSet<Uuid>>,
    config: &ManifestBuildConfig,
    naming_scheme: ManifestNamingScheme,
    transaction: Option<lance_table::format::Transaction>,
    prev_manifest: Option<&Manifest>,
    storage: impl FnOnce() -> crate::TableStorage,
    attempted: Option<(
        &Transaction,
        &mut bool,
        Option<&mut InitialManifestPublication>,
    )>,
    may_change_schema: bool,
    group_manifest_cache: Option<&DSMetadataCache>,
    hooks: CommitHooks<'_>,
    durability_barrier: Option<BoxFuture<'static, Result<()>>>,
) -> std::result::Result<ManifestLocation, CommitError> {
    // Materialize the storage bindings once: group manifests on registered
    // bases must be read and written through the same authorized binding as
    // data files, not through a bare `from_uri` store.
    let storage = storage();
    manifest.update_max_field_id();
    if let Some(previous) = prev_manifest {
        // The group-id high-water mark never decreases: a restore onto an
        // older grouped version (or a pre-group snapshot) keeps the mark, and
        // no rewrite may drop an id that this lineage already handed out.
        lance_table::format::column_group::validate_column_group_high_water_not_decreased(
            previous.max_column_group_id,
            manifest.max_column_group_id,
        )?;
    }
    validate_paired_feature_flags(manifest)?;
    if let Some(indices) = &indices {
        lance_table::system_index::frag_reuse::metadata::validate_flags(manifest, indices)?;
    }
    // Every manifest write funnels through here, including restore and clone,
    // which rebuild a manifest from a stored one rather than from an Arrow
    // schema. Validate names and primary keys at this boundary so all write
    // paths enforce them.
    //
    // Only for transactions that can change the schema. Released versions could
    // install a key on a nullable column through the metadata path, and
    // validating every write would make such a table read-only on upgrade --
    // including through the delete that removes the offending rows, which is
    // the first step of repairing it. A repair still has to pass: it changes
    // the schema, and the schema it produces is valid.
    //
    // The caller classifies the operation, rather than this reading it off
    // `transaction`, which is None whenever the encoded bytes were too large
    // to inline. Deriving it here would make the verdict depend on payload
    // size, so the same operation would be exempt while small and validated
    // once it spilled -- and a MemWAL table spills routinely, since its
    // transactions carry mem-table state.
    if may_change_schema {
        manifest
            .schema
            .validate_writable()
            .map_err(CommitError::OtherError)?;
        manifest
            .schema
            .verify_primary_key()
            .map_err(CommitError::OtherError)?;
        validate_blob_threshold_metadata(&manifest.schema).map_err(CommitError::OtherError)?;
    }
    if config.auto_set_feature_flags() {
        // build_manifest may have already set FLAG_STABLE_ROW_IDS on the manifest.
        // Preserve it here so this second apply_feature_flags call does not clear it
        // when config.use_stable_row_ids() is false (the ManifestBuildConfig default).
        let use_stable_row_ids = config.use_stable_row_ids() || manifest.uses_stable_row_ids();
        apply_feature_flags(
            manifest,
            use_stable_row_ids,
            config.disable_transaction_file(),
        )?;
        // Here as well as in `build_manifest`: the clone and restore paths reach
        // this write with their index section but without a build, and a clone
        // starts from a masked writer word.
        apply_index_object_metadata_flag(manifest, indices.as_deref().unwrap_or_default());
        // `apply_feature_flags` carries an activated flag; nothing here opts in.
        apply_index_minor_versions(manifest, indices.as_deref_mut().unwrap_or_default(), false);
    }
    // Restore and clone bypass build_manifest and may copy an older snapshot
    // that predates the writer fence.
    if let Some(indices) = &indices {
        let uses_stable_row_ids = manifest.uses_stable_row_ids();
        for index in indices {
            index
                .validate_local_fragment_aliases_for_manifest(uses_stable_row_ids)
                .map_err(CommitError::OtherError)?;
        }
        lance_table::feature_flags::apply_row_addr_index_feature_flag(manifest, indices);
        lance_table::feature_flags::apply_local_fragment_alias_flag(manifest, indices);
    }
    // The schema spec requires both bits on every commit whose schema holds such
    // a field, so this runs even when the caller skips the flag recomputation.
    lance_table::feature_flags::apply_decimal32_and_decimal64_feature_flag(manifest);
    // After the flag reset, so it judges the flags being published. Here rather
    // than in `build_manifest`, which restore and clone bypass.
    let index_metadata = indices.as_deref().unwrap_or_default();
    // The final index section determines this compatibility fence even when
    // the caller supplies the other manifest feature flags.
    apply_frag_reuse_with_stable_row_ids_flag(manifest, index_metadata);
    if validate_stable_row_id_fri_shape(manifest, index_metadata)? {
        if let Some(hook) = hooks.index {
            hook.validate_stable_row_id_indices(manifest, index_metadata)?;
        } else if index_metadata.iter().any(|index| !is_system_index(index)) {
            return Err(Error::not_supported(
                "Cannot verify user indices on a stable-row-id table with fragment reuse without a commit index hook",
            ).into());
        }
    }
    lance_table::feature_flags::validate_data_overlay_files(manifest)?;
    if !manifest.base_paths.is_empty()
        && manifest
            .schema
            .fields_pre_order()
            .any(|field| field.is_blob_v2())
    {
        Box::pin(crate::blob::managed::validate_commit_bases(
            storage.clone(),
            manifest,
            prev_manifest,
        ))
        .await?;
    }

    validate_non_reusable_field_id_flags(manifest).map_err(CommitError::OtherError)?;
    finalize_manifest_storage_version(manifest)?;
    // Adding an all-null column writes no data file, so no file writer checks it.
    // This runs after finalizing, which can raise a legacy default to the files'
    // version, so it checks the version being published.
    if may_change_schema {
        validate_decimal32_and_decimal64(
            &manifest.schema,
            manifest.data_storage_format.lance_file_format(),
        )
        .map_err(CommitError::OtherError)?;
    }
    // After the user-facing check above, so a schema change on an older version
    // still reports the caller's mistake rather than a corrupt manifest.
    lance_table::feature_flags::validate_decimal32_and_decimal64_manifest(manifest)
        .map_err(CommitError::OtherError)?;

    manifest.set_timestamp(
        config
            .timestamp_nanos()
            .unwrap_or_else(|| hooks.timestamp_nanos()),
    );

    manifest.update_max_fragment_id();

    // Persist the logical manifest as a root manifest plus immutable group
    // manifests. The in-memory `manifest` stays complete, so every caller that
    // already holds it keeps seeing all data files; only the bytes written to
    // storage are split. A reader reassembles the groups on open.
    let pack_size = manifest
        .column_groups_pack_size()
        .map_err(CommitError::OtherError)?
        .or_else(|| {
            (!manifest.column_manifests.is_empty()).then_some(DEFAULT_COLUMN_GROUP_PACK_SIZE)
        });
    let removed_index_uuids: HashSet<Uuid> = transaction
        .as_ref()
        .and_then(|transaction| transaction.as_pb().operation.as_ref())
        .and_then(|operation| match operation {
            lance_table::format::pb::transaction::Operation::CreateIndex(create) => {
                Some(create.removed_indices.iter())
            }
            _ => None,
        })
        .map(|removed| {
            removed
                .filter_map(|index| {
                    index
                        .uuid
                        .as_ref()
                        .and_then(|uuid| Uuid::from_slice(&uuid.uuid).ok())
                })
                .collect()
        })
        .unwrap_or_default();

    let mut storage_manifest = None;
    if let Some(pack_size) = pack_size
        && let Some(mut split) = manifest
            .split_for_storage(pack_size)
            .map_err(CommitError::OtherError)?
    {
        // The surviving index list is authoritative for carry-forward: an index
        // removed by a schema change (`Project`/`Merge` retaining relevant
        // indices), a composite `DropIndex`/`RemoveIndexSegment`, or any other
        // operation that dropped it from the current list must not be revived
        // from the previous group manifest. Internal commit callers pass the
        // live set explicitly (including an empty set when every index was
        // dropped), because `indices: None` only means the root index section
        // is omitted. A caller that supplies an index list without a live set
        // uses that list.
        let live_index_uuids: Option<HashSet<Uuid>> = live_index_uuids.or_else(|| {
            indices
                .as_ref()
                .map(|list| list.iter().map(|index| index.uuid).collect())
        });
        // The split writes definitions and references from the same group
        // state; the definitions are authoritative for each group's data base
        // and members. TODO(column-group B): WP6 replaces this base/fields
        // co-location inference with the explicit `IndexMetadata.column_group_id`
        // owner, set by `AddIndexSegment.column_group`.
        let split_definitions = split
            .root
            .effective_column_groups()
            .map_err(CommitError::OtherError)?;
        let split_groups_by_id: HashMap<u32, &ColumnGroupDefinition> = split_definitions
            .iter()
            .map(|definition| (definition.group_id, definition))
            .collect();
        // Move index metadata whose files and covered fields both belong to a
        // group into that group's manifest. This is the strict co-location
        // path: root keeps only global indices.
        if let Some(indices) = indices.as_mut() {
            for group in split.groups.iter_mut() {
                let definition = split_groups_by_id.get(&group.group_id).ok_or_else(|| {
                    CommitError::OtherError(Error::invalid_input(format!(
                        "column group {} has no definition in the split root",
                        group.group_id
                    )))
                })?;
                let Some(group_base) = definition.base_id else {
                    continue;
                };
                let group_fields: HashSet<i32> =
                    definition.field_ids.iter().copied().collect();
                let mut retained = Vec::with_capacity(indices.len());
                for index in indices.drain(..) {
                    if index.base_id == Some(group_base)
                        && index
                            .fields
                            .iter()
                            .all(|field| group_fields.contains(field))
                    {
                        group.indices.push(index);
                    } else {
                        retained.push(index);
                    }
                }
                *indices = retained;
            }
        }
        let previous_group_indices = read_group_indices_for_commit_with_storage(
            &storage,
            manifest,
            group_manifest_cache,
        )
        .await
        .map_err(CommitError::OtherError)?;
        // A group-owned index is served by its group manifest. If a group's
        // base changes, the old copy of its index carried by `indices` no
        // longer matches the new group base and would otherwise remain in the
        // root index section as a duplicate of the group's copy.
        let mut group_index_uuids: HashSet<Uuid> = HashSet::new();
        for (reference, group) in split
            .root
            .column_manifests
            .iter_mut()
            .zip(split.groups.iter_mut())
        {
            let definition = split_groups_by_id.get(&group.group_id).ok_or_else(|| {
                CommitError::OtherError(Error::invalid_input(format!(
                    "column group {} has no definition in the split root",
                    group.group_id
                )))
            })?;
            if let Some(previous) = previous_group_indices.get(&group.group_id) {
                let group_fields: HashSet<i32> =
                    definition.field_ids.iter().copied().collect();
                for index in previous {
                    // Only carry forward an index the current operation still
                    // carries and whose fields still belong to this group.
                    if group_index_survives(
                        index,
                        live_index_uuids.as_ref(),
                        &removed_index_uuids,
                        &group_fields,
                    )
                        && !group
                            .indices
                            .iter()
                            .any(|existing| existing.uuid == index.uuid)
                    {
                        group.indices.push(index.clone());
                    }
                }
            }
            group_index_uuids.extend(group.indices.iter().map(|index| index.uuid));
            reference.has_indices = Some(!group.indices.is_empty());
            let path = column_manifest_path(group).map_err(CommitError::OtherError)?;
            reference.manifest_path = path.to_string();
            // The object is unchanged only when the same group (identity,
            // members and data base) already had an object at this content
            // address. Compare against the authoritative previous definition,
            // not the temporary ref fields.
            let group_base = definition.base_id;
            let unchanged = manifest.group_by_id(group.group_id)?.is_some_and(
                |previous_definition| {
                    previous_definition.field_ids == definition.field_ids
                        && previous_definition.base_id == group_base
                },
            ) && manifest.column_manifests.iter().any(|previous| {
                previous.group_id == group.group_id
                    && previous.manifest_path == reference.manifest_path
            });
            if unchanged {
                reference.manifest_size = manifest
                    .column_manifests
                    .iter()
                    .find(|previous| {
                        previous.group_id == group.group_id
                            && previous.manifest_path == reference.manifest_path
                    })
                    .and_then(|previous| previous.manifest_size);
            } else {
                let (written, size) = match group_base {
                    Some(base_id) => {
                        let (group_store, group_base) = storage
                            .group_base_location(&manifest.base_paths, base_id)
                            .await
                            .map_err(CommitError::OtherError)?;
                        write_column_manifest(group_store.as_ref(), &group_base, group)
                            .await
                            .map_err(CommitError::OtherError)?
                    }
                    None => write_column_manifest(object_store, base_path, group)
                        .await
                        .map_err(CommitError::OtherError)?,
                };
                if written != path {
                    return Err(CommitError::OtherError(Error::internal(format!(
                        "column-group manifest {} was written to '{written}', \
                         but its content address is '{path}'",
                        group.group_id
                    ))));
                }
                reference.manifest_size = Some(size);
            }
        }
        if let Some(indices) = indices.as_mut() {
            indices.retain(|index| !group_index_uuids.contains(&index.uuid));
        }
        if !split.groups.is_empty() {
            split.root.reader_feature_flags |= FLAG_COLUMN_GROUP_LAYOUT;
            split.root.writer_feature_flags |= FLAG_COLUMN_GROUP_LAYOUT;
        }
        ensure_can_read_manifest(&split.root).map_err(CommitError::OtherError)?;
        storage_manifest = Some(split.root);
    }

    let write_target = storage_manifest.as_mut().unwrap_or(manifest);
    let location = match attempted {
        Some((attempted, submitted, Some(initial_publication))) => {
            if let Some(barrier) = durability_barrier {
                barrier.await.map_err(CommitError::OtherError)?;
            }
            *submitted = true;
            commit_handler
                .commit_new_history(
                    write_target,
                    indices,
                    base_path,
                    object_store,
                    write_manifest_file_to_path,
                    naming_scheme,
                    transaction,
                    &attempted.uuid,
                    attempted.read_version,
                    initial_publication,
                    hooks.lifecycle.and_then(|hook| hook.initial_history_lock()),
                )
                .await
        }
        Some((attempted, submitted, None)) => {
            if let Some(barrier) = durability_barrier {
                let barrier_failed = Arc::new(AtomicBool::new(false));
                let barrier_failed_flag = barrier_failed.clone();
                let wrapped_barrier: BoxFuture<'static, Result<()>> = Box::pin(async move {
                    let res = barrier.await;
                    if res.is_err() {
                        barrier_failed_flag.store(true, Ordering::Release);
                    }
                    res
                });
                let res = commit_handler
                    .commit_with_barrier(
                        write_target,
                        indices,
                        base_path,
                        object_store,
                        write_manifest_file_to_path,
                        naming_scheme,
                        transaction,
                        &attempted.uuid,
                        attempted.read_version,
                        wrapped_barrier,
                    )
                    .await;
                if !barrier_failed.load(Ordering::Acquire) {
                    *submitted = true;
                }
                res
            } else {
                *submitted = true;
                commit_handler
                    .commit_with_transaction_id(
                        write_target,
                        indices,
                        base_path,
                        object_store,
                        write_manifest_file_to_path,
                        naming_scheme,
                        transaction,
                        &attempted.uuid,
                        attempted.read_version,
                    )
                    .await
            }
        }
        None => {
            if let Some(barrier) = durability_barrier {
                barrier.await.map_err(CommitError::OtherError)?;
            }
            commit_handler
                .commit(
                    write_target,
                    indices,
                    base_path,
                    object_store,
                    write_manifest_file_to_path,
                    naming_scheme,
                    transaction,
                )
                .await
        }
    }?;

    if let Some(root) = storage_manifest {
        // The written root is authoritative for column-group state. A split
        // that fell back to an all-spanning plain root clears the refs and the
        // schema directory while keeping the sticky layout flag; syncing only
        // `column_manifests` would leave a stale directory or layout bit on the
        // in-memory manifest, which is then cached as the committed version.
        manifest.column_groups = root.column_groups;
        manifest.max_column_group_id = root.max_column_group_id;
        manifest.column_manifests = root.column_manifests;
        manifest.schema_directory = root.schema_directory;
        manifest.reader_feature_flags = (manifest.reader_feature_flags & !FLAG_COLUMN_GROUP_LAYOUT)
            | (root.reader_feature_flags & FLAG_COLUMN_GROUP_LAYOUT);
        manifest.writer_feature_flags = (manifest.writer_feature_flags & !FLAG_COLUMN_GROUP_LAYOUT)
            | (root.writer_feature_flags & FLAG_COLUMN_GROUP_LAYOUT);
        ensure_can_read_manifest(manifest).map_err(CommitError::OtherError)?;
    }
    Ok(location)
}

/// Whether a previously group-owned index may be carried forward into the
/// next group manifest.
///
/// The live index list is authoritative: an index removed from it by any
/// operation (`Project`/`Merge` retaining relevant indices after a field drop,
/// a composite `DropIndex`/`RemoveIndexSegment`, or an index replacement) must
/// not be revived from the previous group manifest. The index must also still
/// belong to the group's field set and not be explicitly removed by a
/// `CreateIndex` operation's `removed_indices`.
fn group_index_survives(
    index: &IndexMetadata,
    live_index_uuids: Option<&HashSet<Uuid>>,
    removed_index_uuids: &HashSet<Uuid>,
    group_fields: &HashSet<i32>,
) -> bool {
    let is_still_live = live_index_uuids.is_none_or(|live| live.contains(&index.uuid));
    is_still_live
        && !removed_index_uuids.contains(&index.uuid)
        && index
            .fields
            .iter()
            .all(|field| group_fields.contains(field))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn index(uuid: Uuid, fields: Vec<i32>) -> IndexMetadata {
        IndexMetadata {
            uuid,
            name: "idx".to_string(),
            fields,
            covering_fields: vec![],
            dataset_version: 1,
            fragment_bitmap: None,
            index_details: None,
            index_version: 0,
            created_at: None,
            base_id: Some(2),
            files: None,
            clustering_id: None,
            metadata: Default::default(),
            local_fragment_aliases: Default::default(),
            minor_version: 0,
            column_group_id: None,
            content_digest: None,
        }
    }

    #[test]
    fn group_index_carry_forward_only_keeps_live_owned_indices() {
        let live_uuid = Uuid::new_v4();
        let dropped_uuid = Uuid::new_v4();
        let removed_uuid = Uuid::new_v4();
        let fields: HashSet<i32> = [0, 1].into_iter().collect();
        let live: HashSet<Uuid> = [live_uuid, removed_uuid].into_iter().collect();
        let removed: HashSet<Uuid> = [removed_uuid].into_iter().collect();

        // Still listed by the build and still owned by the group.
        assert!(group_index_survives(
            &index(live_uuid, vec![1]),
            Some(&live),
            &removed,
            &fields
        ));
        // Removed from the live list by Project/drop-column, DropIndex or
        // RemoveIndexSegment: must not be resurrected from the old group.
        assert!(!group_index_survives(
            &index(dropped_uuid, vec![1]),
            Some(&live),
            &removed,
            &fields
        ));
        // Explicitly removed by a CreateIndex operation.
        assert!(!group_index_survives(
            &index(removed_uuid, vec![1]),
            Some(&live),
            &removed,
            &fields
        ));
        // Live, but its field was dropped from this group (dropped non-minimal
        // field case): no dangling group-owned index.
        let dropped_field = Uuid::new_v4();
        let live_with_dropped: HashSet<Uuid> = [dropped_field].into_iter().collect();
        assert!(!group_index_survives(
            &index(dropped_field, vec![7]),
            Some(&live_with_dropped),
            &removed,
            &fields
        ));
        // Without a live list (legacy callers passing no index metadata), the
        // ownership check still rejects indices over fields outside the group.
        assert!(group_index_survives(&index(live_uuid, vec![0]), None, &removed, &fields));
        assert!(!group_index_survives(
            &index(live_uuid, vec![7]),
            None,
            &removed,
            &fields
        ));
    }
}
