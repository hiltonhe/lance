// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Create-time column-group planning (the complete B layout).
//!
//! A grouped table is created in one atomic V2 composite: `AddBase` mints the
//! requested initial bases, `AddField` mints every schema field, `AddColumnGroup`
//! mints the initial definitions, and `AddFragment`/`AddDataFile` attach the
//! per-group files the writer already placed on each group's base. No group id,
//! field id, fragment id or base id is baked into the transaction: every one is
//! a local token that apply resolves against the landing version.
//!
//! The same plan drives the writer (which files to produce and on which base)
//! and the transaction builder (which actions to emit), so the persisted
//! definitions, group objects and data files agree by construction.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use humantime::format_duration;
use lance_core::datatypes::{Field, Schema};
use lance_core::{Error, Result};
use lance_table::format::column_manifest::{
    COLUMN_GROUPS_PACK_SIZE_KEY, default_column_group_pack_size, field_contains_blob,
};
use lance_table::format::{
    BasePath, DataFile, Fragment, MAX_COLUMN_GROUP_FILES_PER_FRAGMENT,
};
use lance_table::transaction::action::{
    Action, AddBase, AddColumnGroup, AddDataFile, AddField, AddFragment, AddFragmentParts,
    CompositeOperation, ConfigUpdate, FieldRef, Ref, UserStep,
};
use lance_table::transaction::{Operation, UpdateMap};

use super::params::{ColumnGroupMode, CreateColumnGroupSpec, WriteMode};
use crate::write::WriteParams;

/// One initial group planned for a create.
#[derive(Debug, Clone)]
pub(super) struct PlannedCreateGroup {
    /// Top-level column names owned by the group, in membership order.
    pub columns: Vec<String>,
    /// Business key; both empty for an anonymous group.
    pub name: String,
    pub version: String,
    /// Caller id (in `WriteParams::initial_bases`) of the group's data base;
    /// `None` for the dataset root.
    pub base_id: Option<u32>,
}

/// The complete initial layout planned for a create.
#[derive(Debug, Clone)]
pub(super) struct CreateGroupPlan {
    pub groups: Vec<PlannedCreateGroup>,
    /// Pack size to persist as `lance.column_groups.pack_size`; `None` when the
    /// request only names explicit specs.
    pub pack_size: Option<usize>,
}

/// Whether this write creates a grouped (B-layout) dataset.
///
/// `Disabled` with no explicit specs keeps the legacy un-grouped `Overwrite`
/// create; every other create mode commits one V2 composite.
pub(crate) fn is_v2_create(params: &WriteParams) -> bool {
    matches!(params.mode, WriteMode::Create)
        && (!matches!(params.column_groups, ColumnGroupMode::Disabled)
            || !params.column_group_specs.is_empty())
}

/// Top-level fields that may live inside a column group.
///
/// Blob files carry sidecars and spilled row lineage must stay in the root, so
/// neither can share (or own) a group file.
pub(crate) fn is_groupable_top_level(field: &Field) -> bool {
    !field_contains_blob(field) && lance_core::row_lineage_field_id(&field.name) != Some(field.id)
}

/// Fields the writer stores in a data file but never in the manifest schema.
fn is_hidden_row_lineage(field: &Field) -> bool {
    lance_core::row_lineage_field_id(&field.name) == Some(field.id)
}

/// Plan and validate the initial groups of a create.
///
/// Returns `None` when the write is not a grouped create (including non-create
/// modes without specs). Callers must reject `column_group_specs` outside
/// `WriteMode::Create` before relying on the `None`.
pub(super) fn plan_create_groups(
    params: &WriteParams,
    schema: &Schema,
) -> Result<Option<CreateGroupPlan>> {
    if !is_v2_create(params) {
        if !params.column_group_specs.is_empty() {
            return Err(Error::invalid_input(
                "column_group_specs are only supported when creating a dataset \
                 (WriteMode::Create)",
            ));
        }
        return Ok(None);
    }

    let plan = if !params.column_group_specs.is_empty() {
        plan_spec_groups(params, schema)?
    } else {
        plan_mode_groups(params, schema)?
    };
    check_file_budget(schema, &plan)?;
    Ok(Some(plan))
}

fn plan_mode_groups(params: &WriteParams, schema: &Schema) -> Result<CreateGroupPlan> {
    let pack_size = match params.column_groups {
        ColumnGroupMode::Disabled => {
            return Err(Error::internal(
                "planning create-time groups without explicit specs requires a group mode",
            ));
        }
        ColumnGroupMode::Auto => default_column_group_pack_size(schema),
        ColumnGroupMode::Fixed(pack_size) => {
            if pack_size == 0 {
                return Err(Error::invalid_input(
                    "column group pack size must be positive",
                ));
            }
            pack_size
        }
    };
    let columns: Vec<String> = schema
        .fields
        .iter()
        .filter(|field| is_groupable_top_level(field))
        .map(|field| field.name.clone())
        .collect();
    if columns.is_empty() {
        return Err(Error::invalid_input(
            "cannot create column groups: the schema has no groupable top-level columns \
             (blob and row-lineage columns stay ungrouped at the dataset root)",
        ));
    }
    let groups = columns
        .chunks(pack_size)
        .map(|chunk| PlannedCreateGroup {
            columns: chunk.to_vec(),
            name: String::new(),
            version: String::new(),
            base_id: None,
        })
        .collect();
    Ok(CreateGroupPlan {
        groups,
        pack_size: Some(pack_size),
    })
}

fn plan_spec_groups(params: &WriteParams, schema: &Schema) -> Result<CreateGroupPlan> {
    let top_fields: HashMap<&str, &Field> = schema
        .fields
        .iter()
        .filter(|field| !is_hidden_row_lineage(field))
        .map(|field| (field.name.as_str(), field))
        .collect();
    let groupable: Vec<&str> = schema
        .fields
        .iter()
        .filter(|field| is_groupable_top_level(field))
        .map(|field| field.name.as_str())
        .collect();
    let initial_bases: &[BasePath] = params.initial_bases.as_deref().unwrap_or(&[]);
    let specs: &[CreateColumnGroupSpec] = &params.column_group_specs;

    let mut covered: HashSet<&str> = HashSet::with_capacity(groupable.len());
    let mut keys: HashSet<(&str, &str)> = HashSet::with_capacity(specs.len());
    let mut groups = Vec::with_capacity(specs.len());
    for spec in specs {
        let name = spec.name.as_deref().unwrap_or_default();
        let version = spec.version.as_deref().unwrap_or_default();
        if name.is_empty() != version.is_empty() {
            return Err(Error::invalid_input(format!(
                "column group spec {:?} must give both name and version, or neither for an \
                 anonymous group",
                (spec.name.as_deref(), spec.version.as_deref())
            )));
        }
        if spec.columns.is_empty() {
            return Err(Error::invalid_input(format!(
                "column group spec {:?} must list at least one top-level column",
                (name, version)
            )));
        }
        let base_id = match spec.base_id {
            None => None,
            Some(base_id) => {
                if base_id == 0 {
                    return Err(Error::invalid_input(
                        "column group spec base_id must name an explicit non-zero base id in \
                         initial_bases",
                    ));
                }
                let base = initial_bases
                    .iter()
                    .find(|base| base.id == base_id)
                    .ok_or_else(|| {
                        Error::invalid_input(format!(
                            "column group spec {:?} names base id {base_id}, which is not in \
                             initial_bases ({:?})",
                            (name, version),
                            initial_bases
                                .iter()
                                .map(|base| base.id)
                                .collect::<Vec<_>>()
                        ))
                    })?;
                if base.is_dataset_root {
                    return Err(Error::invalid_input(format!(
                        "column group spec {:?} names base {base_id} ('{}') with \
                         is_dataset_root=true; group data must live at the dataset root or on a \
                         data-only (is_dataset_root=false) base",
                        (name, version),
                        base.path
                    )));
                }
                Some(base_id)
            }
        };
        for column in &spec.columns {
            let Some(field) = top_fields.get(column.as_str()) else {
                return Err(Error::invalid_input(format!(
                    "column group spec {:?} names column '{column}', which is not a top-level \
                     column of this schema; nested columns follow their top-level parent",
                    (name, version)
                )));
            };
            if !is_groupable_top_level(field) {
                return Err(Error::invalid_input(format!(
                    "column '{column}' is a blob or row-lineage column and must stay ungrouped \
                     at the dataset root; it cannot be a column group member"
                )));
            }
            let column = column.as_str();
            if !covered.insert(column) {
                return Err(Error::invalid_input(format!(
                    "column '{column}' is listed in more than one column group"
                )));
            }
        }
        // A named key must be unique across the request; anonymous groups carry
        // no key, so several may exist.
        if !name.is_empty() && !keys.insert((name, version)) {
            return Err(Error::invalid_input(format!(
                "column group '{name}' version '{version}' is listed more than once"
            )));
        }
        groups.push(PlannedCreateGroup {
            columns: spec.columns.clone(),
            name: name.to_string(),
            version: version.to_string(),
            base_id,
        });
    }

    let missing: Vec<&str> = groupable
        .iter()
        .copied()
        .filter(|column| !covered.contains(column))
        .collect();
    if !missing.is_empty() {
        return Err(Error::invalid_input(format!(
            "column_group_specs must cover every groupable top-level column exactly once; \
             uncovered columns: {missing:?}"
        )));
    }

    // A pack size is only persisted when the caller also asked for Auto/Fixed
    // routing; an explicit-spec-only create keeps no routing configuration.
    let pack_size = match params.column_groups {
        ColumnGroupMode::Disabled => None,
        ColumnGroupMode::Auto => Some(default_column_group_pack_size(schema)),
        ColumnGroupMode::Fixed(pack_size) => {
            if pack_size == 0 {
                return Err(Error::invalid_input(
                    "column group pack size must be positive",
                ));
            }
            Some(pack_size)
        }
    };
    Ok(CreateGroupPlan { groups, pack_size })
}

/// Every group writes its own file and ungrouped fields add a root file; the
/// writer refuses layouts past this limit.
fn check_file_budget(schema: &Schema, plan: &CreateGroupPlan) -> Result<()> {
    let grouped: HashSet<&str> = plan
        .groups
        .iter()
        .flat_map(|group| group.columns.iter().map(String::as_str))
        .collect();
    let root_bucket = usize::from(
        schema
            .fields
            .iter()
            .filter(|field| !is_hidden_row_lineage(field))
            .any(|field| !grouped.contains(field.name.as_str())),
    );
    let files_per_fragment = plan.groups.len() + root_bucket;
    if files_per_fragment > MAX_COLUMN_GROUP_FILES_PER_FRAGMENT {
        return Err(Error::invalid_input(format!(
            "column group layout needs {files_per_fragment} files per fragment, which exceeds \
             the limit of {MAX_COLUMN_GROUP_FILES_PER_FRAGMENT}; use a wider pack size"
        )));
    }
    Ok(())
}

/// The top-level member field ids of each planned group, in plan order.
pub(super) fn plan_group_field_ids(schema: &Schema, plan: &CreateGroupPlan) -> Result<Vec<Vec<i32>>> {
    plan.groups
        .iter()
        .map(|group| {
            group
                .columns
                .iter()
                .map(|column| {
                    schema
                        .field(column)
                        .map(|field| field.id)
                        .ok_or_else(|| {
                            Error::internal(format!(
                                "planned column group column '{column}' is missing from the \
                                 write schema"
                            ))
                        })
                })
                .collect::<Result<Vec<_>>>()
        })
        .collect()
}

/// The caller base id each planned group writes to, aligned with the planned
/// groups (`None` = dataset root).
pub(super) fn plan_group_base_ids(plan: &CreateGroupPlan) -> Vec<Option<u32>> {
    plan.groups.iter().map(|group| group.base_id).collect()
}

/// Build the ordered action list of one create composite.
///
/// `fragments` are the writer's output (per-group files already placed on each
/// group's base). `initial_bases` are the ids the writer used, in the order
/// `AddBase` mints them: the first base gets id 1, and so on. Every reference
/// is a local token so apply re-allocates ids on the landing version.
pub(super) fn build_create_actions(
    schema: &Schema,
    fragments: &[Fragment],
    plan: &CreateGroupPlan,
    params: &WriteParams,
) -> Result<Vec<Action>> {
    let initial_bases: &[BasePath] = params.initial_bases.as_deref().unwrap_or(&[]);
    let mut actions: Vec<Action> = Vec::new();

    // Mint every requested base. `AddBase` ignores the caller's id and allocates
    // from the base high-water mark (starting at 1), so the token is the base's
    // position in `initial_bases`.
    let mut base_tokens: HashMap<u32, u32> = HashMap::with_capacity(initial_bases.len());
    for (index, base) in initial_bases.iter().enumerate() {
        if base.id == 0 {
            return Err(Error::internal(
                "an initial base reached the create transaction without an assigned id",
            ));
        }
        let token = u32::try_from(index)
            .map_err(|_| Error::invalid_input("too many initial bases for one create"))?;
        if base_tokens.insert(base.id, token).is_some() {
            return Err(Error::invalid_input(format!(
                "base id {} appears more than once in initial_bases",
                base.id
            )));
        }
        actions.push(Action::AddBase(AddBase::new(token, base.clone())));
    }

    // Mint every schema field, parent before child. Hidden row-lineage columns
    // are not manifest fields; a create cannot carry them.
    let mut field_tokens: HashMap<i32, u32> = HashMap::new();
    let mut next_field_token = 0u32;
    collect_fields(
        &schema.fields,
        None,
        &mut field_tokens,
        &mut actions,
        &mut next_field_token,
    )?;

    // Persist the same create-time configuration the legacy create recorded:
    // the routing pack size (when requested) and auto-cleanup settings.
    let mut config_entries: Vec<(String, String)> = Vec::new();
    if let Some(pack_size) = plan.pack_size {
        config_entries.push((
            COLUMN_GROUPS_PACK_SIZE_KEY.to_string(),
            pack_size.to_string(),
        ));
    }
    if let Some(auto_cleanup) = params.auto_cleanup.as_ref() {
        config_entries.push((
            String::from("lance.auto_cleanup.interval"),
            auto_cleanup.interval.to_string(),
        ));
        let duration = auto_cleanup
            .older_than
            .to_std()
            .map_err(|e| Error::invalid_input_source(e.into()))?;
        config_entries.push((
            String::from("lance.auto_cleanup.older_than"),
            format_duration(duration).to_string(),
        ));
    }
    // Schema-level metadata (for example the managed-blob opt-in written for
    // new V2.2+ tables, or caller schema metadata) is not carried by `AddField`:
    // restore the written schema's map wholesale through the same action.
    let schema_metadata = schema.metadata.clone();
    if !config_entries.is_empty() || !schema_metadata.is_empty() {
        let mut update = ConfigUpdate::default();
        if !config_entries.is_empty() {
            update = update.with_config(UpdateMap {
                update_entries: config_entries
                    .into_iter()
                    .map(|(key, value)| (key, Some(value)).into())
                    .collect(),
                replace: false,
            });
        }
        if !schema_metadata.is_empty() {
            update = update.with_schema_metadata(UpdateMap {
                update_entries: schema_metadata
                    .into_iter()
                    .map(|(key, value)| (key, Some(value)).into())
                    .collect(),
                replace: true,
            });
        }
        actions.push(Action::ConfigUpdate(update));
    }

    // Mint the initial definitions. A group base is a local token to the base
    // minted above; anonymous root groups carry no base.
    for (index, group) in plan.groups.iter().enumerate() {
        let mut field_refs = Vec::with_capacity(group.columns.len());
        for column in &group.columns {
            let field = schema.field(column).ok_or_else(|| {
                Error::internal(format!(
                    "planned column group column '{column}' is missing from the write schema"
                ))
            })?;
            let token = field_tokens.get(&field.id).copied().ok_or_else(|| {
                Error::internal(format!(
                    "planned column group column '{column}' has no local field token"
                ))
            })?;
            field_refs.push(FieldRef::Local(token));
        }
        let base = group
            .base_id
            .map(|base_id| {
                base_tokens
                    .get(&base_id)
                    .copied()
                    .map(Ref::Local)
                    .ok_or_else(|| {
                        Error::invalid_input(format!(
                            "column group names base id {base_id}, which is not one of the \
                             initial_bases being created"
                        ))
                    })
            })
            .transpose()?;
        let token = u32::try_from(index)
            .map_err(|_| Error::invalid_input("too many column groups for one create"))?;
        actions.push(Action::AddColumnGroup(AddColumnGroup::try_new(
            token,
            group.name.clone(),
            group.version.clone(),
            field_refs,
            base,
        )?));
    }

    // Attach the written fragments and their per-group files.
    for (index, fragment) in fragments.iter().enumerate() {
        if fragment.deletion_file.is_some() || !fragment.overlays.is_empty() {
            return Err(Error::internal(format!(
                "create wrote fragment {} with deletions or overlays",
                fragment.id
            )));
        }
        let fragment_ref = Ref::Local(
            u32::try_from(index)
                .map_err(|_| Error::invalid_input("too many fragments for one create"))?,
        );
        actions.push(Action::AddFragment(AddFragment::new_unchecked(
            AddFragmentParts {
                id: fragment_ref,
                physical_rows: fragment.physical_rows.unwrap_or(0) as u64,
                row_id_meta: fragment.row_id_meta.clone(),
                last_updated_at_version_meta: fragment.last_updated_at_version_meta.clone(),
                created_at_version_meta: fragment.created_at_version_meta.clone(),
                clustering_id: fragment
                    .clustering_id
                    .map(|id| Ref::Committed(u64::from(id))),
                metadata: Arc::new(fragment.metadata.clone()),
                data_change: true,
            },
        )));
        for file in &fragment.files {
            actions.push(Action::AddDataFile(create_data_file_action(
                &field_tokens,
                &base_tokens,
                fragment_ref,
                file,
            )?));
        }
    }

    Ok(actions)
}

fn collect_fields(
    fields: &[Field],
    parent: Option<FieldRef>,
    tokens: &mut HashMap<i32, u32>,
    actions: &mut Vec<Action>,
    next_token: &mut u32,
) -> Result<()> {
    for field in fields {
        if is_hidden_row_lineage(field) {
            return Err(Error::not_supported(
                "creating a dataset with hidden row-lineage columns is not supported",
            ));
        }
        let token = *next_token;
        *next_token = next_token
            .checked_add(1)
            .ok_or_else(|| Error::invalid_input("too many fields for one create"))?;
        tokens.insert(field.id, token);
        let mut action = AddField::new(token, field.clone());
        if let Some(parent) = parent {
            action = action.with_parent(parent);
        }
        actions.push(Action::AddField(action));
        collect_fields(
            &field.children,
            Some(FieldRef::Local(token)),
            tokens,
            actions,
            next_token,
        )?;
    }
    Ok(())
}

fn create_data_file_action(
    field_tokens: &HashMap<i32, u32>,
    base_tokens: &HashMap<u32, u32>,
    fragment: Ref,
    file: &DataFile,
) -> Result<AddDataFile> {
    if file.base_id.is_some_and(|base_id| base_id == 0) {
        return Err(Error::internal(format!(
            "data file '{}' carries base id 0; the dataset root is represented by no base id",
            file.path
        )));
    }
    let field_ids = file
        .fields
        .iter()
        .map(|field_id| {
            field_tokens
                .get(field_id)
                .copied()
                .map(FieldRef::Local)
                .ok_or_else(|| {
                    Error::internal(format!(
                        "data file '{}' binds field id {field_id}, which this create does not mint",
                        file.path
                    ))
                })
        })
        .collect::<Result<Vec<_>>>()?;
    let mut stripped = file.clone();
    stripped.fields = Arc::from([]);
    stripped.base_id = None;
    let base = file
        .base_id
        .map(|base_id| {
            base_tokens
                .get(&base_id)
                .copied()
                .map(Ref::Local)
                .ok_or_else(|| {
                    Error::invalid_input(format!(
                        "data file '{}' is on base id {base_id}, which is not one of the \
                         initial_bases being created",
                        file.path
                    ))
                })
        })
        .transpose()?;
    AddDataFile::try_new_unchecked(fragment, stripped, field_ids, base, true)
}

/// Compose one create step from its action list.
pub(super) fn create_operation(actions: Vec<Action>) -> Operation {
    Operation::CompositeOperation(CompositeOperation::new(vec![UserStep::new(
        "create dataset with column groups",
        actions,
    )]))
}
