// Copyright 2023-2025 Hugo Osvaldo Barrera
//
// SPDX-License-Identifier: EUPL-1.2

//! Plan for a synchronisation.
//!
//! The main entry point of this module is [`Plan`]

use std::collections::HashSet;
use std::sync::Arc;

use log::{debug, warn};

use crate::base::{FetchedItem, Item, ItemHash, ItemVersion, Property, Storage};
use crate::disco::{DiscoveredCollection, Discovery};
use crate::sync::declare::StoragePair;
use crate::{CollectionId, ErrorKind, Href};

use super::declare::{CollectionDescription, OnDelete, OnEmpty, SyncedCollection};
use super::status::{
    FindStaleMappingsError, ItemState, MappingUid, Side, StatusDatabase, StatusError, StatusForItem,
};

/// Error that occurs when creating a [`Plan`].
#[derive(thiserror::Error, Debug)]
pub enum PlanError {
    /// Conflicting mapping haves been defined.
    ///
    /// Two (or more) collections on one side would be synchronised to the same collection on the
    /// other side. The `Side` and `Href` parameters refer to the collection that has multiple
    /// counterparts.
    #[error("Conflicting mappings on side {0} for href {1}.")]
    ConflictingMappings(Side, Href),

    /// Discovering collections on storage A failed.
    #[error("Discovery failed for storage A: {0}")]
    DiscoveryFailedA(#[source] crate::Error),

    /// Discovering collections on storage B failed.
    #[error("Discovery failed for storage B: {0}")]
    DiscoveryFailedB(#[source] crate::Error),

    /// Error occurred interacting with a storage.
    #[error("Interacting with underlying storage: {0}")]
    Storage(#[from] crate::Error),

    /// Error occurred reading the status database.
    #[error("Querying status database: {0}")]
    StatusDb(#[from] StatusError),

    /// Error querying status database for stale mappings.
    #[error("Finding stale mappings: {0}")]
    FindStaleMappings(#[from] FindStaleMappingsError),
}

/// Actions that would synchronise a pair of storages.
///
/// Use [`Plan::new`] to create new instances.
///
/// Use [`Plan::collection_plans`]) to inspect the plan and render it into a human-friendly
/// representation, into a CSV, or into any other format that is necessary.
pub struct Plan {
    pub(super) storage_a: Arc<dyn Storage>,
    pub(super) storage_b: Arc<dyn Storage>,
    /// Plans for individual collections and their respective items.
    pub collection_plans: Vec<CollectionPlan>,
    /// Collections found in the status database which no longer exist.
    pub stale_collections: Vec<MappingUid>,
}

/// Show details of the plan itself.
///
/// This is partially necessary because storages don't yet implement `Debug` .
// TODO: they should
impl std::fmt::Debug for Plan {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Debug::fmt(&self.collection_plans, f)
    }
}

impl Plan {
    /// Create a new plan for a given storage pair.
    ///
    /// Analyses the provided [`StoragePair`], fetches necessary metadata, and prepares a plan of
    /// actions required to synchronise both storages.
    ///
    /// This function only performs read operations. The status database should be opened in
    /// read-only mode.
    ///
    /// # Errors
    ///
    /// See: [`PlanError`].
    pub async fn new(
        pair: &StoragePair,
        status: Option<&StatusDatabase>,
    ) -> Result<Plan, PlanError> {
        let mappings = create_mappings_for_pair(pair).await?;

        let mut collection_plans = Vec::with_capacity(mappings.len());
        for m in mappings {
            collection_plans.push(CollectionPlan::new(pair, m, status).await?);
        }

        // Remove UIDs not present above from the status db.
        let stale_collections = if let Some(status) = status {
            let active_uids = collection_plans
                .iter()
                .filter_map(|c| c.action.mapping_uid());
            status.find_stale_mappings(active_uids)?
        } else {
            Vec::new()
        };

        collection_plans.retain(|c| !c.is_noop());

        Ok(Plan {
            storage_a: pair.storage_a.clone(),
            storage_b: pair.storage_b.clone(),
            collection_plans,
            stale_collections,
        })
    }

    /// Returns the storage for side `a`.
    #[must_use]
    pub fn storage_a(&self) -> &dyn Storage {
        self.storage_a.as_ref()
    }

    /// Returns the storage for side `b`.
    #[must_use]
    pub fn storage_b(&self) -> &dyn Storage {
        self.storage_b.as_ref()
    }
}

/// Resolve all collection mappings for a given pair.
async fn create_mappings_for_pair(pair: &StoragePair) -> Result<Vec<ResolvedMapping>, PlanError> {
    let mut mappings = Vec::<ResolvedMapping>::with_capacity(pair.mappings.len());

    let (disco_a, disco_b) = tokio::join!(
        pair.storage_a.discover_collections(),
        pair.storage_b.discover_collections(),
    );
    let disco_a = disco_a.map_err(PlanError::DiscoveryFailedA)?;
    let disco_b = disco_b.map_err(PlanError::DiscoveryFailedA)?;

    for mapping in &pair.mappings {
        mappings.push(
            ResolvedMapping::from_declared_mapping(
                mapping,
                pair.storage_a.as_ref(),
                pair.storage_b.as_ref(),
                &disco_a,
                &disco_b,
            )
            .await?,
        );
    }

    if pair.all_from_a {
        debug!("Adding collections from a");
        mappings.reserve(disco_a.collection_count());
        for collection in disco_a.collections() {
            mappings.push(ResolvedMapping {
                alias: format!("id:{}", collection.id()),
                a: ResolvedCollection {
                    href: collection.href().to_string(),
                    id: Some(collection.id().clone()),
                    exists: true,
                },
                b: resolve_mapping_counterpart(collection, &disco_b, pair.storage_b())?,
            });
        }
    }
    if pair.all_from_b {
        debug!("Adding collections from b");
        mappings.reserve(disco_b.collection_count());
        for collection in disco_b.collections() {
            let mapping = ResolvedMapping {
                alias: format!("id:{}", collection.id()),
                a: resolve_mapping_counterpart(collection, &disco_a, pair.storage_a())?,
                b: ResolvedCollection {
                    href: collection.href().to_string(),
                    id: Some(collection.id().clone()),
                    exists: true,
                },
            };
            // A mapping might already be present if we used `from_a`.
            if mappings.contains(&mapping) {
                debug!("Skipping mapping; already present.");
            } else {
                mappings.push(mapping);
            }
        }
    }
    check_for_duplicate_mappings(&mappings)?;
    Ok(mappings)
}

fn check_for_duplicate_mappings(mappings: &[ResolvedMapping]) -> Result<(), PlanError> {
    let mut seen = Vec::<(&Href, &Href)>::new(); // Contains (href_a, href_b)

    for mapping in mappings {
        if let Some(conflict) = seen.iter().find_map(|s| {
            if s.0 == &mapping.a.href {
                Some(PlanError::ConflictingMappings(Side::A, s.0.to_string()))
            } else if s.1 == &mapping.b.href {
                Some(PlanError::ConflictingMappings(Side::B, s.1.to_string()))
            } else {
                None
            }
        }) {
            return Err(conflict);
        }
        seen.push((&mapping.a.href, &mapping.b.href));
    }

    Ok(())
}

/// Mapping of two collections, resolved based on the storage's current state.
///
/// Identifies which two collections (one from each storage) are mapped to each other.
#[derive(Debug, PartialEq)]
pub struct ResolvedMapping {
    alias: String,
    a: ResolvedCollection,
    b: ResolvedCollection,
}

impl ResolvedMapping {
    /// Returns the alias for this mapping.
    ///
    /// This is only used for logging and in user interfaces.
    #[must_use]
    pub fn alias(&self) -> &str {
        &self.alias
    }

    /// Returns resolved data for the collection on side A.
    #[must_use]
    pub fn a(&self) -> &ResolvedCollection {
        &self.a
    }

    /// Returns resolved data for the collection on side B.
    #[must_use]
    pub fn b(&self) -> &ResolvedCollection {
        &self.b
    }

    pub(crate) async fn from_declared_mapping(
        declared: &SyncedCollection,
        storage_a: &dyn Storage,
        storage_b: &dyn Storage,
        disco_a: &Discovery,
        disco_b: &Discovery,
    ) -> Result<Self, crate::Error> {
        match declared {
            SyncedCollection::Direct { description } => Ok(ResolvedMapping {
                alias: description.alias(),
                a: ResolvedCollection::from_declaration(description, disco_a, storage_a).await?,
                b: ResolvedCollection::from_declaration(description, disco_b, storage_b).await?,
            }),
            SyncedCollection::Mapped { a, b, alias } => Ok(ResolvedMapping {
                alias: alias.to_string(),
                a: ResolvedCollection::from_declaration(a, disco_a, storage_a).await?,
                b: ResolvedCollection::from_declaration(b, disco_b, storage_b).await?,
            }),
        }
    }

    /// Create a new mapping with a given alias.
    ///
    /// # Panics
    ///
    /// If the given alias is not a valid [`CollectionId`].
    #[cfg(test)]
    #[must_use]
    pub(crate) fn new_with_alias(alias: &str) -> ResolvedMapping {
        ResolvedMapping {
            alias: alias.into(),
            a: ResolvedCollection {
                id: Some(alias.parse().unwrap()),
                href: alias.into(),
                exists: true,
            },
            b: ResolvedCollection {
                id: Some(alias.parse().unwrap()),
                href: alias.into(),
                exists: true,
            },
        }
    }
}

impl std::fmt::Display for ResolvedMapping {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        String::fmt(&self.alias, f)
    }
}

/// Collection as resolved based on existing data.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedCollection {
    id: Option<CollectionId>,
    href: Href,
    exists: bool,
}

impl ResolvedCollection {
    /// The `id` for this collection.
    ///
    /// Is None if collection does not exist AND was declared via an `href`.
    #[must_use]
    pub fn id(&self) -> Option<&CollectionId> {
        self.id.as_ref()
    }

    /// The `href` for this collection.
    ///
    /// If the collection does not exist, this is the intended `href` under which is must be created.
    #[must_use]
    pub fn href(&self) -> &Href {
        &self.href
    }

    /// Resolve the collection based on a storage and its collections.
    async fn from_declaration(
        declared: &CollectionDescription,
        discovery: &Discovery,
        storage: &dyn Storage,
    ) -> Result<ResolvedCollection, crate::Error> {
        match declared {
            CollectionDescription::Id { id } => {
                if let Some(collection) = discovery.find_collection_by_id(id) {
                    Ok(ResolvedCollection {
                        id: Some(id.clone()),
                        href: collection.href().to_string(),
                        exists: true,
                    })
                } else {
                    Ok(ResolvedCollection {
                        id: Some(id.clone()),
                        href: storage.href_for_collection_id(id)?,
                        exists: false,
                    })
                }
            }
            CollectionDescription::Href { href } => {
                let id = discovery
                    .collections()
                    .iter()
                    .find(|c| c.href() == *href)
                    .map(|c| c.id().clone());
                let exists = id.is_some() || storage_exists(storage, href).await?;
                Ok(ResolvedCollection {
                    href: href.clone(),
                    id,
                    exists,
                })
            }
        }
    }
}

async fn storage_exists(storage: &dyn Storage, href: &str) -> Result<bool, crate::Error> {
    // FIXME: Listing items is a bit heavyweight.
    //        I need a separate method that just checks this (e.g.: HTTP HEAD).
    match storage.list_items(href).await {
        Ok(_) => Ok(true),
        Err(e) => {
            if e.kind == ErrorKind::DoesNotExist || e.kind == ErrorKind::AccessDenied {
                Ok(false)
            } else {
                Err(e)
            }
        }
    }
}

/// Finds a counterpart for a collection matching by id.
fn resolve_mapping_counterpart(
    source_collection: &DiscoveredCollection,
    target_discovery: &Discovery,
    target_storage: &dyn Storage,
) -> Result<ResolvedCollection, PlanError> {
    let id = source_collection.id();
    match target_discovery.find_collection_by_id(id) {
        Some(c) => Ok(ResolvedCollection {
            href: c.href().to_string(),
            id: Some(id.clone()),
            exists: true,
        }),
        None => Ok(ResolvedCollection {
            id: Some(id.clone()),
            href: target_storage.href_for_collection_id(id)?,
            exists: false,
        }),
    }
}

/// Actions required to sync a collection between two storages.
#[derive(Debug)]
pub struct CollectionPlan {
    /// Actions for this collection.
    pub action: CollectionAction,
    /// Actions for items inside this collection.
    pub items: Vec<ItemAction>,
    /// Actions for properties which describe this collection.
    pub properties: Vec<PropertyPlan>,
    pub(super) mapping: ResolvedMapping,
}

impl CollectionPlan {
    fn no_action(uid: MappingUid, mapping: ResolvedMapping) -> CollectionPlan {
        CollectionPlan {
            action: CollectionAction::NoAction(uid),
            items: Vec::new(),
            properties: Vec::new(),
            mapping,
        }
    }

    /// Calculate actions to sync a collection between two storages.
    async fn new(
        pair: &StoragePair,
        mapping: ResolvedMapping,
        status: Option<&StatusDatabase>,
    ) -> Result<CollectionPlan, PlanError> {
        let (href_a, href_b) = (&mapping.a.href, &mapping.b.href);
        let mapping_uid = status
            .map(|s| s.get_mapping_uid(href_a, href_b))
            .transpose()?
            .flatten();

        let (items_a, items_b) = tokio::try_join!(
            items_for_collection(status, pair.storage_a(), href_a, Side::A, mapping_uid),
            items_for_collection(status, pair.storage_b(), href_b, Side::B, mapping_uid),
        )?;

        let status_uids = match (status, &mapping_uid) {
            (Some(s), Some(m)) => {
                let uids = s.all_uids(*m)?;
                if !uids.is_empty() && pair.on_empty == OnEmpty::Skip {
                    // Status has entries and we've been told to skip emptying.
                    if items_a.is_empty() && !items_b.is_empty() {
                        warn!("Collection {mapping} has been emptied on storage a.",);
                        return Ok(Self::no_action(*m, mapping));
                    }
                    if !items_a.is_empty() && items_b.is_empty() {
                        warn!("Collection {mapping} has been emptied on storage b.",);
                        return Ok(Self::no_action(*m, mapping));
                    }
                }
                // If both sides have been emptied, continue to produce a plan.
                // This plan will clear up the status DB if it still has entries.
                uids
            }
            _ => Vec::with_capacity(0),
        };

        let all_uids = items_a
            .iter()
            .chain(items_b.iter())
            .map(|i| &i.uid)
            .chain(status_uids.iter())
            .collect::<HashSet<_>>(); // Collecting into HashSet removes duplicates.

        let item_actions = all_uids
            .into_iter()
            .map(|uid| {
                let item_a = items_a.iter().find(|i| i.uid == *uid);
                let item_b = items_b.iter().find(|i| i.uid == *uid);

                let previous = match (status, &mapping_uid) {
                    (Some(s), Some(m)) => s.get_item_hash_by_uid(*m, uid)?,
                    _ => None,
                };

                Ok(ItemAction::for_item(
                    item_a, item_b, previous, uid, &mapping,
                ))
            })
            .filter_map(Result::transpose)
            .collect::<Result<Vec<_>, PlanError>>()?;

        let mut collection_action =
            CollectionAction::new(mapping.a.exists, mapping.b.exists, mapping_uid);

        if let CollectionAction::Delete(uid, _) = collection_action {
            if pair.on_delete == OnDelete::Skip {
                collection_action = CollectionAction::NoAction(uid);
            }
        }

        let property_actions = if let CollectionAction::Delete(_, _) = collection_action {
            Vec::new()
        } else {
            PropertyPlan::create_for_collection(pair, &mapping, status, mapping_uid).await?
        };

        Ok(CollectionPlan {
            action: collection_action,
            items: item_actions,
            properties: property_actions,
            mapping,
        })
    }

    /// Return the friendly alias (used mostly for logging and presentational purposes).
    #[must_use]
    pub fn alias(&self) -> &str {
        &self.mapping.alias
    }

    /// Returns `true` if executing this plan is nilpotent.
    fn is_noop(&self) -> bool {
        if let CollectionAction::NoAction(_) = self.action {
            self.items.is_empty() && self.properties.is_empty()
        } else {
            false
        }
    }
}

/// Item state with data present.
#[derive(PartialEq, Debug, Clone)]
pub struct ItemWithData {
    /// Path to the item.
    pub href: Href,
    /// UID of the item.
    pub uid: String,
    /// Etag of the item.
    pub etag: crate::Etag,
    /// Normalised hash of the item.
    pub hash: ItemHash,
    /// Data for this version of the item.
    pub data: Item,
}

impl ItemWithData {
    /// Create an [`ItemVersion`] by copying the `href` and `etag`.
    #[must_use]
    pub fn to_item_ver(&self) -> ItemVersion {
        ItemVersion {
            href: self.href.clone(),
            etag: self.etag.clone(),
        }
    }
}

impl From<ItemWithData> for ItemVersion {
    fn from(value: ItemWithData) -> Self {
        ItemVersion {
            href: value.href,
            etag: value.etag,
        }
    }
}

/// Type-safe wrapper for item versions, ensuring consistent A/B ordering.
#[derive(PartialEq, Debug, Clone)]
pub struct StatusVersions {
    pub a: ItemVersion,
    pub b: ItemVersion,
}

/// Operation to execute on an item during synchronising.
///
/// These actions contain all data necessary to execute them and update the status database. They
/// only lack a [`MappingUid`], since this may be resolved at execution time (e.g.: if the
/// collection does not exist).
// TODO: they could contain an `Arc<ResolvedMapping>`, which makes them standalone.
#[derive(PartialEq, Debug, Clone)]
pub enum ItemAction {
    /// Only updates the status database, no storage operations needed.
    StatusOnly(StatusAction),
    /// Performs a sync operation and updates the status database.
    Sync(SyncAction),
    /// Conflict that needs to be resolved externally.
    Conflict(ConflictInfo),
}

/// Actions that only affect the status database.
#[derive(PartialEq, Debug, Clone)]
pub enum StatusAction {
    /// Item is new and identical on both sides.
    Insert {
        uid: String,
        hash: ItemHash,
        versions: StatusVersions,
    },
    /// Item has changed on both sides but remains in sync.
    Update {
        hash: ItemHash,
        old: StatusVersions,
        new: StatusVersions,
    },
    /// Item is gone from both sides but still present in status db.
    Clear { uid: String },
}

/// Sync operations with directional clarity.
///
/// Each variant explicitly names which side is being modified (A or B), eliminating
/// the need for runtime side matching during execution.
#[derive(PartialEq, Debug, Clone)]
pub enum SyncAction {
    /// Create item in storage A from source in storage B.
    CreateInA {
        source_b: ItemWithData,
        collection_a: Href,
    },
    /// Create item in storage B from source in storage A.
    CreateInB {
        source_a: ItemWithData,
        collection_b: Href,
    },
    /// Update item in storage A with data from storage B.
    UpdateA {
        source_b: ItemWithData,
        target_a: ItemVersion,
        old: StatusVersions,
    },
    /// Update item in storage B with data from storage A.
    UpdateB {
        source_a: ItemWithData,
        target_b: ItemVersion,
        old: StatusVersions,
    },
    /// Delete item from storage A.
    DeleteA { target_a: ItemVersion, uid: String },
    /// Delete item from storage B.
    DeleteB { target_b: ItemVersion, uid: String },
}

/// Conflict information for items that have diverged.
#[derive(PartialEq, Debug, Clone)]
pub struct ConflictInfo {
    pub a: ItemState,
    pub b: ItemState,
    pub old: Option<StatusVersions>,
    pub collection_a: Href,
    pub collection_b: Href,
}

/// Convert `ItemState` to `ItemWithData`.
///
/// # Panics
///
/// Panics if data is not present. This indicates a programming error - all items should have
/// data loaded during the planning phase.
fn ensure_item_data(state: &ItemState) -> ItemWithData {
    ItemWithData {
        href: state.href.clone(),
        uid: state.uid.clone(),
        etag: state.etag.clone(),
        hash: state.hash.clone(),
        data: state
            .data
            .clone()
            .expect("Item data must be present during planning"),
    }
}

impl ItemAction {
    #[must_use]
    #[allow(clippy::too_many_lines)]
    fn for_item(
        current_a: Option<&ItemState>,
        current_b: Option<&ItemState>,
        previous: Option<StatusForItem>,
        uid: &str,
        mapping: &ResolvedMapping,
    ) -> Option<ItemAction> {
        match (current_a, current_b, previous) {
            (None, None, None) => unreachable!("no action for item that doesn't exist anywhere"),
            (None, None, Some(_)) => Some(ItemAction::StatusOnly(StatusAction::Clear {
                uid: uid.to_string(),
            })),
            (None, Some(b), None) => Some(ItemAction::Sync(SyncAction::CreateInA {
                source_b: ensure_item_data(b),
                collection_a: mapping.a().href().clone(),
            })),
            (None, Some(b), Some(prev)) => {
                if b.hash == prev.hash {
                    // B hasn't changed → delete from B
                    Some(ItemAction::Sync(SyncAction::DeleteB {
                        target_b: b.to_item_ver(),
                        uid: b.uid.clone(),
                    }))
                } else {
                    warn!("Item deleted in A but changed in B: {}.", b.uid);
                    Some(ItemAction::Sync(SyncAction::CreateInA {
                        source_b: ensure_item_data(b),
                        collection_a: mapping.a().href().clone(),
                    }))
                }
            }
            (Some(a), None, None) => Some(ItemAction::Sync(SyncAction::CreateInB {
                source_a: ensure_item_data(a),
                collection_b: mapping.b().href().clone(),
            })),
            (Some(a), None, Some(prev)) => {
                if a.hash == prev.hash {
                    Some(ItemAction::Sync(SyncAction::DeleteA {
                        target_a: a.to_item_ver(),
                        uid: a.uid.clone(),
                    }))
                } else {
                    warn!("Item deleted in B but changed in A: {}.", a.uid);
                    Some(ItemAction::Sync(SyncAction::CreateInB {
                        source_a: ensure_item_data(a),
                        collection_b: mapping.b().href().clone(),
                    }))
                }
            }

            (Some(a), Some(b), Some(prev)) => {
                if a.hash == b.hash {
                    // Item is equivalent on both sides.
                    if a.hash != prev.hash || *a != prev.a || *b != prev.b {
                        // If content, href or etag have changed, then update the status.
                        // This prevents fetching the item until it changes again.
                        Some(ItemAction::StatusOnly(StatusAction::Update {
                            hash: a.hash.clone(),
                            old: StatusVersions {
                                a: prev.a,
                                b: prev.b,
                            },
                            new: StatusVersions {
                                a: a.to_item_ver(),
                                b: b.to_item_ver(),
                            },
                        }))
                    } else {
                        // Item is identical, has not moved, and Etag has not changed.
                        None
                    }
                } else if a.hash == prev.hash {
                    // Side A has not changed.
                    Some(ItemAction::Sync(SyncAction::UpdateA {
                        source_b: ensure_item_data(b),
                        target_a: a.to_item_ver(),
                        old: StatusVersions {
                            a: prev.a,
                            b: prev.b,
                        },
                    }))
                } else if b.hash == prev.hash {
                    // Side B has not changed.
                    Some(ItemAction::Sync(SyncAction::UpdateB {
                        source_a: ensure_item_data(a),
                        target_b: b.to_item_ver(),
                        old: StatusVersions {
                            a: prev.a,
                            b: prev.b,
                        },
                    }))
                } else {
                    // Both sides have changed
                    Some(ItemAction::Conflict(ConflictInfo {
                        a: a.clone(),
                        b: b.clone(),
                        old: Some(StatusVersions {
                            a: prev.a,
                            b: prev.b,
                        }),
                        collection_a: mapping.a().href().clone(),
                        collection_b: mapping.b().href().clone(),
                    }))
                }
            }

            (Some(a), Some(b), None) => {
                if a.hash == b.hash {
                    Some(ItemAction::StatusOnly(StatusAction::Insert {
                        uid: a.uid.clone(),
                        hash: a.hash.clone(),
                        versions: StatusVersions {
                            a: a.to_item_ver(),
                            b: b.to_item_ver(),
                        },
                    }))
                } else {
                    Some(ItemAction::Conflict(ConflictInfo {
                        a: a.clone(),
                        b: b.clone(),
                        old: None,
                        collection_a: mapping.a().href().clone(),
                        collection_b: mapping.b().href().clone(),
                    }))
                }
            }
        }
    }

    /// If this item is a conflict, rewrite the action to keep data from side A.
    #[must_use]
    pub fn keep_a(self) -> Self {
        match self {
            ItemAction::Conflict(conflict) => match conflict.old {
                Some(old) => ItemAction::Sync(SyncAction::UpdateB {
                    source_a: ensure_item_data(&conflict.a),
                    target_b: conflict.b.into(),
                    old,
                }),
                None => ItemAction::Sync(SyncAction::CreateInB {
                    source_a: ensure_item_data(&conflict.a),
                    collection_b: conflict.collection_b,
                }),
            },
            other => other,
        }
    }

    /// If this item is a conflict, rewrite the action to keep data from side B.
    #[must_use]
    pub fn keep_b(self) -> Self {
        match self {
            ItemAction::Conflict(conflict) => match conflict.old {
                Some(old) => ItemAction::Sync(SyncAction::UpdateA {
                    source_b: ensure_item_data(&conflict.b),
                    target_a: conflict.a.into(),
                    old,
                }),
                None => ItemAction::Sync(SyncAction::CreateInA {
                    source_b: ensure_item_data(&conflict.b),
                    collection_a: conflict.collection_a,
                }),
            },
            other => other,
        }
    }
}

impl std::fmt::Display for ItemAction {
    /// This function is mostly implemented to be used for error reporting.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ItemAction::StatusOnly(action) => write!(f, "{action}"),
            ItemAction::Sync(action) => write!(f, "{action}"),
            ItemAction::Conflict(conflict) => write!(f, "conflict (uid: {})", conflict.a.uid),
        }
    }
}

impl std::fmt::Display for StatusAction {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            StatusAction::Insert { uid, .. } => write!(f, "save to status (uid: {uid})"),
            StatusAction::Update { old, .. } => {
                write!(f, "update in status (a.href: {})", old.a.href)
            }
            StatusAction::Clear { uid } => write!(f, "clear from status (uid: {uid})"),
        }
    }
}

impl std::fmt::Display for SyncAction {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            SyncAction::CreateInA { source_b, .. } => {
                write!(f, "create in storage a (uid: {})", source_b.uid)
            }
            SyncAction::CreateInB { source_a, .. } => {
                write!(f, "create in storage b (uid: {})", source_a.uid)
            }
            SyncAction::UpdateA { source_b, .. } => {
                write!(f, "update in storage a (href: {})", source_b.href)
            }
            SyncAction::UpdateB { source_a, .. } => {
                write!(f, "update in storage b (href: {})", source_a.href)
            }
            SyncAction::DeleteA { uid, .. } => {
                write!(f, "delete in storage a (uid: {uid})")
            }
            SyncAction::DeleteB { uid, .. } => {
                write!(f, "delete in storage b (uid: {uid})")
            }
        }
    }
}

/// Operation to execute on a collection during synchronising.
#[derive(PartialEq, Debug, Clone)]
pub enum CollectionAction {
    NoAction(MappingUid),
    SaveToStatus,
    CreateInOne(Side),
    CreateInBoth,
    Delete(MappingUid, Side),
}

impl CollectionAction {
    /// Calculate action for a given collection
    ///
    /// # Note on collection deletion
    ///
    /// Collections should only be deleted if they were found via discovery and discovery is
    /// still enabled. If it was explicitly removed from the configuration, it should remain.
    ///
    /// Therefore, this function should only take as input:
    ///
    /// - Explicitly configured collections
    /// - Discovered collections
    ///
    /// This function MUST NOT be called with collections that only exist in the status database.
    ///
    /// Collections previously auto-discovered and deleted on both sides should never reach this
    /// stage. Explicit collections removed from configuration will also not reach this stage.
    fn new(current_a: bool, current_b: bool, mapping_uid: Option<MappingUid>) -> CollectionAction {
        match (current_a, current_b, mapping_uid) {
            (false, false, _) => CollectionAction::CreateInBoth, // Deleted or missing on both sides.
            (true, true, None) => CollectionAction::SaveToStatus, // New on both sides.
            (true, true, Some(m)) => CollectionAction::NoAction(m), // No change.
            (false, true, Some(m)) => CollectionAction::Delete(m, Side::B), // Deleted from A
            (false, true, None) => CollectionAction::CreateInOne(Side::A), // New in B
            (true, false, None) => CollectionAction::CreateInOne(Side::B), // New in A
            (true, false, Some(m)) => CollectionAction::Delete(m, Side::A), // Deleted from B.
        }
    }

    fn mapping_uid(&self) -> Option<MappingUid> {
        match self {
            CollectionAction::NoAction(mapping_uid) | CollectionAction::Delete(mapping_uid, _) => {
                Some(*mapping_uid)
            }
            _ => None,
        }
    }
}

impl std::fmt::Display for CollectionAction {
    /// Only the action itself is displayed.
    ///
    /// This function is mostly implemented to be used for error reporting.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            CollectionAction::NoAction(_) => write!(f, "no action"),
            CollectionAction::SaveToStatus => write!(f, "save to status"),
            CollectionAction::CreateInOne(side) => write!(f, "create in storage {side}"),
            CollectionAction::CreateInBoth => write!(f, "create in both storages"),
            CollectionAction::Delete(_, side) => write!(f, "delete from {side}"),
        }
    }
}

/// Returns the state of all items for a collection.
///
/// Returns only items that currently exist in the remote storage.
/// Only items that have changed shall have any `data`.
/// If an item has changed `href`, the updated `href` is returned.
async fn items_for_collection(
    status: Option<&StatusDatabase>,
    storage: &dyn Storage,
    collection: &Href,
    side: Side,
    mapping_uid: Option<MappingUid>,
) -> Result<Vec<ItemState>, PlanError> {
    debug!("Resolving state for collection: {collection}.");
    let mut items = Vec::new();

    let prefetched = if let Some(status) = status {
        let mut to_prefetch = Vec::new();

        let listed_items = match storage.list_items(collection).await {
            Ok(i) => i,
            Err(err) if err.kind == ErrorKind::DoesNotExist => return Ok(Vec::new()),
            Err(err) => return Err(err.into()),
        };

        for item_ver in listed_items {
            if let Some(m) = mapping_uid {
                if let Some(prev_item) = status.get_item_by_href(side, &item_ver.href, m)? {
                    if prev_item.etag == item_ver.etag {
                        // Item has not changed; nothing to fetch.
                        items.push(prev_item);
                        continue;
                    } // else: item has changed
                } // else: item is new OR item has moved
            } // else: new mapping
            to_prefetch.push(item_ver.href);
        }

        let to_prefetch = to_prefetch.iter().map(String::as_str).collect::<Vec<_>>();
        storage.get_many_items(&to_prefetch).await?
    } else {
        match storage.get_all_items(collection).await {
            Ok(i) => i,
            Err(err) if err.kind == ErrorKind::DoesNotExist => Vec::with_capacity(0),
            Err(err) => return Err(PlanError::from(err)),
        }
    };

    let prefetched = prefetched
        .into_iter()
        .map(|FetchedItem { href, item, etag }| ItemState {
            href,
            uid: item.ident(),
            etag,
            hash: item.hash(),
            data: Some(item),
        });
    items.extend(prefetched);

    Ok(items)
}

#[derive(Debug)]
pub enum PropertyAction {
    Write { value: String, side: Side },
    Delete(Side),
    ClearStatus,
    UpdateStatus { value: String },
    Conflict,
}

impl std::fmt::Display for PropertyAction {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            PropertyAction::Write { value, side } => write!(f, "Write to {side}: {value}"),
            PropertyAction::Delete(side) => write!(f, "Delete in {side}"),
            PropertyAction::ClearStatus => write!(f, "Clear status"),
            PropertyAction::UpdateStatus { .. } => write!(f, "Update status"),
            PropertyAction::Conflict => write!(f, "Conflict"),
        }
    }
}

#[derive(Debug)]
pub struct PropertyPlan {
    pub(super) property: Property,
    pub(super) action: PropertyAction,
}

impl PropertyPlan {
    async fn create_for_collection(
        pair: &StoragePair,
        mapping: &ResolvedMapping,
        status: Option<&StatusDatabase>,
        uid: Option<MappingUid>,
    ) -> Result<Vec<PropertyPlan>, PlanError> {
        let (props_a, props_b) = match tokio::try_join!(
            pair.storage_a().list_properties(&mapping.a.href),
            pair.storage_b().list_properties(&mapping.b.href),
        ) {
            Ok((a, b)) => (a, b),
            Err(error) => {
                // If a storage doesn't support properties or does not exist,
                // simply no-op (but don't return error).
                return if let ErrorKind::DoesNotExist | ErrorKind::Unsupported = error.kind {
                    Ok(Vec::<PropertyPlan>::new())
                } else {
                    Err(error.into())
                };
            }
        };

        let props_status = match (status, uid) {
            (Some(s), Some(u)) => s.list_properties_for_collection(u)?,
            _ => Vec::with_capacity(0),
        };

        let all_props = props_a
            .iter()
            .chain(props_b.iter())
            .map(|p| p.property)
            .collect::<HashSet<_>>(); // Collecting into HashSet removes duplicates.

        let mut actions = Vec::new();
        for property in all_props {
            // TODO: it is safe to POP from the vec and handle owned data.
            let a = props_a.iter().find(|p| p.property == property);
            let b = props_b.iter().find(|p| p.property == property);
            let state = props_status.iter().find(|p| p.property == property.name());

            let action = match (a, b, state) {
                (None, None, None) => None,
                (None, None, Some(_)) => Some(PropertyAction::ClearStatus),
                (None, Some(b), None) => Some(PropertyAction::Write {
                    value: b.value.clone(),
                    side: Side::A,
                }),
                (None, Some(_), Some(_)) => Some(PropertyAction::Delete(Side::B)),
                (Some(a), None, None) => Some(PropertyAction::Write {
                    value: a.value.clone(),
                    side: Side::B,
                }),
                (Some(_), None, Some(_)) => Some(PropertyAction::Delete(Side::A)),
                (Some(a), Some(b), None) => {
                    if a.value == b.value {
                        Some(PropertyAction::UpdateStatus {
                            value: a.value.clone(),
                        })
                    } else {
                        Some(PropertyAction::Conflict)
                    }
                }
                (Some(a), Some(b), Some(s)) => {
                    if a.value == b.value {
                        if s.value == a.value {
                            None
                        } else {
                            Some(PropertyAction::UpdateStatus {
                                value: a.value.clone(),
                            })
                        }
                    } else if a.value == s.value {
                        Some(PropertyAction::Write {
                            value: b.value.clone(),
                            side: Side::A,
                        })
                    } else if b.value == s.value {
                        Some(PropertyAction::Write {
                            value: a.value.clone(),
                            side: Side::B,
                        })
                    } else {
                        Some(PropertyAction::Conflict)
                    }
                }
            };

            if let Some(action) = action {
                actions.push(PropertyPlan { property, action });
            }
        }

        Ok(actions)
    }
}

#[cfg(test)]
mod test {
    use std::{str::FromStr, sync::Arc};

    use tempfile::Builder;

    use crate::{
        CollectionId, ItemKind,
        base::Storage,
        sync::{
            declare::{CollectionDescription, StoragePair, SyncedCollection},
            plan::{Plan, PlanError, create_mappings_for_pair},
        },
        vdir::VdirStorage,
    };

    #[tokio::test]
    async fn test_plan_no_mappings() {
        let dir_a = Builder::new().prefix("vstorage").tempdir().unwrap();
        let dir_b = Builder::new().prefix("vstorage").tempdir().unwrap();

        let storage_a = Arc::new(
            VdirStorage::builder(dir_a.path().to_path_buf().try_into().unwrap())
                .unwrap()
                .build(ItemKind::Calendar),
        );
        let storage_b = Arc::from(
            VdirStorage::builder(dir_b.path().to_path_buf().try_into().unwrap())
                .unwrap()
                .build(ItemKind::Calendar),
        );

        // This sync would be a no-op, but it's not "wrong".
        let pair = StoragePair::new(storage_a.clone(), storage_b.clone());
        assert!(Plan::new(&pair, None).await.is_ok());
    }

    #[tokio::test]
    async fn test_plan_simple_mapping() {
        let dir_a = Builder::new().prefix("vstorage").tempdir().unwrap();
        let dir_b = Builder::new().prefix("vstorage").tempdir().unwrap();

        let storage_a = Arc::new(
            VdirStorage::builder(dir_a.path().to_path_buf().try_into().unwrap())
                .unwrap()
                .build(ItemKind::Calendar),
        );
        let storage_b = Arc::from(
            VdirStorage::builder(dir_b.path().to_path_buf().try_into().unwrap())
                .unwrap()
                .build(ItemKind::Calendar),
        );
        // This sync is okay.
        let collection = CollectionId::from_str("test").unwrap();
        let pair = StoragePair::new(storage_a.clone(), storage_b.clone())
            .with_mapping(SyncedCollection::direct(collection));

        let mappings = create_mappings_for_pair(&pair).await.unwrap();
        assert_eq!(mappings.len(), 1);

        let plan = Plan::new(&pair, None).await.unwrap();
        assert_eq!(plan.collection_plans.len(), 1);
    }

    #[tokio::test]
    async fn test_plan_duplicate_mapping() {
        let dir_a = Builder::new().prefix("vstorage").tempdir().unwrap();
        let dir_b = Builder::new().prefix("vstorage").tempdir().unwrap();

        let storage_a = Arc::new(
            VdirStorage::builder(dir_a.path().to_path_buf().try_into().unwrap())
                .unwrap()
                .build(ItemKind::Calendar),
        );
        let storage_b = Arc::from(
            VdirStorage::builder(dir_b.path().to_path_buf().try_into().unwrap())
                .unwrap()
                .build(ItemKind::Calendar),
        );

        // Duplicate mapping
        let collection = CollectionId::from_str("test").unwrap();
        let pair = StoragePair::new(storage_a.clone(), storage_b.clone())
            .with_mapping(SyncedCollection::direct(collection.clone()))
            .with_mapping(SyncedCollection::direct(collection));

        let err = create_mappings_for_pair(&pair).await.unwrap_err();
        assert!(matches!(err, PlanError::ConflictingMappings(..)));
    }

    #[tokio::test]
    async fn test_plan_conflicting_mapping() {
        let dir_a = Builder::new().prefix("vstorage").tempdir().unwrap();
        let dir_b = Builder::new().prefix("vstorage").tempdir().unwrap();

        let storage_a = Arc::new(
            VdirStorage::builder(dir_a.path().to_path_buf().try_into().unwrap())
                .unwrap()
                .build(ItemKind::Calendar),
        );
        let storage_b = Arc::from(
            VdirStorage::builder(dir_b.path().to_path_buf().try_into().unwrap())
                .unwrap()
                .build(ItemKind::Calendar),
        );
        // This sync has duplicate items.
        let collection = CollectionId::from_str("test").unwrap();
        let pair = StoragePair::new(storage_a.clone(), storage_b.clone())
            .with_mapping(SyncedCollection::direct(collection.clone()))
            .with_mapping(SyncedCollection::Mapped {
                alias: "test".to_string(),
                a: CollectionDescription::Id { id: collection },
                b: CollectionDescription::Id {
                    id: CollectionId::from_str("test_2").unwrap(),
                },
            });

        let err = create_mappings_for_pair(&pair).await.unwrap_err();
        assert!(matches!(err, PlanError::ConflictingMappings(..)));
    }

    #[tokio::test]
    async fn test_plan_same_from_both_sides() {
        let dir_a = Builder::new().prefix("vstorage").tempdir().unwrap();
        let dir_b = Builder::new().prefix("vstorage").tempdir().unwrap();

        let storage_a = Arc::new(
            VdirStorage::builder(dir_a.path().to_path_buf().try_into().unwrap())
                .unwrap()
                .build(ItemKind::Calendar),
        );
        let storage_b = Arc::from(
            VdirStorage::builder(dir_b.path().to_path_buf().try_into().unwrap())
                .unwrap()
                .build(ItemKind::Calendar),
        );
        // `from_a` and `from_b` with collection existing on both sides.
        // This particular scenario is special-cased.
        std::fs::create_dir(dir_a.path().join("one")).unwrap();
        std::fs::create_dir(dir_b.path().join("one")).unwrap();

        let disco = storage_a.discover_collections().await.unwrap();
        assert_eq!(disco.collections().len(), 1);

        let pair = StoragePair::new(storage_a.clone(), storage_b.clone())
            .with_all_from_a()
            .with_all_from_b();

        let mappings = create_mappings_for_pair(&pair).await.unwrap();
        assert_eq!(mappings.len(), 1);

        let plan = Plan::new(&pair, None).await.unwrap();
        assert_eq!(plan.collection_plans.len(), 1);
    }
}
