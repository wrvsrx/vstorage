// Copyright 2023-2025 Hugo Osvaldo Barrera
//
// SPDX-License-Identifier: EUPL-1.2

//! Plan for a synchronisation.
//!
//! This module handles collection mapping resolution and provides types for sync operations.

use futures_util::Stream;
use log::debug;
use log::warn;
use std::collections::HashSet;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::Context;
use std::task::Poll;

use crate::sync::operation::Operation;
use crate::sync::status::ItemPairStatus;
use crate::sync::status::ItemState;
use crate::sync::stream::PlanStreamState;
use crate::{
    CollectionId, ErrorKind, Href,
    base::{Item, ItemHash, ItemVersion, Property, Storage},
    disco::{DiscoveredCollection, Discovery},
    sync::{
        conflict::ConflictInfo,
        declare::StoragePair,
        ordering::{CompletionDroppedError, DeletionBarrier, DeletionCompletionHandle},
        status::{MappingUid, StatusDatabase, StatusForItem},
    },
};

use super::{
    declare::{CollectionDescription, SyncedCollection},
    operation::{
        CreateInA, CreateInB, DeleteA, DeleteB, ItemOp, MappingUidSource, PropertyOp, StatusOnly,
        UpdateA, UpdateB,
    },
    status::{FindStaleMappingsError, Side, StatusError},
};

/// Error that occurs when planning synchronisation operations.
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

    /// Completion handle dropped before signaling.
    #[error("Completion handle dropped before signaling: {0}")]
    CompletionDropped(#[from] CompletionDroppedError),
}

// Type alias for readability.
type NextFuture = Pin<
    Box<
        dyn Future<Output = Option<(Result<Operation, PlanError>, PlanStreamState)>>
            + Send
            + 'static,
    >,
>;

/// Stream generating actions that would synchronise a pair of storages.
///
/// In order to inspect the stream or export it into a human-readable format, collect it into
/// memory first.
///
/// Operations are streamed in order:
///
/// 1. Collection operations (create/update).
/// 2. Item operation.
/// 3. Property operations.
/// 4. Collection deletions (after items cleared).
///
/// It is safe to run operations concurrently; operations contain handles to ensure dependant
/// operations wait for others before running.
pub struct Plan {
    state: Option<PlanStreamState>,
    pending: Option<NextFuture>,
}

impl Plan {
    /// Create a new plan for a given storage pair.
    ///
    /// # Errors
    ///
    /// Returns an error if collection discovery or mapping resolution fails.
    pub async fn new(
        pair: StoragePair,
        status: Option<Arc<StatusDatabase>>,
    ) -> Result<Plan, PlanError> {
        let mappings = create_mappings_for_pair(&pair).await?;

        let mut stale_mappings = None;
        if let Some(ref status) = status {
            let mut active_uids = Vec::new();
            for mapping in &mappings {
                if let Ok(Some(uid)) =
                    status.get_mapping_uid(mapping.a().href(), mapping.b().href())
                {
                    active_uids.push(uid);
                }
            }

            let stale = status.find_stale_mappings(active_uids.into_iter())?;
            if !stale.is_empty() {
                stale_mappings = Some(stale);
            }
        }

        let state = PlanStreamState {
            pair,
            status,
            mappings: mappings.into_iter(),
            current_collection: None,
            stale_mappings,
        };

        Ok(Plan {
            state: Some(state),
            pending: None,
        })
    }
}

impl Stream for Plan {
    type Item = Result<Operation, PlanError>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.as_mut().get_mut();

        loop {
            if let Some(ref mut fut) = this.pending {
                return match fut.as_mut().poll(cx) {
                    Poll::Ready(Some((result, new_state))) => {
                        this.pending = None;
                        this.state = Some(new_state);
                        Poll::Ready(Some(result))
                    }
                    Poll::Ready(None) => {
                        this.pending = None;
                        this.state = None;
                        Poll::Ready(None)
                    }
                    Poll::Pending => Poll::Pending,
                };
            }

            if let Some(state) = this.state.take() {
                this.pending = Some(Box::pin(state.next_operation()));
                // Next loop polls future.
            } else {
                return Poll::Ready(None); // Done.
            }
        }
    }
}

/// Resolve all collection mappings for a given pair.
pub(super) async fn create_mappings_for_pair(
    pair: &StoragePair,
) -> Result<Vec<Arc<ResolvedMapping>>, PlanError> {
    let mut mappings = Vec::<Arc<ResolvedMapping>>::with_capacity(pair.mappings.len());

    let (disco_a, disco_b) = tokio::join!(
        pair.storage_a.discover_collections(),
        pair.storage_b.discover_collections(),
    );
    let disco_a = disco_a.map_err(PlanError::DiscoveryFailedA)?;
    let disco_b = disco_b.map_err(PlanError::DiscoveryFailedA)?;

    for mapping in pair.mappings.iter() {
        mappings.push(Arc::new(
            ResolvedMapping::from_declared_mapping(
                mapping,
                pair.storage_a.as_ref(),
                pair.storage_b.as_ref(),
                &disco_a,
                &disco_b,
            )
            .await?,
        ));
    }

    if pair.all_from_a {
        debug!("Adding collections from a");
        mappings.reserve(disco_a.collection_count());
        for collection in disco_a.collections() {
            mappings.push(Arc::new(ResolvedMapping {
                alias: format!("id:{}", collection.id()),
                a: ResolvedCollection {
                    href: collection.href().to_string(),
                    id: Some(collection.id().clone()),
                    exists: true,
                },
                b: resolve_mapping_counterpart(collection, &disco_b, pair.storage_b().as_ref())?,
            }));
        }
    }
    if pair.all_from_b {
        debug!("Adding collections from b");
        mappings.reserve(disco_b.collection_count());
        for collection in disco_b.collections() {
            let mapping = Arc::new(ResolvedMapping {
                alias: format!("id:{}", collection.id()),
                a: resolve_mapping_counterpart(collection, &disco_a, pair.storage_a().as_ref())?,
                b: ResolvedCollection {
                    href: collection.href().to_string(),
                    id: Some(collection.id().clone()),
                    exists: true,
                },
            });
            // A mapping might already be present if we used `from_a`.
            if mappings.iter().any(|m| m.as_ref() == mapping.as_ref()) {
                debug!("Skipping mapping; already present.");
            } else {
                mappings.push(mapping);
            }
        }
    }
    check_for_duplicate_mappings(&mappings)?;
    Ok(mappings)
}

fn check_for_duplicate_mappings(mappings: &[Arc<ResolvedMapping>]) -> Result<(), PlanError> {
    let mut seen = Vec::<(&Href, &Href)>::new(); // Contains (href_a, href_b)

    for mapping in mappings {
        if let Some(conflict) = seen.iter().find_map(|s| {
            if s.0 == &mapping.a.href {
                Some(PlanError::ConflictingMappings(Side::A, s.0.clone()))
            } else if s.1 == &mapping.b.href {
                Some(PlanError::ConflictingMappings(Side::B, s.1.clone()))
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
    pub(super) alias: String,
    pub(super) a: ResolvedCollection,
    pub(super) b: ResolvedCollection,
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
                alias: alias.clone(),
                a: ResolvedCollection::from_declaration(a, disco_a, storage_a).await?,
                b: ResolvedCollection::from_declaration(b, disco_b, storage_b).await?,
            }),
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
    pub(super) id: Option<CollectionId>,
    pub(super) href: Href,
    pub(super) exists: bool,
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

/// Item state with data present.
#[derive(PartialEq, Clone)]
pub struct ItemWithData {
    /// Metadata and state for this item.
    pub state: ItemState,
    /// Data for this version of the item.
    pub data: Item,
}

impl std::fmt::Debug for ItemWithData {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ItemWithData")
            .field("state", &self.state)
            .field("data", &"<omitted>")
            .finish()
    }
}

impl ItemWithData {
    /// Create an [`ItemVersion`] by copying the `href` and `etag`.
    #[must_use]
    pub fn to_item_ver(&self) -> ItemVersion {
        ItemVersion {
            href: self.state.href.clone(),
            etag: self.state.etag.clone(),
        }
    }
}

impl From<ItemWithData> for ItemVersion {
    fn from(value: ItemWithData) -> Self {
        ItemVersion {
            href: value.state.href,
            etag: value.state.etag,
        }
    }
}

/// Type-safe wrapper for item versions, ensuring consistent A/B ordering.
#[derive(PartialEq, Debug, Clone)]
pub struct StatusVersions {
    pub a: ItemVersion,
    pub b: ItemVersion,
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

/// Status of a previously synchronised item with its mapping UID.
pub(super) struct StatusForItemWithUid {
    pub status: StatusForItem,
    pub mapping_uid: MappingUid,
}

/// Data for an item, encoding whether it's changed or unchanged.
///
/// If an item has changed or is new, then an instance for it shall be of variant `Changed`.
///
/// The counter reciprocal is not necessarily true; an item may have changed and converged back to
/// its original form. In this last case, an item shall be unchanged but of variant `Changed`.
#[derive(Clone, PartialEq)]
pub enum ItemDataSource {
    /// Item has full data available (new or changed from previous sync).
    Changed(Item),
    /// Item is unchanged from previous sync.
    Unchanged {
        mapping_uid: MappingUid,
        previous_hash: ItemHash,
        previous_a: ItemVersion,
        previous_b: ItemVersion,
    },
}

impl std::fmt::Debug for ItemDataSource {
    #[inline]
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        let data_info = match &self {
            ItemDataSource::Changed(_) => "Changed",
            ItemDataSource::Unchanged { .. } => "Unchanged",
        };
        f.write_str(data_info)
    }
}

/// Item with data for sync operation planning.
///
/// Combines item metadata with data content, encoding whether it's changed or unchanged
/// from the previous sync. Used exclusively in the operation planning phase to determine
/// what sync operations to perform.
#[derive(PartialEq, Clone, Debug)]
pub struct ItemForPlanning {
    /// Metadata for the item.
    pub state: ItemState,
    /// Data for this version of the item.
    pub data: ItemDataSource,
}

impl PartialEq<ItemVersion> for ItemForPlanning {
    fn eq(&self, other: &ItemVersion) -> bool {
        self.state.href.eq(&other.href) && self.state.etag.eq(&other.etag)
    }
}

impl ItemForPlanning {
    /// Create an [`ItemVersion`] by copying the `href` and `etag`.
    #[must_use]
    pub fn to_item_ver(&self) -> ItemVersion {
        self.state.to_item_ver()
    }

    /// Convert from a pair status for the specified side.
    ///
    /// Extracts the appropriate data based on the being queried.
    pub(super) fn unchanged(pair: &ItemPairStatus, side: Side) -> ItemForPlanning {
        use crate::sync::status::Side;

        let current = match side {
            Side::A => &pair.status.a,
            Side::B => &pair.status.b,
        };

        ItemForPlanning {
            state: ItemState {
                href: current.href.clone(),
                uid: pair.status.uid.clone(),
                etag: current.etag.clone(),
                hash: pair.status.hash.clone(),
            },
            data: ItemDataSource::Unchanged {
                mapping_uid: pair.mapping_uid,
                previous_hash: pair.status.hash.clone(),
                previous_a: pair.status.a.clone(),
                previous_b: pair.status.b.clone(),
            },
        }
    }
}

/// Convert `ItemForPlanning` to `ItemWithData` with given data.
#[must_use]
fn item_with_data(item: &ItemForPlanning, data: &Item) -> ItemWithData {
    ItemWithData {
        state: item.state.clone(),
        data: data.clone(),
    }
}

/// Handle case where item exists on neither side.
fn plan_neither_exists(
    previous: Option<StatusForItemWithUid>,
    uid: &str,
    on_complete: Option<DeletionCompletionHandle>,
) -> ItemOp {
    match previous {
        None => unreachable!("no action for item that doesn't exist anywhere"),
        Some(prev) => {
            // Was in status, now deleted from both. Clear status.
            ItemOp::StatusOnly(StatusOnly {
                action: StatusAction::Clear {
                    uid: uid.to_string(),
                },
                mapping_uid: MappingUidSource::Immediate(prev.mapping_uid),
                on_complete,
            })
        }
    }
}

/// Handle case where item exists only on side B.
fn plan_only_b_exists(
    b: &ItemForPlanning,
    previous: Option<StatusForItemWithUid>,
    mapping: &ResolvedMapping,
    mapping_uid_source: MappingUidSource,
    on_complete: Option<DeletionCompletionHandle>,
) -> ItemOp {
    match &b.data {
        ItemDataSource::Changed(data_b) => match previous {
            None => ItemOp::CreateInA(CreateInA {
                source_b: item_with_data(b, data_b),
                collection_a: mapping.a().href().clone(),
                mapping_uid: mapping_uid_source,
                on_complete,
            }),
            Some(prev) => {
                if b.state.hash == prev.status.hash {
                    ItemOp::DeleteB(DeleteB {
                        target_b: b.to_item_ver(),
                        uid: b.state.uid.clone(),
                        mapping_uid: prev.mapping_uid,
                        on_complete,
                    })
                } else {
                    warn!("Item deleted in A but changed in B: {}.", b.state.uid);
                    ItemOp::CreateInA(CreateInA {
                        source_b: item_with_data(b, data_b),
                        collection_a: mapping.a().href().clone(),
                        mapping_uid: MappingUidSource::Immediate(prev.mapping_uid),
                        on_complete,
                    })
                }
            }
        },
        ItemDataSource::Unchanged { mapping_uid, .. } => ItemOp::DeleteB(DeleteB {
            target_b: b.to_item_ver(),
            uid: b.state.uid.clone(),
            mapping_uid: *mapping_uid,
            on_complete,
        }),
    }
}

/// Handle case where item exists only on side A.
fn plan_only_a_exists(
    a: &ItemForPlanning,
    previous: Option<StatusForItemWithUid>,
    mapping: &ResolvedMapping,
    mapping_uid_source: MappingUidSource,
    on_complete: Option<DeletionCompletionHandle>,
) -> ItemOp {
    match &a.data {
        ItemDataSource::Changed(data_a) => match previous {
            None => ItemOp::CreateInB(CreateInB {
                source_a: item_with_data(a, data_a),
                collection_b: mapping.b().href().clone(),
                mapping_uid: mapping_uid_source,
                on_complete,
            }),
            Some(prev) => {
                if a.state.hash == prev.status.hash {
                    ItemOp::DeleteA(DeleteA {
                        target_a: a.to_item_ver(),
                        uid: a.state.uid.clone(),
                        mapping_uid: prev.mapping_uid,
                        on_complete,
                    })
                } else {
                    warn!("Item deleted in B but changed in A: {}.", a.state.uid);
                    ItemOp::CreateInB(CreateInB {
                        source_a: item_with_data(a, data_a),
                        collection_b: mapping.b().href().clone(),
                        mapping_uid: MappingUidSource::Immediate(prev.mapping_uid),
                        on_complete,
                    })
                }
            }
        },
        ItemDataSource::Unchanged { mapping_uid, .. } => ItemOp::DeleteA(DeleteA {
            target_a: a.to_item_ver(),
            uid: a.state.uid.clone(),
            mapping_uid: *mapping_uid,
            on_complete,
        }),
    }
}

/// Handle case where both items have changed (or are new).
#[allow(clippy::too_many_arguments)]
fn plan_both_changed(
    a: &ItemForPlanning,
    b: &ItemForPlanning,
    data_a: &Item,
    data_b: &Item,
    previous: Option<StatusForItemWithUid>,
    mapping: &Arc<ResolvedMapping>,
    mapping_uid_source: MappingUidSource,
    on_complete: Option<DeletionCompletionHandle>,
) -> Option<ItemOp> {
    match previous {
        None => {
            if a.state.hash == b.state.hash {
                Some(ItemOp::StatusOnly(StatusOnly {
                    action: StatusAction::Insert {
                        uid: a.state.uid.clone(),
                        hash: a.state.hash.clone(),
                        versions: StatusVersions {
                            a: a.to_item_ver(),
                            b: b.to_item_ver(),
                        },
                    },
                    mapping_uid: mapping_uid_source.clone(),
                    on_complete,
                }))
            } else {
                Some(ItemOp::Conflict {
                    info: ConflictInfo {
                        a: item_with_data(a, data_a),
                        b: item_with_data(b, data_b),
                        old: None,
                        collection_a: mapping.a().href().clone(),
                        collection_b: mapping.b().href().clone(),
                    },
                    mapping: mapping.clone(),
                    mapping_uid: mapping_uid_source,
                    deletion_completion: on_complete,
                })
            }
        }
        Some(prev) => {
            let a_changed = a.state.hash != prev.status.hash;
            let b_changed = b.state.hash != prev.status.hash;

            if a.state.hash == b.state.hash {
                if a.state.hash != prev.status.hash || *a != prev.status.a || *b != prev.status.b {
                    Some(ItemOp::StatusOnly(StatusOnly {
                        action: StatusAction::Update {
                            hash: a.state.hash.clone(),
                            old: StatusVersions {
                                a: prev.status.a,
                                b: prev.status.b,
                            },
                            new: StatusVersions {
                                a: a.to_item_ver(),
                                b: b.to_item_ver(),
                            },
                        },
                        mapping_uid: MappingUidSource::Immediate(prev.mapping_uid),
                        on_complete,
                    }))
                } else {
                    None
                }
            } else if !a_changed {
                Some(ItemOp::UpdateA(UpdateA {
                    source_b: item_with_data(b, data_b),
                    target_a: a.to_item_ver(),
                    old: Some(StatusVersions {
                        a: prev.status.a,
                        b: prev.status.b,
                    }),
                    mapping_uid: prev.mapping_uid,
                    on_complete,
                }))
            } else if !b_changed {
                Some(ItemOp::UpdateB(UpdateB {
                    source_a: item_with_data(a, data_a),
                    target_b: b.to_item_ver(),
                    old: Some(StatusVersions {
                        a: prev.status.a,
                        b: prev.status.b,
                    }),
                    mapping_uid: prev.mapping_uid,
                    on_complete,
                }))
            } else {
                Some(ItemOp::Conflict {
                    info: ConflictInfo {
                        a: item_with_data(a, data_a),
                        b: item_with_data(b, data_b),
                        old: Some(StatusVersions {
                            a: prev.status.a,
                            b: prev.status.b,
                        }),
                        collection_a: mapping.a().href().clone(),
                        collection_b: mapping.b().href().clone(),
                    },
                    mapping: Arc::clone(mapping),
                    mapping_uid: MappingUidSource::Immediate(prev.mapping_uid),
                    deletion_completion: on_complete,
                })
            }
        }
    }
}

/// Handle case where both items are unchanged from previous sync.
fn plan_both_unchanged(
    a: &ItemForPlanning,
    b: &ItemForPlanning,
    mapping_uid: MappingUid,
    previous_a: &ItemVersion,
    previous_b: &ItemVersion,
    on_complete: Option<DeletionCompletionHandle>,
) -> Option<ItemOp> {
    // Both unchanged from status. Check if href/etag drifted.
    if *a != *previous_a || *b != *previous_b {
        Some(ItemOp::StatusOnly(StatusOnly {
            action: StatusAction::Update {
                hash: a.state.hash.clone(),
                old: StatusVersions {
                    a: previous_a.clone(),
                    b: previous_b.clone(),
                },
                new: StatusVersions {
                    a: a.to_item_ver(),
                    b: b.to_item_ver(),
                },
            },
            mapping_uid: MappingUidSource::Immediate(mapping_uid),
            on_complete,
        }))
    } else {
        None
    }
}

/// Handle case where item exists on both sides.
fn plan_both_exist(
    a: &ItemForPlanning,
    b: &ItemForPlanning,
    previous: Option<StatusForItemWithUid>,
    mapping: &Arc<ResolvedMapping>,
    mapping_uid_source: MappingUidSource,
    on_complete: Option<DeletionCompletionHandle>,
) -> Option<ItemOp> {
    match (&a.data, &b.data) {
        (ItemDataSource::Changed(data_a), ItemDataSource::Changed(data_b)) => plan_both_changed(
            a,
            b,
            data_a,
            data_b,
            previous,
            mapping,
            mapping_uid_source,
            on_complete,
        ),
        (
            ItemDataSource::Changed(data_a),
            ItemDataSource::Unchanged {
                mapping_uid,
                previous_hash,
                previous_a,
                previous_b,
            },
        ) => {
            let mapping_uid = *mapping_uid;
            if a.state.hash == *previous_hash {
                None
            } else {
                Some(ItemOp::UpdateB(UpdateB {
                    source_a: item_with_data(a, data_a),
                    target_b: b.to_item_ver(),
                    old: Some(StatusVersions {
                        a: previous_a.clone(),
                        b: previous_b.clone(),
                    }),
                    mapping_uid,
                    on_complete,
                }))
            }
        }
        (
            ItemDataSource::Unchanged {
                mapping_uid,
                previous_hash,
                previous_a,
                previous_b,
            },
            ItemDataSource::Changed(data_b),
        ) => {
            let mapping_uid = *mapping_uid;
            if b.state.hash == *previous_hash {
                None
            } else {
                Some(ItemOp::UpdateA(UpdateA {
                    source_b: item_with_data(b, data_b),
                    target_a: a.to_item_ver(),
                    old: Some(StatusVersions {
                        a: previous_a.clone(),
                        b: previous_b.clone(),
                    }),
                    mapping_uid,
                    on_complete,
                }))
            }
        }
        (
            ItemDataSource::Unchanged {
                mapping_uid,
                previous_a,
                previous_b,
                ..
            },
            ItemDataSource::Unchanged { .. },
        ) => plan_both_unchanged(a, b, *mapping_uid, previous_a, previous_b, on_complete),
    }
}

/// Generate an item operation based on current state and previous synchronisation status.
///
/// See [`ItemDataSource`]!
pub(super) fn generate_item_operation(
    current_a: Option<&ItemForPlanning>,
    current_b: Option<&ItemForPlanning>,
    previous: Option<StatusForItemWithUid>,
    uid: &str,
    mapping: &Arc<ResolvedMapping>,
    mapping_uid_source: MappingUidSource,
    on_complete: Option<&DeletionBarrier>,
) -> Option<ItemOp> {
    let on_complete = on_complete.map(DeletionBarrier::completion_handle);

    // Use data presence to determine the operation
    // Invariant: data.is_some() means new or changed, data.is_none() means unchanged
    match (current_a, current_b) {
        (None, None) => Some(plan_neither_exists(previous, uid, on_complete)),
        (None, Some(b)) => Some(plan_only_b_exists(
            b,
            previous,
            mapping,
            mapping_uid_source,
            on_complete,
        )),
        (Some(a), None) => Some(plan_only_a_exists(
            a,
            previous,
            mapping,
            mapping_uid_source,
            on_complete,
        )),
        (Some(a), Some(b)) => {
            plan_both_exist(a, b, previous, mapping, mapping_uid_source, on_complete)
        }
    }
}

/// Returns the state of all items for a collection.
///
/// This loads item state from storage, using the status database to optimize fetching
/// by skipping items that haven't changed according to their etags.
pub(super) async fn items_for_collection(
    status: Option<&StatusDatabase>,
    storage: &dyn Storage,
    collection: &Href,
    side: Side,
    mapping_uid: Option<MappingUid>,
) -> Result<Vec<ItemForPlanning>, PlanError> {
    use crate::base::FetchedItem;
    use log::debug;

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
                if let Some(from_status) = status.get_item_by_href(side, &item_ver.href, m)? {
                    if from_status.etag(side) == &item_ver.etag {
                        items.push(ItemForPlanning::unchanged(&from_status, side));
                        continue;
                    }
                }
            }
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
        .map(|FetchedItem { href, item, etag }| ItemForPlanning {
            state: ItemState {
                href,
                uid: item.ident(),
                etag,
                hash: item.hash(),
            },
            data: ItemDataSource::Changed(item),
        });
    items.extend(prefetched);

    Ok(items)
}

/// Load properties and directly create property operations.
#[allow(clippy::too_many_lines)]
pub(super) async fn load_and_create_property_operations(
    mapping: &Arc<ResolvedMapping>,
    mapping_uid: Option<MappingUid>,
    pair: &StoragePair,
    status: Option<&StatusDatabase>,
    deletion_completion: Option<&DeletionBarrier>,
) -> Result<Vec<PropertyOp>, PlanError> {
    let (props_a, props_b) = match tokio::try_join!(
        pair.storage_a().list_properties(mapping.a().href()),
        pair.storage_b().list_properties(mapping.b().href()),
    ) {
        Ok((a, b)) => (a, b),
        Err(error) => {
            // If storage doesn't support properties or doesn't exist, return empty
            return if let ErrorKind::DoesNotExist | ErrorKind::Unsupported = error.kind {
                Ok(Vec::new())
            } else {
                Err(error.into())
            };
        }
    };

    let props_status = match (status, mapping_uid) {
        (Some(s), Some(u)) => s.list_properties_for_collection(u)?,
        _ => Vec::with_capacity(0),
    };

    let all_props: HashSet<Property> = props_a
        .iter()
        .chain(props_b.iter())
        .map(|p| p.property)
        .collect();

    // Properties require a mapping_uid. For new collections (CreateInBoth, SaveToStatus),
    // we don't have one yet, so we skip properties until the collection is created.
    let Some(mapping_uid) = mapping_uid else {
        return Ok(Vec::new());
    };
    let deletion_completion_handle = deletion_completion.map(DeletionBarrier::completion_handle);

    let mut operations = Vec::new();
    for property in all_props {
        let a = props_a.iter().find(|p| p.property == property);
        let b = props_b.iter().find(|p| p.property == property);
        let state_prop = props_status.iter().find(|p| p.property == property.name());

        let operation = match (a, b, state_prop) {
            (None, None, None) => None,
            (None, None, Some(_)) => Some(PropertyOp::ClearStatus {
                property,
                mapping: mapping.clone(),
                mapping_uid,
                deletion_completion: deletion_completion_handle.clone(),
            }),
            (None, Some(b), None) => Some(PropertyOp::Write {
                property,
                value: b.value.clone(),
                side: Side::A,
                mapping: mapping.clone(),
                mapping_uid,
                deletion_completion: deletion_completion_handle.clone(),
            }),
            (None, Some(_), Some(_)) => Some(PropertyOp::Delete {
                property,
                side: Side::B,
                mapping: mapping.clone(),
                mapping_uid,
                deletion_completion: deletion_completion_handle.clone(),
            }),
            (Some(a), None, None) => Some(PropertyOp::Write {
                property,
                value: a.value.clone(),
                side: Side::B,
                mapping: mapping.clone(),
                mapping_uid,
                deletion_completion: deletion_completion_handle.clone(),
            }),
            (Some(_), None, Some(_)) => Some(PropertyOp::Delete {
                property,
                side: Side::A,
                mapping: mapping.clone(),
                mapping_uid,
                deletion_completion: deletion_completion_handle.clone(),
            }),
            (Some(a), Some(b), None) => {
                if a.value == b.value {
                    Some(PropertyOp::UpdateStatus {
                        property,
                        value: a.value.clone(),
                        mapping: mapping.clone(),
                        mapping_uid,
                        deletion_completion: deletion_completion_handle.clone(),
                    })
                } else {
                    Some(PropertyOp::PropertyConflict {
                        property,
                        value_a: a.value.clone(),
                        value_b: b.value.clone(),
                        mapping: mapping.clone(),
                        mapping_uid,
                        deletion_completion: deletion_completion_handle.clone(),
                    })
                }
            }
            (Some(a), Some(b), Some(s)) => {
                if a.value == b.value {
                    if s.value == a.value {
                        None
                    } else {
                        Some(PropertyOp::UpdateStatus {
                            property,
                            value: a.value.clone(),
                            mapping: mapping.clone(),
                            mapping_uid,
                            deletion_completion: deletion_completion_handle.clone(),
                        })
                    }
                } else if a.value == s.value {
                    Some(PropertyOp::Write {
                        property,
                        value: b.value.clone(),
                        side: Side::A,
                        mapping: mapping.clone(),
                        mapping_uid,
                        deletion_completion: deletion_completion_handle.clone(),
                    })
                } else if b.value == s.value {
                    Some(PropertyOp::Write {
                        property,
                        value: a.value.clone(),
                        side: Side::B,
                        mapping: mapping.clone(),
                        mapping_uid,
                        deletion_completion: deletion_completion_handle.clone(),
                    })
                } else {
                    Some(PropertyOp::PropertyConflict {
                        property,
                        value_a: a.value.clone(),
                        value_b: b.value.clone(),
                        mapping: mapping.clone(),
                        mapping_uid,
                        deletion_completion: deletion_completion_handle.clone(),
                    })
                }
            }
        };

        if let Some(op) = operation {
            operations.push(op);
        }
    }

    Ok(operations)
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
            plan::{PlanError, create_mappings_for_pair},
        },
        vdir::VdirStorage,
    };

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
        // When the same collection exists on both sides and we discover from both,
        // it should result in one mapping (not duplicated).
        assert_eq!(mappings.len(), 1);
    }
}
