// Copyright 2023-2026 Hugo Osvaldo Barrera
//
// SPDX-License-Identifier: EUPL-1.2

//! Item types, fetching, and planning logic.

use std::collections::HashSet;

use log::debug;

use crate::{
    ErrorKind, Href,
    base::{CollectionChanges, FetchedItem, Item, ItemHash, ItemVersion, Storage},
    sync::status::{ItemPairStatus, ItemState, MappingUid, Side, StatusDatabase},
};

use super::PlanError;

/// Result of fetching items for a collection.
#[derive(Default)]
pub(crate) struct ItemsForCollectionResult {
    /// Items found on this side.
    pub items: Vec<SideState>,
    /// New sync token if incremental sync is available.
    pub new_sync_token: Option<String>,
}

/// Item state with data present.
#[derive(PartialEq, Clone)]
pub struct ItemWithData {
    /// Metadata and state for this item.
    pub state: ItemState,
    /// Data for this version of the item.
    pub data: Item,
}

/// Item with optional data (may need fetching).
#[derive(Clone, PartialEq, Debug)]
pub struct ItemSource {
    /// Metadata and state for this item.
    pub state: ItemState,
    /// Data for this version of the item, if available.
    pub data: Option<Item>,
}

impl From<ItemWithData> for ItemSource {
    fn from(item: ItemWithData) -> Self {
        ItemSource {
            state: item.state,
            data: Some(item.data),
        }
    }
}

impl ItemSource {
    /// Convert to `ItemVersion` for the item state by cloning.
    #[must_use]
    pub fn to_item_ver(&self) -> ItemVersion {
        self.state.version.clone()
    }
}

impl std::fmt::Debug for ItemWithData {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ItemWithData")
            .field("state", &self.state)
            .field("data", &"<omitted>")
            .finish()
    }
}

/// Complete analysis of an item across both sides and status.
///
/// Encodes whether an item is new (never synced) or existing (previously synced).
pub enum ItemAnalysis {
    /// Item is new (no previous status entry).
    New(NewItem),
    /// Item exists in status (previously synchronized).
    Existing(ExistingItem),
}

/// New item that has never been synchronized before.
///
/// Uses [`ItemWithData`] because data MUST be fetched; there's no status to
/// compare etag, so we can't know if it's unchanged.
pub enum NewItem {
    /// New item exists only on side A.
    OnlyA { a: ItemWithData },
    /// New item exists only on side B.
    OnlyB { b: ItemWithData },
    /// New item exists on both sides (e.g., created independently).
    OnBoth { a: ItemWithData, b: ItemWithData },
}

/// Existing item which was previously synchronized.
pub struct ExistingItem {
    /// The previous sync status (always present for existing items).
    pub status: ItemPairStatus,
    /// Current presence on each side.
    pub current: ExistingItemPresence,
}

impl ExistingItem {
    /// Create from current side states and status.
    #[must_use]
    pub fn new(
        current_a: Option<SideState>,
        current_b: Option<SideState>,
        status: ItemPairStatus,
    ) -> ExistingItem {
        let current = match (current_a, current_b) {
            (None, None) => ExistingItemPresence::OnNeither,
            (Some(a), None) => ExistingItemPresence::OnlyA { a },
            (None, Some(b)) => ExistingItemPresence::OnlyB { b },
            (Some(a), Some(b)) => ExistingItemPresence::OnBoth { a, b },
        };
        ExistingItem { status, current }
    }

    /// Get the mapping UID from status.
    #[must_use]
    pub fn mapping_uid(&self) -> MappingUid {
        self.status.mapping_uid
    }
}

/// Current presence of an existing item on each side.
///
/// Uses [`SideState`] because data may be skipped if etag matched status.
pub enum ExistingItemPresence {
    /// Item deleted from both sides.
    OnNeither,
    /// Item exists only on side A (deleted from B).
    OnlyA { a: SideState },
    /// Item exists only on side B (deleted from A).
    OnlyB { b: SideState },
    /// Item exists on both sides.
    OnBoth { a: SideState, b: SideState },
}

/// Current state of an item on one side (for existing items only).
#[derive(Clone, Debug)]
pub enum SideState {
    /// Item changed from status (data was fetched).
    Changed { state: ItemState, data: Item },
    /// Item unchanged from status (data not fetched).
    Unchanged { state: ItemState },
}

impl SideState {
    /// Create from a fetched item (changed or new).
    #[must_use]
    pub fn from_fetched(state: ItemState, item: Item) -> Self {
        Self::Changed { state, data: item }
    }

    /// Create for an unchanged item (data not fetched).
    #[must_use]
    pub fn unchanged(state: ItemState) -> Self {
        Self::Unchanged { state }
    }

    /// Get the item state.
    #[must_use]
    pub fn state(&self) -> &ItemState {
        match self {
            Self::Changed { state, .. } | Self::Unchanged { state } => state,
        }
    }

    /// Convert to `ItemVersion` without copying.
    #[must_use]
    pub fn into_item_ver(self) -> ItemVersion {
        match self {
            SideState::Changed { state, .. } | SideState::Unchanged { state } => state.version,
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

// Fetching ===================================================================

/// Returns the state of all items for a collection as [`SideState`].
///
/// This loads item state from storage, using the status database to optimize fetching
/// by skipping items that haven't changed according to their etags.
///
/// For unchanged items (etag matches status), `data` shall be `None`.
/// For changed or new items, `data` shall be `Some(item)`.
///
/// Uses [`Storage::changed_since`] if available.
// XXX: Items missing in the results set are interpreted as "deleted".
// XXX: With sync-token: we need to manually include unchanged items from the status.
// XXX: Without sync-token: unchanged items are naturally listed.
pub(crate) async fn items_for_collection(
    status: Option<&StatusDatabase>,
    storage: &dyn Storage,
    collection: &Href,
    side: Side,
    mapping_uid: Option<MappingUid>,
) -> Result<ItemsForCollectionResult, PlanError> {
    debug!("Resolving state for collection: {collection}.");

    let stored_token = match (status, mapping_uid) {
        (Some(s), Some(m)) => s.get_sync_token(m, side)?,
        _ => None,
    };

    match storage
        .changed_since(collection, stored_token.as_deref())
        .await
    {
        Ok(changes) => {
            debug!(
                "changed_since: {} changed, {} deleted (bootstrap={})",
                changes.changed.len(),
                changes.deleted.len(),
                stored_token.is_none()
            );
            return items_via_synctoken(status, storage, mapping_uid, side, changes).await;
        }
        Err(err) if err.kind == ErrorKind::Unsupported => {
            debug!("Storage does not support changed_since, using list_items.");
        }
        Err(err) if err.kind == ErrorKind::Unavailable => {
            debug!("Server does not support sync tokens, using list_items.");
        }
        Err(err) => return Err(err.into()),
    }

    // Fallback: sync token not supported.
    items_via_list(status, storage, collection, side, mapping_uid).await
}

/// Fetch items using standard [`Storage::list_items`] + `ETag` comparison.
async fn items_via_list(
    status: Option<&StatusDatabase>,
    storage: &dyn Storage,
    collection: &Href,
    side: Side,
    mapping_uid: Option<MappingUid>,
) -> Result<ItemsForCollectionResult, PlanError> {
    let mut items = Vec::new();

    let prefetched = if let Some(status) = status {
        let mut to_prefetch = Vec::new();

        let listed_items = match storage.list_items(collection).await {
            Ok(i) => i,
            Err(err) if err.kind == ErrorKind::DoesNotExist => {
                return Ok(ItemsForCollectionResult::default());
            }
            Err(err) => return Err(err.into()),
        };

        for item_ver in listed_items {
            if let Some(m) = mapping_uid {
                if let Some(from_status) = status.get_item_by_href(side, &item_ver.href, m)? {
                    if from_status.etag(side) == &item_ver.etag {
                        // Unchanged - use hash from status, no data
                        let version = match side {
                            Side::A => &from_status.a,
                            Side::B => &from_status.b,
                        };
                        items.push(SideState::unchanged(ItemState {
                            version: version.clone(),
                            uid: from_status.uid.clone(),
                            hash: from_status.hash.clone(),
                        }));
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
        .map(|FetchedItem { href, item, etag }| {
            SideState::from_fetched(
                ItemState {
                    version: ItemVersion::new(href, etag),
                    uid: item.ident(),
                    hash: item.hash(),
                },
                item,
            )
        });
    items.extend(prefetched);

    Ok(ItemsForCollectionResult {
        items,
        new_sync_token: None,
    })
}

/// Fetch items using incremental sync via `changed_since`.
async fn items_via_synctoken(
    status: Option<&StatusDatabase>,
    storage: &dyn Storage,
    mapping_uid: Option<MappingUid>,
    side: Side,
    changes: CollectionChanges,
) -> Result<ItemsForCollectionResult, PlanError> {
    let mut items = Vec::new();

    if !changes.changed.is_empty() {
        let hrefs: Vec<&str> = changes.changed.iter().map(Href::as_str).collect();
        let fetched = storage.get_many_items(&hrefs).await?;
        for FetchedItem { href, item, etag } in fetched {
            items.push(SideState::Changed {
                state: ItemState {
                    version: ItemVersion::new(href, etag),
                    uid: item.ident(),
                    hash: item.hash(),
                },
                data: item,
            });
        }
    }
    // Deleted items are omitted from the return value.

    // Items not changed (nor deleted) need to be in the result set.
    if let (Some(status), Some(mapping_uid)) = (status, mapping_uid) {
        let changed_or_deleted: HashSet<&str> = changes
            .deleted
            .iter()
            .chain(changes.changed.iter())
            .map(Href::as_str)
            .collect();

        for item_state in status.get_all_items(mapping_uid, side)? {
            if !changed_or_deleted.contains(item_state.version.href.as_str()) {
                items.push(SideState::Unchanged { state: item_state });
            }
        }
    }

    Ok(ItemsForCollectionResult {
        items,
        new_sync_token: changes.new_state,
    })
}
