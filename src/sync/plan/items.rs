// Copyright 2023-2026 Hugo Osvaldo Barrera
//
// SPDX-License-Identifier: EUPL-1.2

//! Item types, fetching, and planning logic.

use std::sync::Arc;

use log::{debug, warn};

use crate::{
    ErrorKind, Href,
    base::{FetchedItem, Item, ItemHash, ItemVersion, Storage},
    sync::{
        conflict::ConflictInfo,
        operation::{
            CreateInA, CreateInB, DeleteA, DeleteB, ItemOp, MappingUidSource, StatusOnly, UpdateA,
            UpdateB,
        },
        ordering::DeletionCompletionHandle,
        status::{ItemPairStatus, ItemState, MappingUid, Side, StatusDatabase, StatusForItem},
    },
};

use super::{PlanError, changes::ItemChange, mapping::ResolvedMapping};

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
    /// Create `ItemSource` with data.
    #[must_use]
    pub fn new(item: &ItemForPlanning, data: &Item) -> Self {
        ItemSource {
            state: item.state.clone(),
            data: Some(data.clone()),
        }
    }

    /// Convert to `ItemVersion` for the item state.
    #[must_use]
    pub fn to_item_ver(&self) -> ItemVersion {
        self.state.to_item_ver()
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
pub struct StatusForItemWithUid {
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
    pub(in crate::sync) fn unchanged(pair: &ItemPairStatus, side: Side) -> ItemForPlanning {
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

// Fetching ===================================================================

/// Returns the state of all items for a collection.
///
/// This loads item state from storage, using the status database to optimize fetching
/// by skipping items that haven't changed according to their etags.
pub(crate) async fn items_for_collection(
    status: Option<&StatusDatabase>,
    storage: &dyn Storage,
    collection: &Href,
    side: Side,
    mapping_uid: Option<MappingUid>,
) -> Result<Vec<ItemForPlanning>, PlanError> {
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

// Planning ===================================================================

/// Convert [`ItemForPlanning`] to [`ItemWithData`] with given data.
#[must_use]
fn item_with_data(item: &ItemForPlanning, data: &Item) -> ItemWithData {
    ItemWithData {
        state: item.state.clone(),
        data: data.clone(),
    }
}

/// Detect the state change for an item.
///
/// Pure state comparison without making decisions about what operations to perform. It returns an
/// [`ItemChange`](super::changes::ItemChange) that describes what has changed.
pub(crate) fn detect_item_change(
    current_a: Option<ItemForPlanning>,
    current_b: Option<ItemForPlanning>,
    previous: Option<StatusForItemWithUid>,
    uid: String,
) -> super::changes::ItemChange {
    match (current_a, current_b, previous) {
        (None, None, Some(prev)) => ItemChange::OnNeither {
            uid,
            previous: prev,
        },
        (None, Some(current), prev) => ItemChange::OnlyB {
            current,
            previous: prev,
        },
        (Some(current), None, prev) => ItemChange::OnlyA {
            current,
            previous: prev,
        },
        (Some(a), Some(b), prev) => ItemChange::OnBoth {
            a,
            b,
            previous: prev,
        },
        (None, None, None) => {
            unreachable!("no change when item doesn't exist anywhere")
        }
    }
}

impl crate::sync::policy::TwoWaySync {
    /// Handle case where item exists on neither side.
    pub(crate) fn plan_neither_exists(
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
    pub(crate) fn plan_only_b_exists(
        b: &ItemForPlanning,
        previous: Option<StatusForItemWithUid>,
        mapping: &ResolvedMapping,
        mapping_uid_source: MappingUidSource,
        on_complete: Option<DeletionCompletionHandle>,
    ) -> ItemOp {
        match &b.data {
            ItemDataSource::Changed(data_b) => match previous {
                None => ItemOp::CreateInA(CreateInA {
                    source_b: ItemSource::new(b, data_b),
                    collection_a: mapping.a().href().clone(),
                    mapping_uid: mapping_uid_source,
                    on_complete,
                }),
                Some(prev) => {
                    if b.state.hash == prev.status.hash {
                        ItemOp::DeleteB(DeleteB {
                            target_b: b.to_item_ver(),
                            uid: b.state.uid.clone(),
                            mapping_uid: MappingUidSource::Immediate(prev.mapping_uid),
                            on_complete,
                        })
                    } else {
                        warn!("Item deleted in A but changed in B: {}.", b.state.uid);
                        ItemOp::CreateInA(CreateInA {
                            source_b: ItemSource::new(b, data_b),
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
                mapping_uid: MappingUidSource::Immediate(*mapping_uid),
                on_complete,
            }),
        }
    }

    /// Handle case where item exists only on side A.
    pub(crate) fn plan_only_a_exists(
        a: &ItemForPlanning,
        previous: Option<StatusForItemWithUid>,
        mapping: &ResolvedMapping,
        mapping_uid_source: MappingUidSource,
        on_complete: Option<DeletionCompletionHandle>,
    ) -> ItemOp {
        match &a.data {
            ItemDataSource::Changed(data_a) => match previous {
                None => ItemOp::CreateInB(CreateInB {
                    source_a: ItemSource::new(a, data_a),
                    collection_b: mapping.b().href().clone(),
                    mapping_uid: mapping_uid_source,
                    on_complete,
                }),
                Some(prev) => {
                    if a.state.hash == prev.status.hash {
                        ItemOp::DeleteA(DeleteA {
                            target_a: a.to_item_ver(),
                            uid: a.state.uid.clone(),
                            mapping_uid: MappingUidSource::Immediate(prev.mapping_uid),
                            on_complete,
                        })
                    } else {
                        warn!("Item deleted in B but changed in A: {}.", a.state.uid);
                        ItemOp::CreateInB(CreateInB {
                            source_a: ItemSource::new(a, data_a),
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
                mapping_uid: MappingUidSource::Immediate(*mapping_uid),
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
                    if a.state.hash != prev.status.hash
                        || *a != prev.status.a
                        || *b != prev.status.b
                    {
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
                        source_b: ItemSource::new(b, data_b),
                        target_a: a.to_item_ver(),
                        old: Some(StatusVersions {
                            a: prev.status.a,
                            b: prev.status.b,
                        }),
                        mapping_uid: MappingUidSource::Immediate(prev.mapping_uid),
                        on_complete,
                    }))
                } else if !b_changed {
                    Some(ItemOp::UpdateB(UpdateB {
                        source_a: ItemSource::new(a, data_a),
                        target_b: b.to_item_ver(),
                        old: Some(StatusVersions {
                            a: prev.status.a,
                            b: prev.status.b,
                        }),
                        mapping_uid: MappingUidSource::Immediate(prev.mapping_uid),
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
    pub(crate) fn plan_both_exist(
        a: &ItemForPlanning,
        b: &ItemForPlanning,
        previous: Option<StatusForItemWithUid>,
        mapping: &Arc<ResolvedMapping>,
        mapping_uid_source: MappingUidSource,
        on_complete: Option<DeletionCompletionHandle>,
    ) -> Option<ItemOp> {
        match (&a.data, &b.data) {
            (ItemDataSource::Changed(data_a), ItemDataSource::Changed(data_b)) => {
                Self::plan_both_changed(
                    a,
                    b,
                    data_a,
                    data_b,
                    previous,
                    mapping,
                    mapping_uid_source,
                    on_complete,
                )
            }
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
                        source_a: ItemSource::new(a, data_a),
                        target_b: b.to_item_ver(),
                        old: Some(StatusVersions {
                            a: previous_a.clone(),
                            b: previous_b.clone(),
                        }),
                        mapping_uid: MappingUidSource::Immediate(mapping_uid),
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
                        source_b: ItemSource::new(b, data_b),
                        target_a: a.to_item_ver(),
                        old: Some(StatusVersions {
                            a: previous_a.clone(),
                            b: previous_b.clone(),
                        }),
                        mapping_uid: MappingUidSource::Immediate(mapping_uid),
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
            ) => Self::plan_both_unchanged(a, b, *mapping_uid, previous_a, previous_b, on_complete),
        }
    }
} // End impl TwoWaySync
