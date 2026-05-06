// Copyright 2023-2026 Hugo Osvaldo Barrera
//
// SPDX-License-Identifier: EUPL-1.2

//! Item analysis types.

use crate::{
    base::{FetchedItem, Item, ItemHash, ItemVersion},
    sync::status::{ItemState, StatusVersions},
};

/// Item state with data present.
#[derive(Clone, Debug, PartialEq)]
pub struct ItemWithData {
    /// Metadata and state for this item.
    pub state: ItemState,
    /// Data for this version of the item.
    pub data: Item,
}

/// Source data for copying an item onto the other side.
#[derive(Clone, Debug, PartialEq)]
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

/// Current state of an item on one side.
#[derive(Clone)]
pub enum SideState {
    /// Item changed from status (data was fetched).
    Changed { state: ItemState, data: Item },
    /// Item unchanged from status (data not fetched).
    Unchanged { state: ItemState },
}

impl SideState {
    /// Create changed status from a fetched item (changed or new).
    #[must_use]
    pub fn from_fetched(FetchedItem { href, item, etag }: FetchedItem) -> Self {
        Self::Changed {
            state: ItemState {
                version: ItemVersion::new(href, etag),
                uid: item.ident(),
                hash: item.hash(),
            },
            data: item,
        }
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

    /// Convert to `ItemWithData`, returning `None` if unchanged (data not available).
    #[must_use]
    pub fn into_item_with_data(self) -> Option<ItemWithData> {
        match self {
            Self::Changed { state, data } => Some(ItemWithData { state, data }),
            Self::Unchanged { .. } => None,
        }
    }
}

impl From<SideState> for ItemVersion {
    /// Convert from `SideState` without copying.
    fn from(value: SideState) -> Self {
        match value {
            SideState::Changed { state, .. } | SideState::Unchanged { state } => state.version,
        }
    }
}

impl From<SideState> for ItemSource {
    /// Convert from `SideState`, preserving data is any.
    fn from(value: SideState) -> Self {
        match value {
            SideState::Changed { state, data } => ItemSource {
                state,
                data: Some(data),
            },
            SideState::Unchanged { state } => ItemSource { state, data: None },
        }
    }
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
