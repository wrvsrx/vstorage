// Copyright 2023-2026 Hugo Osvaldo Barrera
//
// SPDX-License-Identifier: EUPL-1.2

//! State change detection types.
//!
//! Types that represent detected differences between current and previous synchronisation states.

use crate::base::Property;

use super::{ItemForPlanning, items::StatusForItemWithUid};

/// Represents a detected state difference for an item.
///
/// Encodes the current state of an item on both sides and its previous state, without making any
/// decisions about what synchronisation operation should be performed.
pub enum ItemChange {
    /// Item exists only on side A.
    OnlyA {
        current: ItemForPlanning,
        previous: Option<StatusForItemWithUid>,
    },

    /// Item exists only on side B.
    OnlyB {
        current: ItemForPlanning,
        previous: Option<StatusForItemWithUid>,
    },

    /// Item exists on both sides.
    OnBoth {
        a: ItemForPlanning,
        b: ItemForPlanning,
        previous: Option<StatusForItemWithUid>,
    },

    /// Item deleted from both sides (only exists in status database).
    OnNeither {
        uid: String,
        previous: StatusForItemWithUid,
    },
}

/// Represents a detected state difference for a property.
#[derive(Debug, Clone)]
pub enum PropertyChange {
    /// Property doesn't exist anywhere (only in status).
    OnNeither { property: Property },

    /// Property exists only on side A.
    OnlyA {
        property: Property,
        value_a: String,
        previous: Option<String>,
    },

    /// Property exists only on side B.
    OnlyB {
        property: Property,
        value_b: String,
        previous: Option<String>,
    },

    /// Property exists on both sides.
    OnBoth {
        property: Property,
        value_a: String,
        value_b: String,
        previous: Option<String>,
    },
}
