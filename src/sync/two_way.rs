// Copyright 2023-2026 Hugo Osvaldo Barrera
//
// SPDX-License-Identifier: EUPL-1.2

use std::sync::Arc;

use log::warn;

use crate::sync::{
    mode::Mode,
    status::{ItemPairStatus, StatusVersions},
};

use super::{
    analysis::{ItemWithData, PropertyChange, ResolvedMapping, SideState, StatusAction},
    conflict::ConflictInfo,
    operation::{
        DeleteItem, ItemOp, MappingUidSource, PropertyOp, PropertyOpKind, StatusOnly, StatusWrite,
        StorageWrite, WriteItem, resource_name,
    },
    ordering::{DeletionBarrier, DeletionCompletionHandle},
    status::{MappingUid, Side},
};

/// Two-way bidirectional synchronisation mode.
///
/// Default mode. Implements the two way synchronisation behavior.
pub struct TwoWaySync;

impl Mode for TwoWaySync {
    fn decide_item_action(
        &self,
        side_a: Option<SideState>,
        side_b: Option<SideState>,
        previous: Option<ItemPairStatus>,
        mapping: &Arc<ResolvedMapping>,
        mapping_uid_source: MappingUidSource,
        on_complete: Option<&DeletionBarrier>,
    ) -> Option<ItemOp> {
        let on_complete_handle = on_complete.map(DeletionBarrier::completion_handle);

        match previous {
            None => Some(Self::plan_new_item(
                side_a,
                side_b,
                mapping,
                mapping_uid_source,
                on_complete_handle,
            )),
            Some(status) => {
                Self::plan_existing_item(side_a, side_b, status, mapping, on_complete_handle)
            }
        }
    }

    fn decide_property_action(
        &self,
        change: PropertyChange,
        mapping: &Arc<ResolvedMapping>,
        mapping_uid: MappingUid,
        on_complete: Option<&DeletionBarrier>,
    ) -> Option<PropertyOp> {
        let on_complete = on_complete.map(DeletionBarrier::completion_handle);
        let mapping = mapping.clone();
        let mapping_uid = MappingUidSource::Immediate(mapping_uid);

        let (property, kind) = match change {
            PropertyChange::OnNeither { property, .. } => (property, PropertyOpKind::ClearStatus),
            PropertyChange::OnlyA {
                property,
                value_a,
                previous: None,
            } => (
                property,
                PropertyOpKind::Write {
                    value: value_a,
                    side: Side::B,
                },
            ),
            PropertyChange::OnlyA {
                property,
                previous: Some(_),
                ..
            } => (property, PropertyOpKind::Delete { side: Side::A }),
            PropertyChange::OnlyB {
                property,
                value_b,
                previous: None,
            } => (
                property,
                PropertyOpKind::Write {
                    value: value_b,
                    side: Side::A,
                },
            ),
            PropertyChange::OnlyB {
                property,
                previous: Some(_),
                ..
            } => (property, PropertyOpKind::Delete { side: Side::B }),
            PropertyChange::OnBoth {
                property,
                value_a,
                value_b,
                previous,
            } => {
                if value_a == value_b {
                    return match previous {
                        Some(prev) if prev == value_a => None, // No change
                        _ => Some(PropertyOp {
                            property,
                            mapping,
                            mapping_uid,
                            on_complete,
                            kind: PropertyOpKind::UpdateStatus { value: value_a },
                        }),
                    };
                }
                // Different values.
                let kind = match previous {
                    None => {
                        // New property, both sides set it differently.
                        PropertyOpKind::Conflict { value_a, value_b }
                    }
                    Some(prev) if prev == value_a => {
                        // A unchanged, B changed.
                        PropertyOpKind::Write {
                            value: value_b,
                            side: Side::A,
                        }
                    }
                    Some(prev) if prev == value_b => {
                        // B unchanged, A changed.
                        PropertyOpKind::Write {
                            value: value_a,
                            side: Side::B,
                        }
                    }
                    Some(_) => {
                        // Both changed.
                        PropertyOpKind::Conflict { value_a, value_b }
                    }
                };
                (property, kind)
            }
        };

        Some(PropertyOp {
            property,
            mapping,
            mapping_uid,
            on_complete,
            kind,
        })
    }
}

impl TwoWaySync {
    /// Plan operations for a new item (no previous status entry).
    ///
    /// For new items, `SideState` shall always be `Changed` variant (data fetched).
    fn plan_new_item(
        side_a: Option<SideState>,
        side_b: Option<SideState>,
        mapping: &Arc<ResolvedMapping>,
        mapping_uid_source: MappingUidSource,
        on_complete: Option<DeletionCompletionHandle>,
    ) -> ItemOp {
        match (side_a, side_b) {
            (None, None) => unreachable!("item does not exist anywhere"),
            (Some(a), None) => {
                let name = resource_name(&a.state().version.href);
                ItemOp::Write(WriteItem {
                    source: a.into_item_source(),
                    target_side: Side::B,
                    storage_write: StorageWrite::Create {
                        collection: mapping.b().href().clone(),
                        resource_name: Some(name),
                    },
                    status_write: StatusWrite::Insert,
                    mapping_uid: mapping_uid_source,
                    on_complete,
                })
            }
            (None, Some(b)) => {
                let name = resource_name(&b.state().version.href);
                ItemOp::Write(WriteItem {
                    source: b.into_item_source(),
                    target_side: Side::A,
                    storage_write: StorageWrite::Create {
                        collection: mapping.a().href().clone(),
                        resource_name: Some(name),
                    },
                    status_write: StatusWrite::Insert,
                    mapping_uid: mapping_uid_source,
                    on_complete,
                })
            }
            (Some(a), Some(b)) => {
                if a.state().hash == b.state().hash {
                    ItemOp::StatusOnly(StatusOnly {
                        action: StatusAction::Insert {
                            uid: a.state().uid.clone(),
                            hash: a.state().hash.clone(),
                            versions: StatusVersions {
                                a: a.into(),
                                b: b.into(),
                            },
                        },
                        mapping_uid: mapping_uid_source,
                        on_complete,
                    })
                } else {
                    ItemOp::Conflict {
                        info: ConflictInfo {
                            // FIXME: if we determined a conflict, we know data has been pre-fetched.
                            a: a.into_item_with_data()
                                .expect("must have fetched data for new item"),
                            b: b.into_item_with_data()
                                .expect("must have fetched data for new item"),
                            old: None,
                            collection_a: mapping.a().href().clone(),
                            collection_b: mapping.b().href().clone(),
                        },
                        mapping: mapping.clone(),
                        mapping_uid: mapping_uid_source,
                        on_complete,
                    }
                }
            }
        }
    }

    /// Plan operations for an existing item (has previous status entry).
    fn plan_existing_item(
        side_a: Option<SideState>,
        side_b: Option<SideState>,
        status: ItemPairStatus,
        mapping: &Arc<ResolvedMapping>,
        on_complete: Option<DeletionCompletionHandle>,
    ) -> Option<ItemOp> {
        let mapping_uid = MappingUidSource::Immediate(status.mapping_uid);

        match (side_a, side_b) {
            (None, None) => Some(ItemOp::StatusOnly(StatusOnly {
                action: StatusAction::Clear { uid: status.uid },
                mapping_uid,
                on_complete,
            })),
            (Some(a), None) => Some(Self::plan_only_one_side(
                a,
                Side::A,
                status,
                mapping,
                on_complete,
            )),
            (None, Some(b)) => Some(Self::plan_only_one_side(
                b,
                Side::B,
                status,
                mapping,
                on_complete,
            )),
            (Some(a), Some(b)) => Self::plan_both(a, b, status, mapping, on_complete),
        }
    }

    /// Plan for item existing only on one side with status (deleted from the other).
    fn plan_only_one_side(
        present: SideState,
        present_side: Side,
        status: ItemPairStatus,
        mapping: &Arc<ResolvedMapping>,
        on_complete: Option<DeletionCompletionHandle>,
    ) -> ItemOp {
        let mapping_uid = MappingUidSource::Immediate(status.mapping_uid);
        let absent_side = present_side.opposite();

        match present {
            a @ SideState::Changed { .. } if a.state().hash != status.hash => {
                warn!(
                    "Item deleted in {} but changed in {}: {}.",
                    absent_side,
                    present_side,
                    a.state().uid
                );
                let name = resource_name(&a.state().version.href);
                ItemOp::Write(WriteItem {
                    source: a.into_item_source(),
                    target_side: absent_side,
                    storage_write: StorageWrite::Create {
                        collection: mapping.for_side(absent_side).href().clone(),
                        resource_name: Some(name),
                    },
                    status_write: StatusWrite::Update { old: status.into() },
                    mapping_uid,
                    on_complete,
                })
            }
            SideState::Changed { state, .. } | SideState::Unchanged { state } => {
                ItemOp::Delete(DeleteItem {
                    uid: state.uid.clone(),
                    target: state.version,
                    side: present_side,
                    mapping_uid,
                    on_complete,
                })
            }
        }
    }

    /// Plan for item existing on both sides with status.
    fn plan_both(
        a: SideState,
        b: SideState,
        status: ItemPairStatus,
        mapping: &Arc<ResolvedMapping>,
        on_complete: Option<DeletionCompletionHandle>,
    ) -> Option<ItemOp> {
        let mapping_uid = MappingUidSource::Immediate(status.mapping_uid);
        let old: StatusVersions = status.into();

        match (a, b) {
            (SideState::Unchanged { state: a }, SideState::Unchanged { state: b }) => {
                if a.version == old.a && b.version == old.b {
                    return None; // Nothing changed anywhere.
                }
                // Should only happen on href change.
                Some(ItemOp::StatusOnly(StatusOnly {
                    action: StatusAction::Update {
                        hash: a.hash.clone(),
                        old,
                        new: StatusVersions {
                            a: a.version,
                            b: b.version,
                        },
                    },
                    mapping_uid,
                    on_complete,
                }))
            }
            (a @ SideState::Changed { .. }, SideState::Unchanged { .. }) => {
                let target = old.b.clone();
                Some(ItemOp::Write(WriteItem {
                    source: a.into_item_source(),
                    target_side: Side::B,
                    storage_write: StorageWrite::Update { target },
                    status_write: StatusWrite::Update { old },
                    mapping_uid,
                    on_complete,
                }))
            }
            (SideState::Unchanged { .. }, b @ SideState::Changed { .. }) => {
                let target = old.a.clone();
                Some(ItemOp::Write(WriteItem {
                    source: b.into_item_source(),
                    target_side: Side::A,
                    storage_write: StorageWrite::Update { target },
                    status_write: StatusWrite::Update { old },
                    mapping_uid,
                    on_complete,
                }))
            }
            (
                SideState::Changed {
                    state: a,
                    data: data_a,
                },
                SideState::Changed {
                    state: b,
                    data: data_b,
                },
            ) => {
                if a.hash == b.hash {
                    Some(ItemOp::StatusOnly(StatusOnly {
                        action: StatusAction::Update {
                            hash: a.hash.clone(),
                            old,
                            new: StatusVersions {
                                a: a.version,
                                b: b.version,
                            },
                        },
                        mapping_uid,
                        on_complete,
                    }))
                } else {
                    Some(ItemOp::Conflict {
                        info: ConflictInfo {
                            a: ItemWithData {
                                state: a,
                                data: data_a,
                            },
                            b: ItemWithData {
                                state: b,
                                data: data_b,
                            },
                            old: Some(old),
                            collection_a: mapping.a().href().clone(),
                            collection_b: mapping.b().href().clone(),
                        },
                        mapping: mapping.clone(),
                        mapping_uid,
                        on_complete,
                    })
                }
            }
        }
    }
}
