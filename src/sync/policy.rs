// Copyright 2023-2026 Hugo Osvaldo Barrera
//
// SPDX-License-Identifier: EUPL-1.2

//! Synchronisation policies for deciding what operations to perform.
//!
//! The [`SyncPolicy`] trait and its implementations decide what synchronisation operations to
//! perform based on detected state changes.

use std::sync::Arc;

use log::warn;

use crate::sync::status::ItemPairStatus;

use super::{
    conflict::ConflictInfo,
    operation::{
        CreateInA, CreateInB, DeleteA, DeleteB, ItemOp, MappingUidSource, PropertyOp, StatusOnly,
        UpdateA, UpdateB,
    },
    ordering::{DeletionBarrier, DeletionCompletionHandle},
    plan::{
        ExistingItem, ExistingItemPresence, ItemAnalysis, ItemSource, ItemWithData, NewItem,
        ResolvedMapping, SideState, StatusAction, StatusVersions, changes::PropertyChange,
    },
    status::{MappingUid, Side},
};

/// Policy for deciding which synchronisation operations to perform.
///
/// Separates the decision-making logic from state comparison. Different implementations can
/// provide different synchronisation behaviors (two-way, one-way, etc.).
pub trait SyncPolicy: Send + Sync {
    /// Decide which item operation to perform based on analysed item state.
    ///
    /// Returns `None` if no operation is needed.
    fn decide_item_action(
        &self,
        analysis: ItemAnalysis,
        mapping: &Arc<ResolvedMapping>,
        mapping_uid_source: MappingUidSource,
        on_complete: Option<&DeletionBarrier>,
    ) -> Option<ItemOp>;

    /// Decide which property operation to perform based on detected change.
    ///
    /// Returns `None` if no operation is needed.
    fn decide_property_action(
        &self,
        change: PropertyChange,
        mapping: &Arc<ResolvedMapping>,
        mapping_uid: MappingUid,
        on_complete: Option<&DeletionBarrier>,
    ) -> Option<PropertyOp>;
}

/// Two-way bidirectional synchronisation policy.
///
/// Default policy. Implements the two way synchronisation behavior.
pub struct TwoWaySync;

impl SyncPolicy for TwoWaySync {
    fn decide_item_action(
        &self,
        analysis: ItemAnalysis,
        mapping: &Arc<ResolvedMapping>,
        mapping_uid_source: MappingUidSource,
        on_complete: Option<&DeletionBarrier>,
    ) -> Option<ItemOp> {
        let on_complete_handle = on_complete.map(DeletionBarrier::completion_handle);

        match analysis {
            ItemAnalysis::New(item) => Some(Self::plan_new_item(
                item,
                mapping,
                mapping_uid_source,
                on_complete_handle,
            )),
            ItemAnalysis::Existing(existing) => {
                Self::plan_existing_item(existing, mapping, on_complete_handle)
            }
        }
    }

    #[allow(clippy::too_many_lines)]
    fn decide_property_action(
        &self,
        change: PropertyChange,
        mapping: &Arc<ResolvedMapping>,
        mapping_uid: MappingUid,
        on_complete: Option<&DeletionBarrier>,
    ) -> Option<PropertyOp> {
        let deletion_completion = on_complete.map(DeletionBarrier::completion_handle);

        match change {
            PropertyChange::OnNeither { property, .. } => Some(PropertyOp::ClearStatus {
                property,
                mapping: mapping.clone(),
                mapping_uid: MappingUidSource::Immediate(mapping_uid),
                deletion_completion,
            }),
            PropertyChange::OnlyA {
                property,
                value_a,
                previous: None,
            } => Some(PropertyOp::Write {
                property,
                value: value_a,
                side: Side::B,
                mapping: mapping.clone(),
                mapping_uid: MappingUidSource::Immediate(mapping_uid),
                deletion_completion,
            }),
            PropertyChange::OnlyA {
                property,
                previous: Some(_),
                ..
            } => Some(PropertyOp::Delete {
                property,
                side: Side::A,
                mapping: mapping.clone(),
                mapping_uid: MappingUidSource::Immediate(mapping_uid),
                deletion_completion,
            }),
            PropertyChange::OnlyB {
                property,
                value_b,
                previous: None,
            } => Some(PropertyOp::Write {
                property,
                value: value_b,
                side: Side::A,
                mapping: mapping.clone(),
                mapping_uid: MappingUidSource::Immediate(mapping_uid),
                deletion_completion,
            }),
            PropertyChange::OnlyB {
                property,
                previous: Some(_),
                ..
            } => Some(PropertyOp::Delete {
                property,
                side: Side::B,
                mapping: mapping.clone(),
                mapping_uid: MappingUidSource::Immediate(mapping_uid),
                deletion_completion,
            }),
            PropertyChange::OnBoth {
                property,
                value_a,
                value_b,
                previous,
            } => {
                if value_a == value_b {
                    return match previous {
                        Some(prev) if prev == value_a => None, // No change
                        _ => Some(PropertyOp::UpdateStatus {
                            property,
                            value: value_a,
                            mapping: mapping.clone(),
                            mapping_uid: MappingUidSource::Immediate(mapping_uid),
                            deletion_completion,
                        }),
                    };
                }
                // Different values.

                match previous {
                    None => {
                        // New property, both sides set it differently.
                        Some(PropertyOp::PropertyConflict {
                            property,
                            value_a,
                            value_b,
                            mapping: mapping.clone(),
                            mapping_uid: MappingUidSource::Immediate(mapping_uid),
                            deletion_completion,
                        })
                    }
                    Some(prev) if prev == value_a => {
                        // A unchanged, B changed.
                        Some(PropertyOp::Write {
                            property,
                            value: value_b,
                            side: Side::A,
                            mapping: mapping.clone(),
                            mapping_uid: MappingUidSource::Immediate(mapping_uid),
                            deletion_completion,
                        })
                    }
                    Some(prev) if prev == value_b => {
                        // B unchanged, A changed.
                        Some(PropertyOp::Write {
                            property,
                            value: value_a,
                            side: Side::B,
                            mapping: mapping.clone(),
                            mapping_uid: MappingUidSource::Immediate(mapping_uid),
                            deletion_completion,
                        })
                    }
                    Some(_) => {
                        // Both changed.
                        Some(PropertyOp::PropertyConflict {
                            property,
                            value_a,
                            value_b,
                            mapping: mapping.clone(),
                            mapping_uid: MappingUidSource::Immediate(mapping_uid),
                            deletion_completion,
                        })
                    }
                }
            }
        }
    }
}

impl TwoWaySync {
    /// Plan operations for a new item (no previous status entry).
    fn plan_new_item(
        item: NewItem,
        mapping: &Arc<ResolvedMapping>,
        mapping_uid_source: MappingUidSource,
        on_complete: Option<DeletionCompletionHandle>,
    ) -> ItemOp {
        match item {
            NewItem::OnlyA { a } => ItemOp::CreateInB(CreateInB {
                source_a: ItemSource::from(a),
                collection_b: mapping.b().href().clone(),
                old: None,
                mapping_uid: mapping_uid_source,
                on_complete,
            }),
            NewItem::OnlyB { b } => ItemOp::CreateInA(CreateInA {
                source_b: ItemSource::from(b),
                collection_a: mapping.a().href().clone(),
                mapping_uid: mapping_uid_source,
                on_complete,
            }),
            NewItem::OnBoth { a, b } => {
                if a.state.hash == b.state.hash {
                    ItemOp::StatusOnly(StatusOnly {
                        action: StatusAction::Insert {
                            uid: a.state.uid.clone(),
                            hash: a.state.hash.clone(),
                            versions: StatusVersions {
                                a: a.into_item_ver(),
                                b: b.into_item_ver(),
                            },
                        },
                        mapping_uid: mapping_uid_source,
                        on_complete,
                    })
                } else {
                    ItemOp::Conflict {
                        info: ConflictInfo {
                            a,
                            b,
                            old: None,
                            collection_a: mapping.a().href().clone(),
                            collection_b: mapping.b().href().clone(),
                        },
                        mapping: mapping.clone(),
                        mapping_uid: mapping_uid_source,
                        deletion_completion: on_complete,
                    }
                }
            }
        }
    }

    /// Plan operations for an existing item (has previous status entry).
    fn plan_existing_item(
        item: ExistingItem,
        mapping: &Arc<ResolvedMapping>,
        on_complete: Option<DeletionCompletionHandle>,
    ) -> Option<ItemOp> {
        let mapping_uid = MappingUidSource::Immediate(item.mapping_uid());
        let status = item.status;

        match item.current {
            ExistingItemPresence::OnNeither => Some(ItemOp::StatusOnly(StatusOnly {
                action: StatusAction::Clear { uid: status.uid },
                mapping_uid,
                on_complete,
            })),
            ExistingItemPresence::OnlyA { a } => {
                Some(Self::plan_only_a(a, status, mapping, on_complete))
            }
            ExistingItemPresence::OnlyB { b } => {
                Some(Self::plan_only_b(b, &status, mapping, on_complete))
            }
            ExistingItemPresence::OnBoth { a, b } => {
                Self::plan_both(a, b, status, mapping, on_complete)
            }
        }
    }

    /// Plan for item existing only on A with status.
    fn plan_only_a(
        a: SideState,
        status: ItemPairStatus,
        mapping: &Arc<ResolvedMapping>,
        on_complete: Option<DeletionCompletionHandle>,
    ) -> ItemOp {
        let mapping_uid = MappingUidSource::Immediate(status.mapping_uid);

        match a {
            SideState::Changed { state, data } if state.hash != status.hash => {
                warn!("Item deleted in B but changed in A: {}.", state.uid);
                ItemOp::CreateInB(CreateInB {
                    source_a: ItemSource {
                        state,
                        data: Some(data),
                    },
                    collection_b: mapping.b().href().clone(),
                    old: Some(status.into()),
                    mapping_uid,
                    on_complete,
                })
            }
            SideState::Changed { state, .. } | SideState::Unchanged { state } => {
                ItemOp::DeleteA(DeleteA {
                    uid: state.uid.clone(),
                    target_a: state.into_item_ver(),
                    mapping_uid,
                    on_complete,
                })
            }
        }
    }

    /// Plan for item existing only on B with status.
    fn plan_only_b(
        b: SideState,
        status: &ItemPairStatus,
        mapping: &Arc<ResolvedMapping>,
        on_complete: Option<DeletionCompletionHandle>,
    ) -> ItemOp {
        let mapping_uid = MappingUidSource::Immediate(status.mapping_uid);

        match b {
            SideState::Changed { state, data } if state.hash != status.hash => {
                warn!("Item deleted in A but changed in B: {}.", state.uid);
                ItemOp::CreateInA(CreateInA {
                    source_b: ItemSource {
                        state,
                        data: Some(data),
                    },
                    collection_a: mapping.a().href().clone(),
                    mapping_uid,
                    on_complete,
                })
            }
            SideState::Changed { state, .. } | SideState::Unchanged { state } => {
                ItemOp::DeleteB(DeleteB {
                    uid: state.uid.clone(),
                    target_b: state.into_item_ver(),
                    mapping_uid,
                    on_complete,
                })
            }
        }
    }

    /// Plan for item existing on both sides with status.
    #[allow(clippy::too_many_lines)]
    fn plan_both(
        a: SideState,
        b: SideState,
        status: ItemPairStatus,
        mapping: &Arc<ResolvedMapping>,
        on_complete: Option<DeletionCompletionHandle>,
    ) -> Option<ItemOp> {
        let mapping_uid = MappingUidSource::Immediate(status.mapping_uid);

        match (a, b) {
            (SideState::Unchanged { state: a }, SideState::Unchanged { state: b }) => {
                if a.href != status.a.href
                    || a.etag != status.a.etag
                    || b.href != status.b.href
                    || b.etag != status.b.etag
                {
                    // Should not happen?
                    Some(ItemOp::StatusOnly(StatusOnly {
                        action: StatusAction::Update {
                            hash: a.hash.clone(),
                            old: StatusVersions {
                                a: status.a,
                                b: status.b,
                            },
                            new: StatusVersions {
                                a: a.into_item_ver(),
                                b: b.into_item_ver(),
                            },
                        },
                        mapping_uid,
                        on_complete,
                    }))
                } else {
                    None // Nothing changed on anywhere.
                }
            }

            (SideState::Changed { state: a, data }, SideState::Unchanged { state: b }) => {
                Some(ItemOp::UpdateB(UpdateB {
                    source_a: ItemSource {
                        state: a,
                        data: Some(data),
                    },
                    target_b: b.into_item_ver(),
                    old: Some(StatusVersions {
                        a: status.a,
                        b: status.b,
                    }),
                    mapping_uid,
                    on_complete,
                }))
            }

            (SideState::Unchanged { state: a }, SideState::Changed { state, data }) => {
                Some(ItemOp::UpdateA(UpdateA {
                    source_b: ItemSource {
                        state,
                        data: Some(data),
                    },
                    target_a: a.into_item_ver(),
                    old: Some(StatusVersions {
                        a: status.a,
                        b: status.b,
                    }),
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
                            old: StatusVersions {
                                a: status.a,
                                b: status.b,
                            },
                            new: StatusVersions {
                                a: a.into_item_ver(),
                                b: b.into_item_ver(),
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
                            old: Some(StatusVersions {
                                a: status.a,
                                b: status.b,
                            }),
                            collection_a: mapping.a().href().clone(),
                            collection_b: mapping.b().href().clone(),
                        },
                        mapping: mapping.clone(),
                        mapping_uid,
                        deletion_completion: on_complete,
                    })
                }
            }
        }
    }
}

/// One-way synchronisation policy (A → B).
///
/// Never conflicts occur as A always wins.
pub struct OneWaySync;

impl SyncPolicy for OneWaySync {
    fn decide_item_action(
        &self,
        analysis: ItemAnalysis,
        mapping: &Arc<ResolvedMapping>,
        mapping_uid_source: MappingUidSource,
        on_complete: Option<&DeletionBarrier>,
    ) -> Option<ItemOp> {
        let on_complete_handle = on_complete.map(DeletionBarrier::completion_handle);

        match analysis {
            ItemAnalysis::New(new_item) => Some(Self::plan_new_item(
                new_item,
                mapping,
                mapping_uid_source,
                on_complete_handle,
            )),
            ItemAnalysis::Existing(existing) => {
                Self::plan_existing_item(existing, mapping, on_complete_handle)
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
        let deletion_completion = on_complete.map(DeletionBarrier::completion_handle);

        match change {
            PropertyChange::OnNeither { property, .. } => Some(PropertyOp::ClearStatus {
                property,
                mapping: mapping.clone(),
                mapping_uid: MappingUidSource::Immediate(mapping_uid),
                deletion_completion,
            }),

            PropertyChange::OnlyA {
                property, value_a, ..
            } => Some(PropertyOp::Write {
                property,
                value: value_a,
                side: Side::B,
                mapping: mapping.clone(),
                mapping_uid: MappingUidSource::Immediate(mapping_uid),
                deletion_completion,
            }),

            PropertyChange::OnlyB { property, .. } => Some(PropertyOp::Delete {
                property,
                side: Side::B,
                mapping: mapping.clone(),
                mapping_uid: MappingUidSource::Immediate(mapping_uid),
                deletion_completion,
            }),

            PropertyChange::OnBoth {
                property,
                value_a,
                value_b,
                previous,
            } => {
                if value_a == value_b {
                    match previous {
                        Some(prev) if prev == value_a => None, // No change needed
                        _ => Some(PropertyOp::UpdateStatus {
                            property,
                            value: value_a,
                            mapping: mapping.clone(),
                            mapping_uid: MappingUidSource::Immediate(mapping_uid),
                            deletion_completion,
                        }),
                    }
                } else {
                    Some(PropertyOp::Write {
                        property,
                        value: value_a,
                        side: Side::B,
                        mapping: mapping.clone(),
                        mapping_uid: MappingUidSource::Immediate(mapping_uid),
                        deletion_completion,
                    })
                }
            }
        }
    }
}

impl OneWaySync {
    /// Plan operations for a new item (no previous status entry).
    fn plan_new_item(
        item: NewItem,
        mapping: &Arc<ResolvedMapping>,
        mapping_uid_source: MappingUidSource,
        on_complete: Option<DeletionCompletionHandle>,
    ) -> ItemOp {
        match item {
            NewItem::OnlyA { a } => ItemOp::CreateInB(CreateInB {
                source_a: ItemSource::from(a),
                collection_b: mapping.b().href().clone(),
                old: None,
                mapping_uid: mapping_uid_source,
                on_complete,
            }),
            NewItem::OnlyB { b } => ItemOp::DeleteB(DeleteB {
                uid: b.state.uid.clone(),
                target_b: b.into_item_ver(),
                mapping_uid: mapping_uid_source,
                on_complete,
            }),
            NewItem::OnBoth { a, b } => {
                if a.state.hash == b.state.hash {
                    ItemOp::StatusOnly(StatusOnly {
                        action: StatusAction::Insert {
                            uid: a.state.uid.clone(),
                            hash: a.state.hash.clone(),
                            versions: StatusVersions {
                                a: a.into_item_ver(),
                                b: b.into_item_ver(),
                            },
                        },
                        mapping_uid: mapping_uid_source,
                        on_complete,
                    })
                } else {
                    ItemOp::UpdateB(UpdateB {
                        source_a: ItemSource::from(a),
                        target_b: b.into_item_ver(),
                        old: None,
                        mapping_uid: mapping_uid_source,
                        on_complete,
                    })
                }
            }
        }
    }

    /// Plan operations for an existing item (has previous status entry).
    /// One-way sync: A always wins.
    #[allow(clippy::too_many_lines)]
    fn plan_existing_item(
        item: ExistingItem,
        mapping: &Arc<ResolvedMapping>,
        on_complete: Option<DeletionCompletionHandle>,
    ) -> Option<ItemOp> {
        let mapping_uid = MappingUidSource::Immediate(item.mapping_uid());
        let status = item.status;

        match item.current {
            ExistingItemPresence::OnNeither => Some(ItemOp::StatusOnly(StatusOnly {
                action: StatusAction::Clear { uid: status.uid },
                mapping_uid,
                on_complete,
            })),
            ExistingItemPresence::OnlyA { a } => {
                let (state, data) = match a {
                    SideState::Changed { state, data } => (state, Some(data)),
                    SideState::Unchanged { state } => (state, None),
                };
                Some(ItemOp::CreateInB(CreateInB {
                    source_a: ItemSource { state, data },
                    collection_b: mapping.b().href().clone(),
                    old: Some(status.into()),
                    mapping_uid,
                    on_complete,
                }))
            }
            ExistingItemPresence::OnlyB { b } => Some(ItemOp::DeleteB(DeleteB {
                uid: b.state().uid.clone(),
                target_b: b.into_item_ver(),
                mapping_uid,
                on_complete,
            })),
            ExistingItemPresence::OnBoth { a, b } => match (a, b) {
                // A unchanged, B unchanged: no-op if B version matches status
                (SideState::Unchanged { state }, SideState::Unchanged { state: b }) => {
                    let ver_b = b.into_item_ver();
                    if ver_b == status.b {
                        None
                    } else {
                        Some(ItemOp::UpdateB(UpdateB {
                            source_a: ItemSource { state, data: None },
                            target_b: ver_b,
                            old: Some(status.into()),
                            mapping_uid,
                            on_complete,
                        }))
                    }
                }

                // A unchanged, B changed: overwrite B with A
                (SideState::Unchanged { state }, SideState::Changed { state: b, .. }) => {
                    Some(ItemOp::UpdateB(UpdateB {
                        source_a: ItemSource { state, data: None },
                        target_b: b.into_item_ver(),
                        old: Some(status.into()),
                        mapping_uid,
                        on_complete,
                    }))
                }

                // A changed, same hash as B: status-only update
                (
                    SideState::Changed { state: a, .. },
                    SideState::Changed { state: b, .. } | SideState::Unchanged { state: b },
                ) if a.hash == b.hash => Some(ItemOp::StatusOnly(StatusOnly {
                    action: StatusAction::Update {
                        hash: a.hash.clone(),
                        old: status.into(),
                        new: StatusVersions {
                            a: a.into_item_ver(),
                            b: b.into_item_ver(),
                        },
                    },
                    mapping_uid,
                    on_complete,
                })),

                // A changed, different from B: update B with A's data
                (
                    SideState::Changed { state, data },
                    SideState::Changed { state: b, .. } | SideState::Unchanged { state: b },
                ) => Some(ItemOp::UpdateB(UpdateB {
                    source_a: ItemSource {
                        state,
                        data: Some(data),
                    },
                    target_b: b.into_item_ver(),
                    old: Some(status.into()),
                    mapping_uid,
                    on_complete,
                })),
            },
        }
    }
}
