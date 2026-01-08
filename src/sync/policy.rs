// Copyright 2023-2026 Hugo Osvaldo Barrera
//
// SPDX-License-Identifier: EUPL-1.2

//! Synchronisation policies for deciding what operations to perform.
//!
//! The [`SyncPolicy`] trait and its implementations decide what synchronisation operations to
//! perform based on detected state changes.

use std::sync::Arc;

use super::{
    operation::{CreateInB, DeleteB, ItemOp, MappingUidSource, PropertyOp, StatusOnly, UpdateB},
    ordering::DeletionBarrier,
    plan::{
        ItemDataSource, ItemSource, ResolvedMapping, StatusAction, StatusVersions,
        changes::{ItemChange, PropertyChange},
    },
    status::{MappingUid, Side},
};

/// Policy for deciding which synchronisation operations to perform.
///
/// Separates the decision-making logic from state comparison. Different implementations can
/// provide different synchronisation behaviors (two-way, one-way, etc.).
pub trait SyncPolicy: Send + Sync {
    /// Decide which item operation to perform based on detected change.
    ///
    /// Returns `None` if no operation is needed.
    fn decide_item_action(
        &self,
        change: ItemChange,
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
        change: ItemChange,
        mapping: &Arc<ResolvedMapping>,
        mapping_uid_source: MappingUidSource,
        on_complete: Option<&DeletionBarrier>,
    ) -> Option<ItemOp> {
        let on_complete_handle = on_complete.map(DeletionBarrier::completion_handle);

        match change {
            ItemChange::OnNeither { uid, previous } => Some(TwoWaySync::plan_neither_exists(
                Some(previous),
                &uid,
                on_complete_handle,
            )),
            ItemChange::OnlyA { current, previous } => Some(TwoWaySync::plan_only_a_exists(
                &current,
                previous,
                mapping,
                mapping_uid_source,
                on_complete_handle,
            )),
            ItemChange::OnlyB { current, previous } => Some(TwoWaySync::plan_only_b_exists(
                &current,
                previous,
                mapping,
                mapping_uid_source,
                on_complete_handle,
            )),
            ItemChange::OnBoth { a, b, previous } => TwoWaySync::plan_both_exist(
                &a,
                &b,
                previous,
                mapping,
                mapping_uid_source,
                on_complete_handle,
            ),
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

/// One-way synchronisation policy.
///
/// No conflicts occur as A always wins.
pub struct OneWaySync;

impl SyncPolicy for OneWaySync {
    #[allow(clippy::too_many_lines)] //FIXME
    fn decide_item_action(
        &self,
        change: ItemChange,
        mapping: &Arc<ResolvedMapping>,
        mapping_uid_source: MappingUidSource,
        on_complete: Option<&DeletionBarrier>,
    ) -> Option<ItemOp> {
        let on_complete_handle = on_complete.map(DeletionBarrier::completion_handle);

        match change {
            ItemChange::OnNeither { uid, previous } => Some(ItemOp::StatusOnly(StatusOnly {
                action: StatusAction::Clear { uid },
                mapping_uid: MappingUidSource::Immediate(previous.mapping_uid),
                on_complete: on_complete_handle,
            })),

            ItemChange::OnlyA {
                current,
                previous: _,
            } => {
                match current.data {
                    ItemDataSource::Changed(data) => Some(ItemOp::CreateInB(CreateInB {
                        source_a: ItemSource {
                            state: current.state,
                            data: Some(data),
                        },
                        collection_b: mapping.b().href().clone(),
                        mapping_uid: mapping_uid_source,
                        on_complete: on_complete_handle,
                    })),
                    ItemDataSource::Unchanged { .. } => {
                        Some(ItemOp::CreateInB(CreateInB {
                            source_a: ItemSource {
                                state: current.state,
                                data: None, // Executor will fetch
                            },
                            collection_b: mapping.b().href().clone(),
                            mapping_uid: mapping_uid_source,
                            on_complete: on_complete_handle,
                        }))
                    }
                }
            }

            ItemChange::OnlyB { current, previous } => {
                let mapping_uid = match previous {
                    Some(ref prev) => MappingUidSource::Immediate(prev.mapping_uid),
                    None => mapping_uid_source,
                };

                let uid = current.state.uid.clone();
                Some(ItemOp::DeleteB(DeleteB {
                    target_b: current.state.into(),
                    uid,
                    mapping_uid,
                    on_complete: on_complete_handle,
                }))
            }

            ItemChange::OnBoth { a, b, previous } => {
                match (&a.data, previous) {
                    (ItemDataSource::Unchanged { .. }, Some(prev)) => {
                        if b.state.etag == prev.status.b.etag {
                            None
                        } else {
                            Some(ItemOp::UpdateB(UpdateB {
                                source_a: ItemSource {
                                    state: a.state,
                                    data: None, // Will be fetched on demand
                                },
                                target_b: b.state.into(),
                                old: Some(StatusVersions {
                                    a: prev.status.a.clone(),
                                    b: prev.status.b.clone(),
                                }),
                                mapping_uid: MappingUidSource::Immediate(prev.mapping_uid),
                                on_complete: on_complete_handle,
                            }))
                        }
                    }
                    (ItemDataSource::Unchanged { .. }, None) => {
                        // XXX: unchanged but first time seen. Should not happen!?
                        //      our data model needs to be refined and prohibit these states.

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
                                mapping_uid: mapping_uid_source,
                                on_complete: on_complete_handle,
                            }))
                        } else {
                            Some(ItemOp::UpdateB(UpdateB {
                                source_a: ItemSource {
                                    state: a.state,
                                    data: None, // Will be fetched on demand
                                },
                                target_b: b.state.into(),
                                old: None, // No previous status
                                mapping_uid: mapping_uid_source,
                                on_complete: on_complete_handle,
                            }))
                        }
                    }

                    (ItemDataSource::Changed(data_a), Some(prev)) => {
                        Some(ItemOp::UpdateB(UpdateB {
                            source_a: ItemSource {
                                state: a.state,
                                data: Some(data_a.clone()),
                            },
                            target_b: b.state.into(),
                            old: Some(StatusVersions {
                                a: prev.status.a.clone(),
                                b: prev.status.b.clone(),
                            }),
                            mapping_uid: MappingUidSource::Immediate(prev.mapping_uid),
                            on_complete: on_complete_handle,
                        }))
                    }

                    (ItemDataSource::Changed(data_a), None) => {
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
                                mapping_uid: mapping_uid_source,
                                on_complete: on_complete_handle,
                            }))
                        } else {
                            Some(ItemOp::UpdateB(UpdateB {
                                source_a: ItemSource {
                                    state: a.state,
                                    data: Some(data_a.clone()),
                                },
                                target_b: b.state.into(),
                                old: None, // No previous status
                                mapping_uid: mapping_uid_source,
                                on_complete: on_complete_handle,
                            }))
                        }
                    }
                }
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
