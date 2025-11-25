// Copyright 2023-2025 Hugo Osvaldo Barrera
//
// SPDX-License-Identifier: EUPL-1.2

//! Stream-based plan generation.
//!
//! This module provides functions for generating synchronisation operations as streams,
//! allowing incremental processing and execution without buffering entire plans in memory.

use std::collections::HashSet;
use std::sync::Arc;

use futures_util::stream::{Stream, StreamExt};
use log::warn;

use crate::sync::{
    conflict::ConflictResolver,
    declare::{OnDelete, OnEmpty, StoragePair},
    operation::{CollectionOp, ItemOp, MappingUidSource, Operation, PropertyOp},
    ordering::{DeletionBarrier, completion_pair},
    plan::{
        ItemForPlanning, PlanError, ResolvedMapping, StatusForItemWithUid, generate_item_operation,
        items_for_collection, load_and_create_property_operations,
    },
    status::{MappingUid, Side, StatusDatabase},
};

/// State for a single collection's operation generation.
pub(super) struct CollectionPlanState {
    phase: CollectionPhase,
    // Collection operation state.
    collection_op: Option<CollectionOp>,
    collection_deletion: Option<CollectionOp>,
    mapping_uid_source: MappingUidSource,
    deletion_barrier: Option<DeletionBarrier>,
    // Item data (buffered, algorithmically required).
    items_a: Vec<ItemForPlanning>,
    items_b: Vec<ItemForPlanning>,
    status_uids: Vec<String>,
    // Mapping for this collection.
    mapping: Arc<ResolvedMapping>,
}

impl CollectionPlanState {
    /// Returns true if properties should be skipped.
    fn skip_properties(&self) -> bool {
        self.collection_deletion.is_some()
    }
}

/// Phases of operation generation for a single collection.
enum CollectionPhase {
    CollectionOp,
    ItemOps {
        all_uids: Option<std::vec::IntoIter<String>>,
        mapping_uid_source: MappingUidSource,
    },
    PropertyOps {
        properties: Option<std::vec::IntoIter<PropertyOp>>,
    },
    CollectionDeletion,
    Done,
}

/// Internal state for the Plan stream implementation.
pub(super) struct PlanStreamState {
    pub(super) pair: StoragePair,
    pub(super) status: Option<Arc<StatusDatabase>>,
    pub(super) mappings: std::vec::IntoIter<Arc<ResolvedMapping>>,
    pub(super) current_collection: Option<CollectionPlanState>,
    pub(super) stale_mappings: Option<Vec<MappingUid>>,
}

impl PlanStreamState {
    pub(super) async fn next_operation(
        mut self,
    ) -> Option<(Result<Operation, PlanError>, PlanStreamState)> {
        if let Some(stale_uids) = self.stale_mappings.take() {
            return Some((Ok(Operation::FlushStaleMappings { stale_uids }), self));
        }

        loop {
            if let Some(ref mut collection) = self.current_collection {
                if let Some(result) = generate_next_collection_operation(
                    collection,
                    &self.pair,
                    self.status.as_deref(),
                )
                .await
                {
                    return Some((result, self));
                }
                // Current collection is exhausted, move to next.
                self.current_collection = None;
            }

            if let Some(mapping) = self.mappings.next() {
                // No current collection or it's exhausted, try the next one.

                match create_collection_plan(&self.pair, mapping, self.status.as_deref()).await {
                    Ok(Some(collection_plan)) => {
                        self.current_collection = Some(collection_plan);
                        // Next loop will yield operation from this collection.
                    }
                    Ok(None) => {} // Collection skipped.
                    Err(e) => return Some((Err(e), self)),
                }
            } else {
                // No more mappings, stream is exhausted
                return None;
            }
        }
    }
}

/// Decision about what operations are needed for a collection.
struct CollectionPlan {
    /// None if no-op or in case of deletion.
    op: Option<CollectionOp>,
    /// None unless this is a deletion scenario.
    deletion: Option<CollectionOp>,
    /// Barrier for coordinating deletion with item/property operations.
    /// None unless this is a deletion scenario.
    deletion_barrier: Option<DeletionBarrier>,
    /// Source of mapping UID for items in this collection.
    mapping_uid_source: MappingUidSource,
}

/// Determine the collection operation plan based on current state.
#[allow(clippy::too_many_lines)]
fn determine_collection_operation(
    a_exists: bool,
    b_exists: bool,
    mapping_uid: Option<MappingUid>,
    on_delete: OnDelete,
    mapping: Arc<ResolvedMapping>,
) -> CollectionPlan {
    match (a_exists, b_exists, mapping_uid) {
        // Both missing:  create on both sides.
        (false, false, _) => {
            let (completion, wait) = completion_pair();
            CollectionPlan {
                op: Some(CollectionOp::CreateInBoth {
                    mapping,
                    completion,
                }),
                deletion: None,
                deletion_barrier: None,
                mapping_uid_source: MappingUidSource::Deferred(wait),
            }
        }
        // Both exist and are new: save to status.
        (true, true, None) => {
            let (completion, wait) = completion_pair();
            CollectionPlan {
                op: Some(CollectionOp::SaveToStatus {
                    mapping,
                    completion,
                }),
                deletion: None,
                deletion_barrier: None,
                mapping_uid_source: MappingUidSource::Deferred(wait),
            }
        }
        // Both exist, already in status: noop.
        (true, true, Some(m)) => CollectionPlan {
            op: None,
            deletion: None,
            deletion_barrier: None,
            mapping_uid_source: MappingUidSource::Immediate(m),
        },

        // Deleted from A (exists in B): delete from B.
        (false, true, Some(m)) => {
            if on_delete == OnDelete::Skip {
                CollectionPlan {
                    op: None,
                    deletion: None,
                    deletion_barrier: None,
                    mapping_uid_source: MappingUidSource::Immediate(m),
                }
            } else {
                let barrier = DeletionBarrier::new();
                let wait_handle = barrier.wait_handle();

                CollectionPlan {
                    op: None,
                    deletion: Some(CollectionOp::Delete {
                        mapping,
                        mapping_uid: m,
                        side: Side::B,
                        wait_for_items: wait_handle,
                    }),
                    deletion_barrier: Some(barrier),
                    mapping_uid_source: MappingUidSource::Immediate(m),
                }
            }
        }
        // New in B only: create in A.
        (false, true, None) => {
            let (completion, wait) = completion_pair();
            CollectionPlan {
                op: Some(CollectionOp::CreateInOne {
                    mapping,
                    side: Side::A,
                    completion,
                }),
                deletion: None,
                deletion_barrier: None,
                mapping_uid_source: MappingUidSource::Deferred(wait),
            }
        }
        // New in A only: create in B.
        (true, false, None) => {
            let (completion, wait) = completion_pair();
            CollectionPlan {
                op: Some(CollectionOp::CreateInOne {
                    mapping,
                    side: Side::B,
                    completion,
                }),
                deletion: None,
                deletion_barrier: None,
                mapping_uid_source: MappingUidSource::Deferred(wait),
            }
        }
        // Deleted from B (exists in A): delete from A.
        (true, false, Some(m)) => {
            if on_delete == OnDelete::Skip {
                CollectionPlan {
                    op: None,
                    deletion: None,
                    deletion_barrier: None,
                    mapping_uid_source: MappingUidSource::Immediate(m),
                }
            } else {
                let barrier = DeletionBarrier::new();
                let wait_handle = barrier.wait_handle();

                CollectionPlan {
                    op: None,
                    deletion: Some(CollectionOp::Delete {
                        mapping,
                        mapping_uid: m,
                        side: Side::A,
                        wait_for_items: wait_handle,
                    }),
                    deletion_barrier: Some(barrier),
                    mapping_uid_source: MappingUidSource::Immediate(m),
                }
            }
        }
    }
}

/// Create a `CollectionPlanState` for a single collection.
///
/// This function performs the initial data loading and state setup for generating
/// operations for a single collection.
#[allow(clippy::too_many_lines)]
async fn create_collection_plan(
    pair: &StoragePair,
    mapping: Arc<ResolvedMapping>,
    status: Option<&StatusDatabase>,
) -> Result<Option<CollectionPlanState>, PlanError> {
    let mapping_uid = status
        .map(|s| s.get_mapping_uid(mapping.a().href(), mapping.b().href()))
        .transpose()?
        .flatten();

    let (items_a, items_b) = tokio::try_join!(
        items_for_collection(
            status,
            pair.storage_a().as_ref(),
            mapping.a().href(),
            Side::A,
            mapping_uid
        ),
        items_for_collection(
            status,
            pair.storage_b().as_ref(),
            mapping.b().href(),
            Side::B,
            mapping_uid
        ),
    )?;

    let status_uids = match (status, mapping_uid) {
        (Some(s), Some(m)) => {
            let uids = s.all_uids(m)?;
            if !uids.is_empty() && pair.on_empty == OnEmpty::Skip {
                // Status has entries and we've been told to skip emptying
                if items_a.is_empty() && !items_b.is_empty() {
                    warn!(
                        "Collection {} has been emptied on storage a.",
                        mapping.alias
                    );
                    return Ok(None);
                }
                if !items_a.is_empty() && items_b.is_empty() {
                    warn!(
                        "Collection {} has been emptied on storage b.",
                        mapping.alias
                    );
                    return Ok(None);
                }
            }
            uids
        }
        _ => Vec::with_capacity(0),
    };

    let CollectionPlan {
        op,
        deletion,
        deletion_barrier,
        mapping_uid_source,
    } = determine_collection_operation(
        mapping.a.exists,
        mapping.b.exists,
        mapping_uid,
        pair.on_delete,
        mapping.clone(),
    );

    Ok(Some(CollectionPlanState {
        phase: CollectionPhase::CollectionOp,
        collection_op: op,
        collection_deletion: deletion,
        mapping_uid_source,
        deletion_barrier,
        items_a,
        items_b,
        status_uids,
        mapping,
    }))
}

/// Generate the next operation from a collection's state.
///
/// Returns `Some(operation)` if there's a next operation for this collection,
/// or `None` if the collection is exhausted.
#[allow(clippy::too_many_lines)]
async fn generate_next_collection_operation(
    state: &mut CollectionPlanState,
    pair: &StoragePair,
    status: Option<&StatusDatabase>,
) -> Option<Result<Operation, PlanError>> {
    loop {
        match state.phase {
            CollectionPhase::CollectionOp => {
                let mapping_uid_source = state.mapping_uid_source.clone();

                state.phase = CollectionPhase::ItemOps {
                    all_uids: None,
                    mapping_uid_source,
                };

                if let Some(op) = state.collection_op.take() {
                    return Some(Ok(Operation::Collection(op)));
                }
                // No collection op, continue to items
            }

            CollectionPhase::ItemOps {
                ref mut all_uids,
                ref mapping_uid_source,
            } => {
                if all_uids.is_none() {
                    // Initialize UID iterator on first call.
                    let all_uids_set: HashSet<&str> = state
                        .items_a
                        .iter()
                        .chain(state.items_b.iter())
                        .map(|i| i.state.uid.as_str())
                        .chain(state.status_uids.iter().map(String::as_str))
                        .collect();

                    *all_uids = Some(
                        all_uids_set
                            .into_iter()
                            .map(ToOwned::to_owned)
                            .collect::<Vec<_>>()
                            .into_iter(),
                    );
                }

                if let Some(uid) = all_uids.as_mut().and_then(std::iter::Iterator::next) {
                    let item_a = state.items_a.iter().find(|i| i.state.uid == uid);
                    let item_b = state.items_b.iter().find(|i| i.state.uid == uid);

                    let previous = match (status, mapping_uid_source.immediate()) {
                        (Some(s), Some(m)) => match s.get_item_hash_by_uid(m, &uid) {
                            Ok(Some(status)) => Some(StatusForItemWithUid {
                                status,
                                mapping_uid: m,
                            }),
                            Ok(None) => None,
                            Err(e) => return Some(Err(e.into())),
                        },
                        _ => None,
                    };

                    if let Some(item_op) = generate_item_operation(
                        item_a,
                        item_b,
                        previous,
                        &uid,
                        &state.mapping,
                        mapping_uid_source.clone(),
                        state.deletion_barrier.as_ref(),
                    ) {
                        return Some(Ok(Operation::Item(item_op)));
                    }
                    // No operation for this UID, continue to next
                    continue;
                }

                // UID iterator exhausted; no more items.
                if state.skip_properties() {
                    state.phase = CollectionPhase::CollectionDeletion;
                } else {
                    state.phase = CollectionPhase::PropertyOps { properties: None };
                }
            }

            CollectionPhase::PropertyOps { ref mut properties } => {
                if properties.is_none() {
                    // Load properties on first call.
                    match load_and_create_property_operations(
                        &state.mapping,
                        state.mapping_uid_source.immediate(),
                        pair,
                        status,
                        state.deletion_barrier.as_ref(),
                    )
                    .await
                    {
                        Ok(props) => *properties = Some(props.into_iter()),
                        Err(e) => return Some(Err(e)),
                    }
                }

                if let Some(op) = properties.as_mut().and_then(std::vec::IntoIter::next) {
                    return Some(Ok(Operation::Property(op)));
                }

                // No more properties.
                state.phase = CollectionPhase::CollectionDeletion;
            }

            CollectionPhase::CollectionDeletion => {
                state.phase = CollectionPhase::Done;

                if let Some(op) = state.collection_deletion.take() {
                    return Some(Ok(Operation::Collection(op)));
                }
            }

            CollectionPhase::Done => {
                return None;
            }
        }
    }
}

/// Wrap a stream of operations to automatically resolve conflicts.
///
/// This function takes a stream that may contain conflict operations and a conflict resolver,
/// and returns a new stream where all conflicts have been replaced with resolved operations.
pub fn resolve_conflicts<S, R>(
    operations: S,
    resolver: R,
) -> impl Stream<Item = Result<Operation, PlanError>>
where
    S: Stream<Item = Result<Operation, PlanError>>,
    R: ConflictResolver + Clone + 'static,
{
    operations.then(move |result| {
        let resolver = resolver.clone();
        async move {
            match result {
                Ok(operation) => match operation {
                    Operation::Item(ItemOp::Conflict {
                        info, mapping_uid, ..
                    }) => match mapping_uid.resolve().await {
                        Ok(uid) => Ok(Operation::Item(resolver.resolve_item(info, uid))),
                        Err(err) => Err(PlanError::from(err)),
                    },
                    Operation::Property(PropertyOp::PropertyConflict {
                        property,
                        value_a,
                        value_b,
                        mapping,
                        mapping_uid,
                        ..
                    }) => Ok(Operation::Property(resolver.resolve_property(
                        property,
                        value_a,
                        value_b,
                        mapping,
                        mapping_uid,
                    ))),
                    // Pass through non-conflict operations unchanged
                    op => Ok(op),
                },
                Err(e) => Err(e),
            }
        }
    })
}

#[cfg(test)]
mod test {
    use std::{str::FromStr, sync::Arc};

    use futures_util::stream::StreamExt;
    use tempfile::Builder;

    use crate::{
        CollectionId, ItemKind,
        sync::{
            declare::{OnEmpty, StoragePair, SyncedCollection},
            plan::Plan,
        },
        vdir::VdirStorage,
    };

    use super::{CollectionOp, ItemOp, Operation};

    #[tokio::test]
    async fn test_stream_no_mappings() {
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
        let stream = Plan::new(pair, None).await.unwrap();

        let operations: Vec<_> = stream.collect::<Vec<_>>().await;
        assert_eq!(operations.len(), 0);
    }

    #[tokio::test]
    async fn test_stream_simple_mapping() {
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

        // This sync has a single direct collection mapping.
        let collection = CollectionId::from_str("test").unwrap();
        let pair = StoragePair::new(storage_a.clone(), storage_b.clone())
            .with_mapping(SyncedCollection::direct(collection));

        let stream = Plan::new(pair, None).await.unwrap();

        let operations: Vec<_> = stream.collect::<Vec<_>>().await;
        assert!(!operations.is_empty());

        let first = operations.first().unwrap();
        assert!(matches!(first, Ok(Operation::Collection(_))));
    }

    #[tokio::test]
    async fn test_collection_creation_before_items() {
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

        // Create collection on side A with an item
        let collection_id = CollectionId::from_str("test").unwrap();
        let collection_path = dir_a.path().join("test");
        std::fs::create_dir(&collection_path).unwrap();

        // Add an item to the collection
        std::fs::write(
            collection_path.join("item.ics"),
            [
                "BEGIN:VCALENDAR",
                "VERSION:2.0",
                "BEGIN:VEVENT",
                "UID:test-item",
                "DTSTART:20240101T120000Z",
                "END:VEVENT",
                "END:VCALENDAR",
                "",
            ]
            .join("\r\n"),
        )
        .unwrap();

        // Collection doesn't exist on side B, so it needs to be created
        let pair = StoragePair::new(storage_a.clone(), storage_b.clone())
            .with_mapping(SyncedCollection::direct(collection_id));

        let stream = Plan::new(pair, None).await.unwrap();
        let operations: Vec<_> = stream.collect::<Vec<_>>().await;

        // Find positions of collection creation and item operations
        let mut collection_create_pos = None;
        let mut first_item_pos = None;

        for (i, op_result) in operations.iter().enumerate() {
            if let Ok(op) = op_result {
                match op {
                    Operation::Collection(
                        CollectionOp::CreateInOne { .. } | CollectionOp::CreateInBoth { .. },
                    ) => {
                        assert!(
                            collection_create_pos.replace(i).is_none(),
                            "more than one collection creation event"
                        );
                    }
                    Operation::Item(ItemOp::CreateInA(_) | ItemOp::CreateInB(_)) => {
                        assert!(
                            first_item_pos.replace(i).is_none(),
                            "more than one item creation event"
                        );
                    }
                    _ => {}
                }
            }
        }

        let coll_pos = collection_create_pos.unwrap();
        let item_pos = first_item_pos.unwrap();
        assert!(coll_pos < item_pos);
    }

    #[tokio::test]
    async fn test_collection_deletion_after_items() {
        use crate::sync::status::StatusDatabase;

        let dir_a = Builder::new().prefix("vstorage").tempdir().unwrap();
        let dir_b = Builder::new().prefix("vstorage").tempdir().unwrap();
        let db_path = Builder::new().prefix("vstorage").tempdir().unwrap();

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

        let collection_id = CollectionId::from_str("test").unwrap();
        let collection_path = dir_b.path().join("test");
        std::fs::create_dir(&collection_path).unwrap();

        std::fs::write(
            collection_path.join("item.ics"),
            [
                "BEGIN:VCALENDAR",
                "VERSION:2.0",
                "BEGIN:VEVENT",
                "UID:test-item",
                "DTSTART:20240101T120000Z",
                "END:VEVENT",
                "END:VCALENDAR",
                "",
            ]
            .join("\r\n"),
        )
        .unwrap();

        // Create status database and record the collection + item as previously synced.
        let status_path = db_path.path().join("status.db");
        let status = Arc::new(StatusDatabase::open_or_create(&status_path).unwrap());

        // Set up the pair with the collection mapping.
        let pair = StoragePair::new(storage_a.clone(), storage_b.clone())
            .with_mapping(SyncedCollection::direct(collection_id.clone()))
            .on_empty(OnEmpty::Sync);

        // First sync: establish the collection and item in status database
        {
            use crate::sync::execute::Executor;
            let stream = Plan::new(pair.clone(), Some(status.clone())).await.unwrap();
            let operations: Vec<_> = stream.collect::<Vec<_>>().await;

            Executor::new(|_| {})
                .execute_stream(
                    storage_a.clone(),
                    storage_b.clone(),
                    futures_util::stream::iter(operations),
                    &status,
                    4,
                )
                .await
                .unwrap()
                .unwrap();
        }

        // Simulate out-of-band deletion from side B only.
        std::fs::remove_dir_all(&collection_path).unwrap();

        // Second sync: should delete items first, then collection.
        let stream = Plan::new(pair, Some(status)).await.unwrap();
        let operations: Vec<_> = stream.collect::<Vec<_>>().await;

        let mut first_item_delete_pos = None;
        let mut collection_delete_pos = None;

        for (i, op_result) in operations.iter().enumerate() {
            if let Ok(op) = op_result {
                match op {
                    Operation::Item(ItemOp::DeleteA(_)) => {
                        if first_item_delete_pos.is_none() {
                            first_item_delete_pos = Some(i);
                        }
                    }
                    Operation::Collection(CollectionOp::Delete { .. }) => {
                        if collection_delete_pos.is_none() {
                            collection_delete_pos = Some(i);
                        }
                    }
                    _ => {}
                }
            }
        }

        let item_pos = first_item_delete_pos.unwrap();
        let coll_pos = collection_delete_pos.unwrap();
        assert!(
            item_pos < coll_pos,
            "Item deletion (pos {item_pos}) must come before collection deletion (pos {coll_pos})"
        );
    }
}
