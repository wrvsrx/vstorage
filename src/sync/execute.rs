// Copyright 2023-2024 Hugo Osvaldo Barrera
//
// SPDX-License-Identifier: EUPL-1.2

//! See [`Executor`] as the main type in this module.

use log::{debug, error, info, warn};

use crate::{
    CollectionId, Href,
    base::{CreateItemOptions, ItemVersion, Storage},
    disco::DiscoveredCollection,
};

use super::{
    error::SyncError,
    plan::{
        CollectionAction, CollectionPlan, ItemAction, Plan, PropertyAction, PropertyPlan,
        ResolvedMapping, StatusAction, SyncAction,
    },
    status::{MappingUid, Side, StatusDatabase, StatusError},
};

/// Context for executing actions, reducing parameter passing.
struct ExecutionContext<'a> {
    storage_a: &'a dyn Storage,
    storage_b: &'a dyn Storage,
    status: &'a StatusDatabase,
    mapping_uid: MappingUid,
}

/// Executes a plan or individual actions.
///
/// At this time, an executor can only execute a plan, but in future it may be able to execute a
/// stream of actions for keeping collections continuously in sync.
pub struct Executor {
    on_error: fn(SyncError),
}

impl Executor {
    /// Create a new instance.
    ///
    /// Use the given `on_error` function to handle non-fatal errors. See [`Executor::plan`] for
    /// further details on error handling.
    pub fn new(on_error: fn(SyncError)) -> Executor {
        Executor { on_error }
    }

    /// Executes a whole plan.
    ///
    /// # Errors
    ///
    /// Returns `Err(_)` if a fatal error occurred when interacting with the status database. Fatal
    /// errors are errors that occur when interacting with the status database, which tracks the
    /// current state of multiple storages. When a fatal error occurs, neither the status database
    /// nor the `Executor` instance should be re-used until the underlying issue is resolved.
    ///
    /// When a non-fatal error occurs, the `on_error` shall be invoked. E.g.: when the plan
    /// requires creating many items, if a single item fails, the error for this operation is
    /// passed to the `on_error` function, while the overall operation continues. This allows
    /// handling individual errors (e.g.: displaying them to a user) without interrupting the
    /// operation or having to wait for the completion of the entire operation.
    pub async fn plan(&self, plan: Plan, status: &StatusDatabase) -> Result<(), StatusError> {
        let storage_a = plan.storage_a.as_ref();
        let storage_b = plan.storage_b.as_ref();

        // Clear these first, since they might conflict with a new mapping.
        if !plan.stale_collections.is_empty() {
            info!("Flushing stale collections: {:?}", plan.stale_collections);
            status.flush_stale_mappings(plan.stale_collections)?;
        }

        for plan in plan.collection_plans {
            let CollectionPlan {
                action,
                items,
                properties,
                mapping,
            } = plan;

            // Only executes creation or update actions. Deletions are done after item actions.
            let (mapping_uid, side_to_delete) = match self
                .collection(&action, status, &mapping, storage_a, storage_b)
                .await?
            {
                Ok((m, s)) => (m, s),
                Err(err) => {
                    (self.on_error)(SyncError::collection(action, mapping, err));
                    continue;
                }
            };

            for item in items {
                self.item(item, storage_a, storage_b, status, mapping_uid)
                    .await?;
            }

            for prop in properties {
                self.property(prop, storage_a, storage_b, status, mapping_uid, &mapping)
                    .await?;
            }

            if let Some(side) = side_to_delete {
                // Presumably, item operations deleted all items. If another client created new items,
                // then the collection won't be empty and deletion will (rightfully) fail.
                let (storage, href) = match side {
                    Side::A => (storage_a, mapping.a().href()),
                    Side::B => (storage_b, mapping.b().href()),
                };
                if let Err(err) = delete_collection(href, status, storage, mapping_uid).await? {
                    let action = CollectionAction::Delete(mapping_uid, side);
                    (self.on_error)(SyncError::collection(action, mapping, err));
                }
            }
        }

        Ok(())
    }

    /// Execute this collection's action.
    ///
    /// Returns the [`MappingUid`] for this collection and the side that needs to be deleted, if
    /// any.
    ///
    /// # Errors
    ///
    /// - Returns `Err(_)` if a fatal error occurred when interacting with the status database.
    /// - Returns `Ok(Err(_))` in case of non-fatal error.
    async fn collection(
        &self,
        action: &CollectionAction,
        status: &StatusDatabase,
        mapping: &ResolvedMapping,
        storage_a: &dyn Storage,
        storage_b: &dyn Storage,
    ) -> Result<Result<(MappingUid, Option<Side>), ExecutionError>, StatusError> {
        let a = mapping.a();
        let b = mapping.b();
        match action {
            CollectionAction::NoAction(mapping_uid) => Ok(Ok((*mapping_uid, None))),
            CollectionAction::SaveToStatus => status
                .get_or_add_collection(a.href(), b.href())
                .map(|uid| Ok((uid, None))),
            CollectionAction::CreateInOne(side) => {
                let storage = match side {
                    Side::A => storage_a,
                    Side::B => storage_b,
                };
                create_collection(storage, status, mapping, *side)
                    .await
                    .map(|r| r.map(|uid| (uid, None)))
            }
            CollectionAction::CreateInBoth => {
                create_both_collections(storage_a, storage_b, mapping, status)
                    .await
                    .map(|r| r.map(|uid| (uid, None)))
            }
            CollectionAction::Delete(mapping, side) => Ok(Ok((*mapping, Some(*side)))),
        }
    }

    /// Execute action for a single item.
    ///
    /// # Errors
    ///
    /// - Returns `Err(_)` if a fatal error occurred when interacting with the status database.
    /// - Returns `Ok(Err(_))` in case of non-fatal error.
    #[inline]
    async fn item(
        &self,
        item: ItemAction,
        a: &dyn Storage,
        b: &dyn Storage,
        status: &StatusDatabase,
        mapping_uid: MappingUid,
    ) -> Result<(), StatusError> {
        debug!("Executing item action: {item}");

        let context = ExecutionContext {
            storage_a: a,
            storage_b: b,
            status,
            mapping_uid,
        };

        match &item {
            ItemAction::StatusOnly(action) => Self::execute_status_action(action.clone(), &context),
            ItemAction::Sync(action) => {
                match self.execute_sync_action(action.clone(), &context).await {
                    Ok(Ok(())) => Ok(()),
                    Ok(Err(err)) => {
                        (self.on_error)(SyncError::item(item, err));
                        Ok(())
                    }
                    Err(err) => Err(err),
                }
            }
            ItemAction::Conflict(conflict) => {
                // TODO: should call on_error
                error!("Conflict for items {}. Skipping.", conflict.a.uid);
                Ok(())
            }
        }
    }

    /// Execute a status-only action (no storage operations).
    ///
    /// # Errors
    ///
    /// Returns `Err(_)` if a fatal error occurred when interacting with the status database.
    fn execute_status_action(
        action: StatusAction,
        context: &ExecutionContext<'_>,
    ) -> Result<(), StatusError> {
        match action {
            StatusAction::Insert {
                uid,
                hash,
                versions,
            } => context.status.insert_item(
                context.mapping_uid,
                &uid,
                &hash,
                &versions.a,
                &versions.b,
            ),
            StatusAction::Update { hash, old, new } => context
                .status
                .update_item(&hash, &old.a, &old.b, &new.a, &new.b),
            StatusAction::Clear { uid } => context.status.delete_item(context.mapping_uid, &uid),
        }
    }

    /// Execute a sync action (modifies storage and updates status).
    ///
    /// # Errors
    ///
    /// - Returns `Err(_)` if a fatal error occurred when interacting with the status database.
    /// - Returns `Ok(Err(_))` in case of non-fatal error.
    #[allow(clippy::too_many_lines)]
    async fn execute_sync_action(
        &self,
        action: SyncAction,
        context: &ExecutionContext<'_>,
    ) -> Result<Result<(), ExecutionError>, StatusError> {
        match action {
            SyncAction::CreateInA {
                source_b,
                collection_a,
            } => {
                debug!("Creating item in A from {}", source_b.href);

                let opts = CreateItemOptions::default();
                let new_a = match context
                    .storage_a
                    .create_item(&collection_a, &source_b.data, opts)
                    .await
                {
                    Ok(item) => item,
                    Err(err) => return Ok(Err(ExecutionError::Storage(err))),
                };

                context.status.insert_item(
                    context.mapping_uid,
                    &source_b.data.ident(),
                    &source_b.data.hash(),
                    &new_a,
                    &source_b.to_item_ver(),
                )?;
                Ok(Ok(()))
            }

            SyncAction::CreateInB {
                source_a,
                collection_b,
            } => {
                debug!("Creating item in B from {}", source_a.href);

                let opts = CreateItemOptions::default();
                let new_b = match context
                    .storage_b
                    .create_item(&collection_b, &source_a.data, opts)
                    .await
                {
                    Ok(item) => item,
                    Err(err) => return Ok(Err(ExecutionError::Storage(err))),
                };

                context.status.insert_item(
                    context.mapping_uid,
                    &source_a.data.ident(),
                    &source_a.data.hash(),
                    &source_a.to_item_ver(),
                    &new_b,
                )?;
                Ok(Ok(()))
            }

            SyncAction::UpdateA {
                source_b,
                target_a,
                old,
            } => {
                debug!("Updating A from {}", source_b.href);

                let new_etag_a = match context
                    .storage_a
                    .update_item(&target_a.href, &target_a.etag, &source_b.data)
                    .await
                {
                    Ok(etag) => etag,
                    Err(err) => return Ok(Err(ExecutionError::Storage(err))),
                };

                let new_a = ItemVersion::new(target_a.href, new_etag_a);
                let new_b = source_b.to_item_ver();

                context.status.update_item(
                    &source_b.data.hash(),
                    &old.a,
                    &old.b,
                    &new_a,
                    &new_b,
                )?;
                Ok(Ok(()))
            }

            SyncAction::UpdateB {
                source_a,
                target_b,
                old,
            } => {
                debug!("Updating B from {}", source_a.href);

                let new_etag_b = match context
                    .storage_b
                    .update_item(&target_b.href, &target_b.etag, &source_a.data)
                    .await
                {
                    Ok(etag) => etag,
                    Err(err) => return Ok(Err(ExecutionError::Storage(err))),
                };

                let new_a = source_a.to_item_ver();
                let new_b = ItemVersion::new(target_b.href, new_etag_b);

                context.status.update_item(
                    &source_a.data.hash(),
                    &old.a,
                    &old.b,
                    &new_a,
                    &new_b,
                )?;
                Ok(Ok(()))
            }

            SyncAction::DeleteA { target_a, uid } => {
                debug!("Deleting from A: {}", target_a.href);

                match context
                    .storage_a
                    .delete_item(&target_a.href, &target_a.etag)
                    .await
                {
                    Ok(()) => {
                        context.status.delete_item(context.mapping_uid, &uid)?;
                        Ok(Ok(()))
                    }
                    Err(err) => Ok(Err(ExecutionError::Storage(err))),
                }
            }

            SyncAction::DeleteB { target_b, uid } => {
                debug!("Deleting from B: {}", target_b.href);

                match context
                    .storage_b
                    .delete_item(&target_b.href, &target_b.etag)
                    .await
                {
                    Ok(()) => {
                        context.status.delete_item(context.mapping_uid, &uid)?;
                        Ok(Ok(()))
                    }
                    Err(err) => Ok(Err(ExecutionError::Storage(err))),
                }
            }
        }
    }

    /// Execute action for a single property
    ///
    /// # Errors
    ///
    /// Returns an error in case of a fatal error. See: [`Executor::plan`]
    async fn property(
        &self,
        plan: PropertyPlan,
        a: &dyn Storage,
        b: &dyn Storage,
        status: &StatusDatabase,
        mapping_uid: MappingUid,
        mapping: &ResolvedMapping,
    ) -> Result<(), StatusError> {
        let href_a = mapping.a().href();
        let href_b = mapping.b().href();
        match &plan.action {
            PropertyAction::Write { value, side } => {
                let (storage, href) = match side {
                    Side::A => (a, href_a),
                    Side::B => (b, href_b),
                };
                if let Err(err) = storage.set_property(href, plan.property, value).await {
                    (self.on_error)(SyncError::property(plan.action, err.into()));
                    Ok(())
                } else {
                    status.set_property(mapping_uid, href_a, href_b, plan.property.name(), value)
                }
            }
            PropertyAction::Delete(side) => {
                let (storage, href) = match side {
                    Side::A => (a, href_a),
                    Side::B => (b, href_b),
                };
                if let Err(err) = storage.unset_property(href, plan.property).await {
                    (self.on_error)(SyncError::property(plan.action, err.into()));
                    Ok(())
                } else {
                    status.delete_property(mapping_uid, href_a, href_b, plan.property.name())
                }
            }
            PropertyAction::ClearStatus => {
                status.delete_property(mapping_uid, href_a, href_b, plan.property.name())
            }
            PropertyAction::UpdateStatus { value } => {
                status.set_property(mapping_uid, href_a, href_b, plan.property.name(), value)
            }
            PropertyAction::Conflict => {
                // TODO: call on_error instead.
                error!("Conflict for property {}. Skipping.", plan.property.name());
                Ok(())
            }
        }
    }
}

/// Error during execution of a synchronisation [`Plan`]. See [`SyncError`].
#[derive(thiserror::Error, Debug)]
pub enum ExecutionError {
    #[error(transparent)]
    Storage(#[from] crate::Error),
    #[error("created collection {1} on side {0} does not have the expected id, it has: {2:?}")]
    IdMismatch(Side, Href, Option<CollectionId>),
}

async fn delete_collection(
    href: &Href,
    status: &StatusDatabase,
    storage: &dyn Storage,
    mapping_uid: MappingUid,
) -> Result<Result<(), ExecutionError>, StatusError> {
    match storage.delete_collection(href).await {
        Ok(()) => Ok(Ok(status.remove_collection(mapping_uid)?)),
        Err(err) => Ok(Err(ExecutionError::Storage(err))),
    }
}

/// Creates a collection and updates the state accordingly.
async fn create_collection(
    storage: &dyn Storage,
    status: &StatusDatabase,
    mapping: &ResolvedMapping,
    side: Side,
) -> Result<Result<MappingUid, ExecutionError>, StatusError> {
    let (target, existing) = match side {
        Side::A => (mapping.a(), mapping.b()),
        Side::B => (mapping.b(), mapping.a()),
    };
    let new = match storage.create_collection(target.href()).await {
        Ok(c) => c,
        Err(err) => return Ok(Err(ExecutionError::Storage(err))),
    };
    if new.href() != target.href() {
        warn!(
            "Created collection has href {}, expected {}.",
            new.href(),
            target.href()
        );
    }

    if let Err(err) = check_id_matches_expected(target.id(), storage, new.href(), side).await {
        return Ok(Err(err));
    }
    let mapping_uid = match side {
        Side::A => status.add_collection(new.href(), existing.href()),
        Side::B => status.add_collection(existing.href(), new.href()),
    }?;
    Ok(Ok(mapping_uid))
}

async fn create_both_collections(
    storage_a: &dyn Storage,
    storage_b: &dyn Storage,
    mapping: &ResolvedMapping,
    status: &StatusDatabase,
) -> Result<Result<MappingUid, ExecutionError>, StatusError> {
    let href_a = mapping.a().href();
    let href_b = mapping.b().href();
    let id_a = mapping.a().id();
    let id_b = mapping.b().id();

    let new_a = match storage_a.create_collection(href_a).await {
        Ok(c) => c,
        Err(err) => return Ok(Err(ExecutionError::Storage(err))),
    };
    if let Err(err) = check_id_matches_expected(id_a, storage_a, new_a.href(), Side::A).await {
        return Ok(Err(err));
    }
    let new_b = match storage_b.create_collection(href_b).await {
        Ok(c) => c,
        Err(err) => return Ok(Err(ExecutionError::Storage(err))),
    };
    if let Err(err) = check_id_matches_expected(id_b, storage_b, new_b.href(), Side::B).await {
        return Ok(Err(err));
    }

    Ok(Ok(status.get_or_add_collection(href_a, href_b)?))
}

async fn check_id_matches_expected(
    expected_id: Option<&CollectionId>,
    storage: &dyn Storage,
    collection: &Href,
    side: Side,
) -> Result<(), ExecutionError> {
    if let Some(expected_id) = expected_id {
        let disco = storage.discover_collections().await?;
        let created = disco.collections().iter().find(|c| c.href() == collection);
        // FIXME: returned error description is incorrect in case of None.
        let created_id = created.map(DiscoveredCollection::id);
        if created_id != Some(expected_id) {
            return Err(ExecutionError::IdMismatch(
                side,
                collection.to_string(),
                created_id.cloned(),
            ));
        }
    }
    Ok(())
}
