// Copyright 2023-2024 Hugo Osvaldo Barrera
//
// SPDX-License-Identifier: EUPL-1.2

//! See [`Executor`] as the main type in this module.

use std::{borrow::Cow, sync::Arc};

use futures_util::stream::{Stream, StreamExt, TryStreamExt};
use log::{debug, error, warn};

use crate::{
    CollectionId, Href,
    base::{CreateItemOptions, ItemVersion, Storage},
    disco::DiscoveredCollection,
    sync::{
        operation::{DeleteA, DeleteB, StatusOnly, WriteInA, WriteInB, WriteMode},
        ordering::CompletionDroppedError,
    },
};

use super::{
    analysis::{ResolvedMapping, StatusAction},
    error::SyncError,
    operation::{CollectionOp, ItemOp, Operation, PropertyOp},
    plan::PlanError,
    status::{MappingUid, Side, StatusDatabase, StatusError},
};

enum StreamError {
    Planning(PlanError),
    Status(StatusError),
}

impl From<StatusError> for StreamError {
    fn from(e: StatusError) -> Self {
        StreamError::Status(e)
    }
}

/// Executes a plan or individual actions.
///
/// At this time, an executor can only execute a plan, but in future it may be able to execute a
/// stream of actions for keeping collections continuously in sync.
pub struct Executor {
    on_error: fn(SyncError),
    concurrency: usize,
}

impl Executor {
    /// Create a new instance with default concurrency.
    ///
    /// Use the given `on_error` function to handle non-fatal errors during execution.
    /// Non-fatal errors occur during storage operations (e.g., creating items), while
    /// fatal errors occur when interacting with the status database.
    ///
    /// Default concurrency is 4. Use [`with_concurrency`](Self::with_concurrency) to
    /// customize it.
    pub fn new(on_error: fn(SyncError)) -> Executor {
        Executor {
            on_error,
            concurrency: 4,
        }
    }

    /// Set the concurrency level for operation execution.
    ///
    /// This controls how many operations can execute in parallel. Higher values may improve
    /// performance but increase resource usage.
    #[must_use]
    pub fn with_concurrency(mut self, concurrency: usize) -> Self {
        self.concurrency = concurrency;
        self
    }

    /// Create an item, reporting any error. Returns `None` if an error occurred.
    async fn create_item(
        &self,
        storage: &dyn Storage,
        collection: &Href,
        data: &crate::base::Item,
        op: Operation,
    ) -> Option<ItemVersion> {
        match storage
            .create_item(collection, data, CreateItemOptions::default())
            .await
        {
            Ok(v) => Some(v),
            Err(e) => {
                (self.on_error)(SyncError::new(op, ExecutionError::Storage(e)));
                None
            }
        }
    }

    /// Update an item, reporting any error. Returns `None` if an error occurred.
    async fn update_item(
        &self,
        storage: &dyn Storage,
        href: &Href,
        etag: &crate::Etag,
        data: &crate::base::Item,
        op: Operation,
    ) -> Option<crate::Etag> {
        match storage.update_item(href, etag, data).await {
            Ok(etag) => Some(etag),
            Err(e) => {
                {
                    (self.on_error)(SyncError::new(op, ExecutionError::Storage(e)));
                };
                None
            }
        }
    }

    /// Executes a stream of operations with controlled concurrency.
    ///
    /// # Errors
    ///
    /// Returns `Err(_)` if a fatal error occurred when interacting with the status database. Fatal
    /// errors are errors that occur when interacting with the status database. When a fatal error
    /// occurs, neither the status database nor the `Executor` instance should be re-used until the
    /// underlying issue is resolved.
    ///
    /// When a non-fatal error occurs, the `on_error` callback is invoked. This allows handling
    /// individual errors without interrupting the overall operation.
    pub async fn execute_stream(
        &self,
        storage_a: Arc<dyn Storage>,
        storage_b: Arc<dyn Storage>,
        operations: impl Stream<Item = Result<Operation, PlanError>>,
        status: &StatusDatabase,
    ) -> ExecutionResult {
        let a_storage: &dyn Storage = &*storage_a;
        let b_storage: &dyn Storage = &*storage_b;

        // Run everything in one big pipeline.
        let result = operations
            .map(|item| item.map_err(StreamError::Planning))
            .try_for_each_concurrent(self.concurrency, |operation| async {
                self.execute_operation(operation, a_storage, b_storage, status)
                    .await
                    .map_err(StreamError::Status)
            })
            .await;

        match result {
            Ok(()) => Ok(Ok(())),
            Err(StreamError::Planning(plan_err)) => Ok(Err(ExecutionError::Planning(plan_err))),
            Err(StreamError::Status(status_err)) => Err(status_err),
        }
    }

    /// Execute a single operation.
    ///
    /// Dispatches to the appropriate handler based on operation type.
    ///
    /// # Errors
    ///
    /// Returns `Err(_)` if a fatal error occurred when interacting with the status database.
    async fn execute_operation(
        &self,
        operation: Operation,
        storage_a: &dyn Storage,
        storage_b: &dyn Storage,
        status: &StatusDatabase,
    ) -> Result<(), StatusError> {
        match operation {
            Operation::FlushStaleMappings { stale_uids } => status.flush_stale_mappings(stale_uids),
            Operation::Collection(op) => {
                self.execute_collection_op(op, storage_a, storage_b, status)
                    .await
            }
            Operation::Item(op) => self.execute_item_op(op, storage_a, storage_b, status).await,
            Operation::Property(op) => {
                self.execute_property_op(op, storage_a, storage_b, status)
                    .await
            }
        }
    }

    /// Execute a collection operation.
    ///
    /// # Errors
    ///
    /// Returns `Err(_)` if a fatal error occurred when interacting with the status database.
    async fn execute_collection_op(
        &self,
        op: CollectionOp,
        storage_a: &dyn Storage,
        storage_b: &dyn Storage,
        status: &StatusDatabase,
    ) -> Result<(), StatusError> {
        match &op {
            CollectionOp::NoAction { .. } => Ok(()),
            CollectionOp::SaveToStatus {
                mapping,
                completion,
            } => {
                let uid = status.get_or_add_collection(mapping.a().href(), mapping.b().href())?;
                if completion.complete(uid).is_err() {
                    error!("Failed to signal completion; all waiters dropped!?");
                }
                Ok(())
            }
            CollectionOp::CreateInOne {
                mapping,
                side,
                completion,
            } => {
                let storage = match side {
                    Side::A => storage_a,
                    Side::B => storage_b,
                };
                match create_collection(storage, status, mapping, *side).await? {
                    Ok(uid) => {
                        if completion.complete(uid).is_err() {
                            error!("Failed to signal completion; all waiters dropped!?");
                        }
                        Ok(())
                    }
                    Err(err) => {
                        (self.on_error)(SyncError::new(Operation::Collection(op), err));
                        Ok(())
                    }
                }
            }
            CollectionOp::CreateInBoth {
                mapping,
                completion,
            } => match create_both_collections(storage_a, storage_b, mapping, status).await? {
                Ok(uid) => {
                    if completion.complete(uid).is_err() {
                        error!("Failed to signal completion; all waiters dropped!?");
                    }
                    Ok(())
                }
                Err(err) => {
                    (self.on_error)(SyncError::new(Operation::Collection(op), err));
                    Ok(())
                }
            },
            CollectionOp::Delete {
                mapping,
                mapping_uid,
                side,
                wait_for_items,
            } => {
                wait_for_items.wait().await;

                let (storage, href) = match side {
                    Side::A => (storage_a, mapping.a().href()),
                    Side::B => (storage_b, mapping.b().href()),
                };
                if let Err(err) = delete_collection(href, status, storage, *mapping_uid).await? {
                    (self.on_error)(SyncError::new(Operation::Collection(op), err));
                }
                Ok(())
            }
            CollectionOp::StoreSyncToken {
                mapping_uid,
                side,
                token,
                wait_for_items,
            } => {
                let resolved_uid = match mapping_uid.clone().resolve().await {
                    Ok(uid) => uid,
                    Err(err) => {
                        (self.on_error)(SyncError::new(Operation::Collection(op), err.into()));
                        return Ok(());
                    }
                };
                wait_for_items.wait().await;
                status.set_sync_token(resolved_uid, *side, token)?;
                Ok(())
            }
        }
    }

    /// Execute an item operation.
    ///
    /// # Errors
    ///
    /// Returns `Err(_)` if a fatal error occurred when interacting with the status database.
    async fn execute_item_op(
        &self,
        mut op: ItemOp,
        storage_a: &dyn Storage,
        storage_b: &dyn Storage,
        status: &StatusDatabase,
    ) -> Result<(), StatusError> {
        debug!("Executing item operation for UID: {:?}", op.uid());

        let _deletion_completion = match &mut op {
            ItemOp::StatusOnly(data) => data.on_complete.take(),
            ItemOp::WriteInA(data) => data.on_complete.take(),
            ItemOp::WriteInB(data) => data.on_complete.take(),
            ItemOp::DeleteA(data) => data.on_complete.take(),
            ItemOp::DeleteB(data) => data.on_complete.take(),
            ItemOp::Conflict {
                deletion_completion,
                ..
            } => deletion_completion.take(),
        };

        // Note: _deletion_completion will be automatically dropped at the end of this function,
        // signaling completion even on error.
        match op {
            ItemOp::StatusOnly(data) => self.execute_status_action(data, status).await,
            ItemOp::WriteInA(data) => {
                self.execute_write_a(data, storage_a, storage_b, status)
                    .await
            }
            ItemOp::WriteInB(data) => {
                self.execute_write_b(data, storage_a, storage_b, status)
                    .await
            }
            ItemOp::DeleteA(data) => self.execute_delete_a(data, storage_a, status).await,
            ItemOp::DeleteB(data) => self.execute_delete_b(data, storage_b, status).await,
            ItemOp::Conflict {
                info,
                mapping,
                mapping_uid,
                deletion_completion,
            } => {
                (self.on_error)(SyncError::new(
                    Operation::Item(ItemOp::Conflict {
                        info,
                        mapping,
                        mapping_uid,
                        deletion_completion,
                    }),
                    ExecutionError::Conflict,
                ));
                Ok(())
            }
        }
    }

    /// Execute a property operation.
    ///
    /// # Errors
    ///
    /// Returns `Err(_)` if a fatal error occurred when interacting with the status database.
    #[allow(clippy::too_many_lines)]
    async fn execute_property_op(
        &self,
        mut op: PropertyOp,
        storage_a: &dyn Storage,
        storage_b: &dyn Storage,
        status: &StatusDatabase,
    ) -> Result<(), StatusError> {
        let _deletion_completion = match &mut op {
            PropertyOp::Write {
                deletion_completion,
                ..
            }
            | PropertyOp::Delete {
                deletion_completion,
                ..
            }
            | PropertyOp::ClearStatus {
                deletion_completion,
                ..
            }
            | PropertyOp::UpdateStatus {
                deletion_completion,
                ..
            }
            | PropertyOp::PropertyConflict {
                deletion_completion,
                ..
            } => deletion_completion.take(),
        };

        // Note: _deletion_completion will be automatically dropped at the end of this function,
        // signaling completion even on error.
        match &op {
            PropertyOp::Write {
                property,
                value,
                side,
                mapping,
                mapping_uid,
                ..
            } => {
                let href_a = mapping.a().href();
                let href_b = mapping.b().href();
                let (storage, href) = match side {
                    Side::A => (storage_a, href_a),
                    Side::B => (storage_b, href_b),
                };
                if let Err(err) = storage.set_property(href, *property, value).await {
                    (self.on_error)(SyncError::new(Operation::Property(op), err.into()));
                    Ok(())
                } else {
                    let mapping_uid = match mapping_uid.clone().resolve().await {
                        Ok(uid) => uid,
                        Err(err) => {
                            (self.on_error)(SyncError::new(Operation::Property(op), err.into()));
                            return Ok(());
                        }
                    };
                    status.set_property(mapping_uid, href_a, href_b, property.name(), value)
                }
            }
            PropertyOp::Delete {
                property,
                side,
                mapping,
                mapping_uid,
                ..
            } => {
                let href_a = mapping.a().href();
                let href_b = mapping.b().href();
                let (storage, href) = match side {
                    Side::A => (storage_a, href_a),
                    Side::B => (storage_b, href_b),
                };
                if let Err(err) = storage.unset_property(href, *property).await {
                    (self.on_error)(SyncError::new(Operation::Property(op), err.into()));
                    Ok(())
                } else {
                    let mapping_uid = match mapping_uid.clone().resolve().await {
                        Ok(uid) => uid,
                        Err(err) => {
                            (self.on_error)(SyncError::new(Operation::Property(op), err.into()));
                            return Ok(());
                        }
                    };
                    status.delete_property(mapping_uid, href_a, href_b, property.name())
                }
            }
            PropertyOp::ClearStatus {
                property,
                mapping,
                mapping_uid,
                ..
            } => {
                let href_a = mapping.a().href();
                let href_b = mapping.b().href();
                let mapping_uid = match mapping_uid.clone().resolve().await {
                    Ok(uid) => uid,
                    Err(err) => {
                        (self.on_error)(SyncError::new(Operation::Property(op), err.into()));
                        return Ok(());
                    }
                };
                status.delete_property(mapping_uid, href_a, href_b, property.name())
            }
            PropertyOp::UpdateStatus {
                property,
                value,
                mapping,
                mapping_uid,
                ..
            } => {
                let href_a = mapping.a().href();
                let href_b = mapping.b().href();
                let mapping_uid = match mapping_uid.clone().resolve().await {
                    Ok(uid) => uid,
                    Err(err) => {
                        (self.on_error)(SyncError::new(Operation::Property(op), err.into()));
                        return Ok(());
                    }
                };
                status.set_property(mapping_uid, href_a, href_b, property.name(), value)
            }
            PropertyOp::PropertyConflict { property, .. } => {
                // TODO: should call on_error
                error!("Conflict for property {}. Skipping.", property.name());
                Ok(())
            }
        }
    }

    /// Execute a status-only action (no storage operations).
    ///
    /// # Errors
    ///
    /// Returns `Err(_)` if a fatal error occurred when interacting with the status database.
    async fn execute_status_action(
        &self,
        data: StatusOnly,
        status: &'_ StatusDatabase,
    ) -> Result<(), StatusError> {
        let mapping_uid = match data.mapping_uid.clone().resolve().await {
            Ok(uid) => uid,
            Err(err) => {
                (self.on_error)(SyncError::new(
                    Operation::Item(ItemOp::StatusOnly(data)),
                    err.into(),
                ));
                return Ok(());
            }
        };

        match data.action {
            StatusAction::Insert {
                uid,
                hash,
                versions,
            } => status.insert_item(mapping_uid, &uid, &hash, &versions.a, &versions.b),
            StatusAction::Update { hash, old, new } => {
                status.update_item(&hash, &old.a, &old.b, &new.a, &new.b)
            }
            StatusAction::Clear { uid } => status.delete_item(mapping_uid, &uid),
        }
    }

    /// Execute [`WriteInA`] operation.
    ///
    /// Writes an item to storage A from source in storage B.
    #[allow(clippy::too_many_lines)]
    async fn execute_write_a(
        &self,
        data: WriteInA,
        storage_a: &dyn Storage,
        storage_b: &dyn Storage,
        status: &StatusDatabase,
    ) -> Result<(), StatusError> {
        debug!(
            "Writing item to A from {}",
            data.source_b.state.version.href
        );

        let item_data = match &data.source_b.data {
            Some(d) => Cow::Borrowed(d),
            None => match storage_b.get_item(&data.source_b.state.version.href).await {
                Ok((item, _etag)) => Cow::Owned(item),
                Err(e) => {
                    (self.on_error)(SyncError::new(
                        Operation::Item(data.clone().into()),
                        ExecutionError::Storage(e),
                    ));
                    return Ok(());
                }
            },
        };

        let new_b = data.source_b.to_item_ver();
        match &data.mode {
            WriteMode::CreateNew { collection } => match data.mapping_uid.clone().resolve().await {
                Ok(mapping_uid) => {
                    match self
                        .create_item(
                            storage_a,
                            collection,
                            &item_data,
                            Operation::Item(data.clone().into()),
                        )
                        .await
                    {
                        Some(new_a) => status.insert_item(
                            mapping_uid,
                            &item_data.ident(),
                            &item_data.hash(),
                            &new_a,
                            &new_b,
                        ),
                        None => Ok(()),
                    }
                }
                Err(err) => {
                    (self.on_error)(SyncError::new(
                        Operation::Item(data.clone().into()),
                        err.into(),
                    ));
                    Ok(())
                }
            },
            WriteMode::CreateRefresh { collection, old } => {
                match self
                    .create_item(
                        storage_a,
                        collection,
                        &item_data,
                        Operation::Item(data.clone().into()),
                    )
                    .await
                {
                    Some(new_a) => {
                        status.update_item(&item_data.hash(), &old.a, &old.b, &new_a, &new_b)
                    }
                    None => Ok(()),
                }
            }
            WriteMode::UpdateNew { target } => match data.mapping_uid.clone().resolve().await {
                Ok(mapping_uid) => {
                    match self
                        .update_item(
                            storage_a,
                            &target.href,
                            &target.etag,
                            &item_data,
                            Operation::Item(data.clone().into()),
                        )
                        .await
                    {
                        Some(etag) => status.insert_item(
                            mapping_uid,
                            &item_data.ident(),
                            &item_data.hash(),
                            &ItemVersion::new(target.href.clone(), etag),
                            &new_b,
                        ),
                        None => Ok(()),
                    }
                }
                Err(err) => {
                    (self.on_error)(SyncError::new(
                        Operation::Item(data.clone().into()),
                        err.into(),
                    ));
                    Ok(())
                }
            },
            WriteMode::UpdateExisting { old } => {
                match self
                    .update_item(
                        storage_a,
                        &old.a.href,
                        &old.a.etag,
                        &item_data,
                        Operation::Item(data.clone().into()),
                    )
                    .await
                {
                    Some(etag) => {
                        let new_a = ItemVersion::new(old.a.href.clone(), etag);
                        status.update_item(&item_data.hash(), &old.a, &old.b, &new_a, &new_b)
                    }
                    None => Ok(()),
                }
            }
            WriteMode::UpdateForce { target, old } => {
                match self
                    .update_item(
                        storage_a,
                        &target.href,
                        &target.etag,
                        &item_data,
                        Operation::Item(data.clone().into()),
                    )
                    .await
                {
                    Some(etag) => {
                        let new_a = ItemVersion::new(target.href.clone(), etag);
                        status.update_item(&item_data.hash(), &old.a, &old.b, &new_a, &new_b)
                    }
                    None => Ok(()),
                }
            }
        }
    }

    /// Execute [`WriteInB`] operation.
    ///
    /// Writes an item to storage B from source in storage A.
    #[allow(clippy::too_many_lines)]
    async fn execute_write_b(
        &self,
        data: WriteInB,
        storage_a: &dyn Storage,
        storage_b: &dyn Storage,
        status: &StatusDatabase,
    ) -> Result<(), StatusError> {
        debug!(
            "Writing item to B from {}",
            data.source_a.state.version.href
        );

        let item_data = match &data.source_a.data {
            Some(d) => Cow::Borrowed(d),
            None => match storage_a.get_item(&data.source_a.state.version.href).await {
                Ok((item, _etag)) => Cow::Owned(item),
                Err(e) => {
                    (self.on_error)(SyncError::new(
                        Operation::Item(data.clone().into()),
                        ExecutionError::Storage(e),
                    ));
                    return Ok(());
                }
            },
        };

        let new_a = data.source_a.to_item_ver();
        match &data.mode {
            WriteMode::CreateNew { collection } => match data.mapping_uid.clone().resolve().await {
                Ok(mapping_uid) => {
                    match self
                        .create_item(
                            storage_b,
                            collection,
                            &item_data,
                            Operation::Item(data.clone().into()),
                        )
                        .await
                    {
                        Some(new_b) => status.insert_item(
                            mapping_uid,
                            &item_data.ident(),
                            &item_data.hash(),
                            &new_a,
                            &new_b,
                        ),
                        None => Ok(()),
                    }
                }
                Err(err) => {
                    (self.on_error)(SyncError::new(
                        Operation::Item(data.clone().into()),
                        err.into(),
                    ));
                    Ok(())
                }
            },
            WriteMode::CreateRefresh { collection, old } => {
                match self
                    .create_item(
                        storage_b,
                        collection,
                        &item_data,
                        Operation::Item(data.clone().into()),
                    )
                    .await
                {
                    Some(new_b) => {
                        status.update_item(&item_data.hash(), &old.a, &old.b, &new_a, &new_b)
                    }
                    None => Ok(()),
                }
            }
            WriteMode::UpdateNew { target } => match data.mapping_uid.clone().resolve().await {
                Ok(mapping_uid) => {
                    match self
                        .update_item(
                            storage_b,
                            &target.href,
                            &target.etag,
                            &item_data,
                            Operation::Item(data.clone().into()),
                        )
                        .await
                    {
                        Some(etag) => status.insert_item(
                            mapping_uid,
                            &item_data.ident(),
                            &item_data.hash(),
                            &new_a,
                            &ItemVersion::new(target.href.clone(), etag),
                        ),
                        None => Ok(()),
                    }
                }
                Err(err) => {
                    (self.on_error)(SyncError::new(
                        Operation::Item(data.clone().into()),
                        err.into(),
                    ));
                    Ok(())
                }
            },
            WriteMode::UpdateExisting { old } => {
                match self
                    .update_item(
                        storage_b,
                        &old.b.href,
                        &old.b.etag,
                        &item_data,
                        Operation::Item(data.clone().into()),
                    )
                    .await
                {
                    Some(etag) => {
                        let new_b = ItemVersion::new(old.b.href.clone(), etag);
                        status.update_item(&item_data.hash(), &old.a, &old.b, &new_a, &new_b)
                    }
                    None => Ok(()),
                }
            }
            WriteMode::UpdateForce { target, old } => {
                match self
                    .update_item(
                        storage_b,
                        &target.href,
                        &target.etag,
                        &item_data,
                        Operation::Item(data.clone().into()),
                    )
                    .await
                {
                    Some(etag) => {
                        let new_b = ItemVersion::new(target.href.clone(), etag);
                        status.update_item(&item_data.hash(), &old.a, &old.b, &new_a, &new_b)
                    }
                    None => Ok(()),
                }
            }
        }
    }

    /// Execute [`DeleteA`] operation.
    async fn execute_delete_a(
        &self,
        data: DeleteA,
        storage_a: &dyn Storage,
        status: &StatusDatabase,
    ) -> Result<(), StatusError> {
        debug!("Deleting from A: {}", data.target_a.href);

        match storage_a
            .delete_item(&data.target_a.href, &data.target_a.etag)
            .await
        {
            Ok(()) => {
                let mapping_uid = match data.mapping_uid.clone().resolve().await {
                    Ok(uid) => uid,
                    Err(err) => {
                        (self.on_error)(SyncError::new(Operation::Item(data.into()), err.into()));
                        return Ok(());
                    }
                };
                status.delete_item(mapping_uid, &data.uid)
            }
            Err(err) => {
                (self.on_error)(SyncError::new(
                    Operation::Item(data.into()),
                    ExecutionError::Storage(err),
                ));
                Ok(())
            }
        }
    }

    /// Execute [`DeleteB`] operation.
    async fn execute_delete_b(
        &self,
        data: DeleteB,
        storage_b: &dyn Storage,
        status: &StatusDatabase,
    ) -> Result<(), StatusError> {
        debug!("Deleting from B: {}", data.target_b.href);

        match storage_b
            .delete_item(&data.target_b.href, &data.target_b.etag)
            .await
        {
            Ok(()) => {
                let mapping_uid = match data.mapping_uid.clone().resolve().await {
                    Ok(uid) => uid,
                    Err(err) => {
                        (self.on_error)(SyncError::new(Operation::Item(data.into()), err.into()));
                        return Ok(());
                    }
                };
                status.delete_item(mapping_uid, &data.uid)
            }
            Err(err) => {
                (self.on_error)(SyncError::new(
                    Operation::Item(data.into()),
                    ExecutionError::Storage(err),
                ));
                Ok(())
            }
        }
    }
}

/// Error during execution of a synchronisation plan. See [`SyncError`].
#[derive(thiserror::Error, Debug)]
pub enum ExecutionError {
    #[error(transparent)]
    Storage(#[from] crate::Error),
    #[error("created collection {1} on side {0} does not have the expected id, it has: {2:?}")]
    IdMismatch(Side, Href, Option<CollectionId>),
    #[error("planning error: {0}")]
    Planning(#[from] PlanError),
    #[error("dependant collection task failed")]
    DependantFailed(#[from] CompletionDroppedError),
    #[error("resource is in conflict")]
    Conflict,
}

/// Result type for executor operations.
///
/// The nested Result structure represents two distinct error layers:
///
/// - `Err(_)` reflects a fatal error interacting with the status database.
/// - `Ok(Err(_))` reflects a non-fatal error executing an operation.
pub type ExecutionResult = Result<Result<(), ExecutionError>, StatusError>;

async fn delete_collection(
    href: &Href,
    status: &StatusDatabase,
    storage: &dyn Storage,
    mapping_uid: MappingUid,
) -> ExecutionResult {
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
                collection.clone(),
                created_id.cloned(),
            ));
        }
    }
    Ok(())
}
