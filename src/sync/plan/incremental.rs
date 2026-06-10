// Copyright 2026 Hugo Osvaldo Barrera
//
// SPDX-License-Identifier: EUPL-1.2

//! Incremental plan generation from change events.

use std::{pin::Pin, sync::Arc, task::Context, task::Poll};

use futures_util::Stream;
use log::warn;
use tokio::sync::mpsc;

use crate::{
    Href,
    sync::{
        Side,
        declare::StoragePair,
        mapping::ResolvedMapping,
        operation::Operation,
        plan::{
            Plan, PlanError,
            collection::{GenerateError, generate_collection_operations},
            create_mappings_for_pair,
        },
        status::StatusDatabase,
    },
    watch::Event,
};

/// Stream generating synchronisation operations from a set of change events.
///
/// Processes only collections affected by the provided events, and does not check collections which
/// are known to be in sync.
pub struct IncrementalPlan(mpsc::Receiver<Result<Operation, PlanError>>);

impl IncrementalPlan {
    /// Create new incremental plan from a set of events.
    ///
    /// # Errors
    ///
    /// Returns an error if collection discovery or mapping resolution fails.
    pub async fn new(
        pair: StoragePair,
        status: Option<Arc<StatusDatabase>>,
        events: impl IntoIterator<Item = Event>,
        side: Side,
    ) -> Result<IncrementalPlan, PlanError> {
        let mappings = create_mappings_for_pair(&pair).await?;
        let mut affected = Vec::new();
        let mut has_storage_event = false;

        for event in events {
            match event {
                Event::Storage => {
                    has_storage_event = true;
                    break;
                }
                // FIXME: when a property changes, perform a more focused sync.
                Event::Collection(col, _) | Event::Item(col, ..) | Event::Property(col, ..) => {
                    if let Some(mapping) = find_mapping(&mappings, side, &col) {
                        push_affected(&mut affected, mapping);
                    } else {
                        warn!("Event for unknown collection; falling back to full sync.");
                        has_storage_event = true;
                        break;
                    }
                }
            }
        }

        if has_storage_event {
            let rx = Plan::receiver(pair, status, mappings)?;
            return Ok(IncrementalPlan(rx));
        }

        let (tx, rx) = mpsc::channel(4);
        tokio::spawn(run_generator(tx, pair, status, affected));

        Ok(IncrementalPlan(rx))
    }
}

/// Find the mapping with the given href.
fn find_mapping<'a>(
    mappings: &'a [Arc<ResolvedMapping>],
    side: Side,
    href: &Href,
) -> Option<&'a Arc<ResolvedMapping>> {
    mappings.iter().find(|m| m.for_side(side).href() == href)
}

/// Register another affected mapping, avoiding duplicates.
fn push_affected(affected: &mut Vec<Arc<ResolvedMapping>>, mapping: &Arc<ResolvedMapping>) {
    // Hint: StoragePair cannot have overlapping mappings.
    if !affected
        .iter()
        .any(|m| m.a().href() == mapping.a().href() || m.b().href() == mapping.b().href())
    {
        affected.push(mapping.clone());
    }
}

/// Background task for [`IncrementalPlan`].
async fn run_generator(
    tx: mpsc::Sender<Result<Operation, PlanError>>,
    pair: StoragePair,
    status: Option<Arc<StatusDatabase>>,
    mappings: Vec<Arc<ResolvedMapping>>,
) {
    for mapping in mappings {
        match generate_collection_operations(&tx, &pair, mapping, status.as_deref()).await {
            Ok(()) => {}
            Err(GenerateError::Plan(e)) => {
                if tx.send(Err(e)).await.is_err() {
                    return;
                }
            }
            Err(GenerateError::ChannelClosed) => return,
        }
    }
}

impl Stream for IncrementalPlan {
    type Item = Result<Operation, PlanError>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.0.poll_recv(cx)
    }
}
