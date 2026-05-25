// Copyright 2025-2026 Hugo Osvaldo Barrera
//
// SPDX-License-Identifier: EUPL-1.2

use std::time::Duration;

use futures_util::future::BoxFuture;
use log::debug;
use tokio::{
    sync::{
        broadcast,
        mpsc::{self},
    },
    time::Interval,
};

use crate::{
    Result,
    watch::{Event, StorageMonitor},
};

use super::VdirStorage;

/// Monitor for a [`VdirStorage`] instance.
///
/// # Quirks
///
/// Due to limitations of the underlying platform-specific interfaces, it's possible that some
/// events are missed. When this happens, an [`Event::General`] is returned.
pub struct VdirMonitor {
    receiver: mpsc::Receiver<Event>,
}

impl VdirMonitor {
    /// Create a new monitor for `storage`.
    ///
    /// # Errors
    ///
    /// If an error occurs setting up the underlying filesystem watcher.
    pub fn new(storage: &VdirStorage, interval: Duration) -> Result<VdirMonitor> {
        let (sender, receiver) = mpsc::channel(1);
        let (shutdown_tx, shutdown_rx) = broadcast::channel::<()>(1);

        #[cfg(target_os = "linux")]
        {
            use crate::vdir::linux::{init_inotify, run_inotify_task};

            let inotify_sender = sender.clone();
            let path = storage.path.clone();
            let extension = storage.extension.clone();
            let inotify_watcher = init_inotify(&path)?;
            let shutdown_tx = shutdown_tx.clone();
            tokio::spawn(async move {
                run_inotify_task(
                    inotify_sender,
                    path,
                    extension,
                    inotify_watcher,
                    shutdown_tx,
                )
                .await;
            });
        }

        // TODO: kqueue (or other platform-specific) backend here.

        let mut timer = tokio::time::interval(interval);
        timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        tokio::spawn(async move {
            run_interval_task(timer, sender, shutdown_rx).await;
        });

        Ok(VdirMonitor { receiver })
    }
}

async fn run_interval_task(
    mut timer: Interval,
    sender: mpsc::Sender<Event>,
    mut shutdown_rx: broadcast::Receiver<()>,
) {
    loop {
        tokio::select! {
            _ = shutdown_rx.recv() => {
                debug!("Shutdown signal received: interval ticker stopping.");
                break;
            }
            _ = timer.tick() => {
                if sender.send(Event::General).await.is_err() {
                    debug!("Receiver dropped: interval ticker stopping.");
                    break;
                }
            }
        }
    }
}

impl StorageMonitor for VdirMonitor {
    fn next_event(&mut self) -> BoxFuture<'_, Option<Event>> {
        Box::pin(async { self.receiver.recv().await })
    }
}
