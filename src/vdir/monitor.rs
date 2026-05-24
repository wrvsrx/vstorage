// Copyright 2025-2026 Hugo Osvaldo Barrera
//
// SPDX-License-Identifier: EUPL-1.2

use std::time::Duration;

use futures_util::future::BoxFuture;
use log::debug;
use tokio::{
    sync::mpsc::{self, Receiver, channel},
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
    receiver: Receiver<Event>,
}

impl VdirMonitor {
    /// Create a new monitor for `storage`.
    ///
    /// # Errors
    ///
    /// If an error occurs setting up the underlying filesystem watcher.
    pub fn new(storage: &VdirStorage, interval: Duration) -> Result<VdirMonitor> {
        let (sender, receiver) = channel(1);

        #[cfg(target_os = "linux")]
        {
            use crate::vdir::linux::{init_inotify, run_inotify_task};

            let inotify_sender = sender.clone();
            let path = storage.path.clone();
            let extension = storage.extension.clone();
            let inotify_watcher = init_inotify(&path)?;
            tokio::spawn(async move {
                run_inotify_task(inotify_sender, path, extension, inotify_watcher).await;
            });
        }

        // TODO: kqueue (or other platform-specific) backend here.

        let mut timer = tokio::time::interval(interval);
        timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        tokio::spawn(async move {
            run_interval_task(timer, sender).await;
        });

        Ok(VdirMonitor { receiver })
    }
}

async fn run_interval_task(mut timer: Interval, sender: mpsc::Sender<Event>) {
    loop {
        timer.tick().await;
        if sender.send(Event::General).await.is_err() {
            debug!("Interval ticker stopping; sender dropped.");
            break; // receiver dropped
        }
    }
}

impl StorageMonitor for VdirMonitor {
    fn next_event(&mut self) -> BoxFuture<'_, Event> {
        Box::pin(async {
            self.receiver
                .recv()
                .await
                .expect("At least one task (interval) never exits.")
        })
    }
}
