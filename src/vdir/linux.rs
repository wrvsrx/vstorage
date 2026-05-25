// Copyright 2025-2026 Hugo Osvaldo Barrera
//
// SPDX-License-Identifier: EUPL-1.2

use camino::{Utf8Path, Utf8PathBuf};
use futures_util::{FutureExt as _, StreamExt as _};
use inotify::{EventMask, EventStream, Inotify, WatchMask};
use log::{error, info, warn};
use std::{collections::HashMap, fs::read_dir, time::Duration};
use tokio::{
    sync::{broadcast, mpsc},
    time::sleep,
};

use crate::{
    ErrorKind, Result,
    watch::{Event, EventKind, SpecificEvent},
};

pub(super) struct Watcher {
    events: EventStream<Vec<u8>>,
    // Mapping to determine the corresponding directory for each event.
    // Keep them as string since they need to be converted before storing them and after each read.
    watched_collections: HashMap<i32, String>,
}

pub(super) fn init_inotify(path: &Utf8Path) -> Result<Watcher> {
    let inotify = Inotify::init().map_err(|err| ErrorKind::Io.error(err))?;
    let mut watched_collections = HashMap::new();

    // Watch the storage root for collection-level changes
    inotify
        .watches()
        .add(path, WatchMask::CREATE | WatchMask::DELETE)
        .map_err(|err| ErrorKind::Io.error(err))?;

    // FIXME: blocking I/O.

    // Discover and watch all existing collection subdirectories
    let entries = match read_dir(path) {
        Ok(entries) => entries,
        Err(e) => return Err(ErrorKind::Io.error(e)),
    };

    for entry in entries.flatten() {
        let metadata = match entry.metadata() {
            Ok(metadata) => metadata,
            Err(e) => return Err(ErrorKind::Io.error(e)),
        };

        if metadata.is_dir() {
            match entry.file_name().into_string() {
                Ok(file_name) => {
                    if file_name.starts_with('.') {
                        continue;
                    }
                    let collection_path = path.join(&file_name);
                    match inotify.watches().add(
                        &collection_path,
                        WatchMask::MODIFY
                            | WatchMask::CREATE
                            | WatchMask::DELETE
                            | WatchMask::CLOSE_WRITE
                            | WatchMask::MOVE,
                    ) {
                        Ok(wd) => {
                            info!("Watching collection: {file_name}");
                            watched_collections.insert(wd.get_watch_descriptor_id(), file_name);
                        }
                        Err(err) => {
                            warn!("Failed to watch collection {file_name}: {err}");
                        }
                    }
                }
                Err(e) => warn!(
                    "Ignoring directory inside storage with non-UTF8 name: {}.",
                    e.to_string_lossy()
                ),
            }
        }
    }

    let buf = vec![0u8; 4096]; // XXX: Review the size of this buffer.
    let events = inotify
        .into_event_stream(buf)
        .map_err(|err| ErrorKind::Io.error(err))?;
    Ok(Watcher {
        events,
        watched_collections,
    })
}

pub(super) async fn run_inotify_task(
    sender: mpsc::Sender<Event>,
    path: Utf8PathBuf,
    extension: String,
    mut watcher: Watcher,
    shutdown_tx: broadcast::Sender<()>,
) {
    loop {
        let inotify_event = match watcher.events.next().await {
            Some(Ok(event)) => event,
            Some(Err(err)) => {
                error!("Error reading from inotify: {err}");
                // Dropping the old instance will close it properly.
                match init_inotify(&path) {
                    Ok(w) => {
                        info!("Re-initialised inotify listener");
                        watcher = w;
                    }
                    Err(err) => {
                        // Consider back-off, but, realistically: when does this even happen?
                        error!("Could not re-initialise inotify: {err}");
                        sleep(Duration::from_secs(2)).await; // XXX: Magic number.
                        continue;
                    }
                }
                if sender.send(Event::General).await.is_err() {
                    return;
                }
                continue;
            }
            None => {
                // End of stream; should not happen.
                error!("Unexpected end of inotify stream.");
                sleep(Duration::from_secs(2)).await; // XXX: Magic number.
                continue;
            }
        };

        if inotify_event.mask.contains(EventMask::Q_OVERFLOW) {
            // Drain the queue to discard stale events.
            while let Some(Ok(_)) = watcher.events.next().now_or_never().flatten() {}
            if sender.send(Event::General).await.is_err() {
                return;
            }
            continue;
        }

        let Some(name) = inotify_event.name else {
            // Event without a name is for watched directory itself.
            if inotify_event.mask.contains(EventMask::DELETE_SELF) {
                warn!("Storage directory was deleted; inotify watcher bailing.");
                let _ = shutdown_tx.send(());
                return;
            }

            continue;
        };

        let name_str = match name.into_string() {
            Ok(s) => s,
            Err(os) => {
                error!(
                    "Ignoring event for file with non-UTF8 name: {}.",
                    os.to_string_lossy()
                );
                continue;
            }
        };

        let wd_id = inotify_event.wd.get_watch_descriptor_id();

        if let Some(collection_name) = watcher.watched_collections.get(&wd_id) {
            // Event in a collection subdirectory. This is an item event
            if !name_str.ends_with(&format!(".{extension}")) {
                continue; // Irrelevant file
            }
            let href = format!("{collection_name}/{name_str}");
            let event = if inotify_event.mask.contains(EventMask::DELETE) {
                Event::Specific(SpecificEvent {
                    href,
                    kind: EventKind::Delete,
                })
            } else {
                Event::Specific(SpecificEvent {
                    href,
                    kind: EventKind::Change,
                })
            };
            if sender.send(event).await.is_err() {
                return;
            }
        } else {
            // Event at storage root. New/deleted collection?
            if sender.send(Event::General).await.is_err() {
                return;
            }
        }
    }
}

#[cfg(test)]
mod test {
    use std::{sync::Arc, time::Duration};

    use tempfile::tempdir;

    use crate::{
        base::Storage,
        vdir::{ItemKind, VdirStorage},
        watch::Event,
    };

    #[tokio::test]
    async fn inotify_after_deletion() {
        let path_a = tempdir().unwrap();

        std::fs::create_dir(path_a.path().join("one")).unwrap();
        let storage_a = VdirStorage::builder(path_a.path().to_path_buf().try_into().unwrap())
            .unwrap()
            .build(ItemKind::Calendar);
        let storage_a: Arc<dyn Storage> = Arc::new(storage_a);

        // Interval is high enough that we shouldn't reach it
        let mut monitor = storage_a.monitor(Duration::from_secs(5)).await.unwrap();

        // Initial general event.
        assert_eq!(Event::General, monitor.next_event().await.unwrap());

        drop(path_a); // Removes directory;
        // Event for the directory deletion.
        let _ = tokio::time::timeout(Duration::from_secs(1), monitor.next_event()).await;

        // No more events should arrive after the first one.
        let next = tokio::time::timeout(Duration::from_secs(1), monitor.next_event()).await;
        assert!(next.is_err(), "Expected timeout, got event");
    }
}
