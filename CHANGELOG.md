# Changelog

## v0.10.0

- Allow configuring service discovery via
  `CalDavStorageBuilder::with_discovery` and
  `CardDavStorageBuilder::with_discovery`.
- `CalDavStorage::builder` and `CardDavStorage::builder` now take a
  `WebCalClient` as input reducing ambiguity with regards to who controls
  discovery.

## v0.9.0

- `Storage::monitor` no longer takes an `interval`; the ticker-based fallback
  has been removed entirely. Monitors will only emit events for real changes.
- A monitor can now return `None` when it can no longer provide change events.
  This typically implies a fatal issue (e.g.: the underlying storage was
  deleted).

## v0.8.1

- Fix migration execution for existing databases and improve error reporting.

## v0.8.0

- Remove `Executor::execute_stream` in favour of `Executor::execute_operation`.
  Consumers are now responsible for driving the execution loop, simplifying
  usage. Previously an `on_error` callback was used for non-fatal errors. Now
  consumers will obtain these as the return value of `execute_operation`,
  resulting in a more "normal" API.
- Remove superfluous data from events split from WebCal remotes.
- Many other small changes, tweaks and performance improvements.

## v0.7.0

- Implement `std::fmt::Display` for `Property`, and condense output of the same
  trait for `Operation` types.
- The `Property` type has been flattened into a single simpler type and been
  moved to the `vstorage::property` module.
- Retain filenames when syncing between WebDAV and Vdir.
- Allow using closures for `Executor::on_error`.
- Prevent races when calculating metadata for atomic files.

## v0.6.0

- Implement experimental incremental updates for JMAP, and scaffold for
  implementing this for other storages.
- Require libdav 0.10.2, fixes issues creating and updating WebDAV items.

## v0.5.1

- Trim whitespace (including newlines) when reading vdir properties.

## v0.5.0

- Implement one way sync mode, enabled via `StoragePair::with_mode`.

## v0.4.0

- **BREAKING**: Fully normalise items when hashing for comparison. Treat fields
  or properties which are out of order as the same. Normalise property names to
  uppercase for comparing. This results in different hashes. This may produce
  more false positives for conflicts on the first run after an upgrade,
  especially for the WebCal storage.
- **BREAKING**: Switch to a streaming API for operations. See:
  <https://whynothugo.nl/journal/2025/11/27/status-update-2025-11/>
- Fix Linux Vdir watcher always forcing a full re-scan.
- Fix Linux Vdir watcher not immediately picking up changes for items.

## v0.3.0

- Use builder pattern for contracting Storage instances. This allows adding new
  optional construction parameter in future without having to introduce
  backwards incompatible API changes.
- Fix caching bug in JMAP which could lead to ignoring state transitions.
- Enable JMAP by default.
- Re-export the `libdav` and `libjmap` modules. Using these re-exports is
  recommended in order to track compatible dependency versions.

## v0.2.2

- Update dependencies.

## v0.2.1

- Fix wrong `Content-Type` header when updating contacts via CardDAV.

## v0.2.0

- Improve handling of failed preconditions.
- Update to libdav v0.9.5.
- Allow using second-last segment as CollectionId.
- Implement experimental JMAP storage.
