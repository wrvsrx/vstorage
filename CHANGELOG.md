# Changelog

## v0.3.1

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
