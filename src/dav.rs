// Copyright 2023-2025 Hugo Osvaldo Barrera
//
// SPDX-License-Identifier: EUPL-1.2

//! Common bits and pieces shared between CalDAV and CardDAV

use std::collections::{HashMap, HashSet};

use http::{StatusCode, Uri};
use libdav::{
    HttpClient, PropertyName, ServiceForUrlError,
    dav::{GetProperties, GetProperty, ListedResource, SyncCollection, WebDavClient, WebDavError},
    names,
    sd::{BootstrapError, DiscoverableService},
};
use log::warn;

use crate::{
    CollectionId, CollectionIdError, Error, ErrorKind, ItemKind, Result,
    base::{CollectionChanges, CreateItemOptions, FetchedProperty, Item, ItemVersion},
    property::Property,
};

/// Returns the DAV property name for a given property and item kind.
///
/// # Errors
///
/// Returns [`ErrorKind::InvalidInput`] if the property is not valid for the given item kind.
pub(crate) fn dav_propname(
    property: Property,
    item_kind: ItemKind,
) -> Result<&'static PropertyName<'static, 'static>> {
    match (property, item_kind) {
        (Property::DisplayName, _) => Ok(&names::DISPLAY_NAME),
        (Property::Description, ItemKind::Calendar) => Ok(&names::CALENDAR_DESCRIPTION),
        (Property::Description, ItemKind::AddressBook) => Ok(&names::ADDRESSBOOK_DESCRIPTION),
        (Property::Colour, ItemKind::Calendar) => Ok(&names::CALENDAR_COLOUR),
        (Property::Order, ItemKind::Calendar) => Ok(&names::CALENDAR_ORDER),
        (Property::Colour | Property::Order, ItemKind::AddressBook) => {
            Err(ErrorKind::InvalidInput.error("property not valid for address books"))
        }
    }
}

/// Declares which discovery operations are to be performed for a DAV storage.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub enum DiscoveryMode {
    /// Perform full RFC 6764 discovery (DNS + well-known), then principal, home-set and collection
    /// discovery.
    #[default]
    Full,
    /// URL points to server. Discover context path via the well-known URI, then discover principal,
    /// home-set and collections.
    Context,
    /// URL is context path. Discover principal, home-set and collections.
    Principal,
    /// URL is principal URL. Discover home-set and collections.
    HomeSet,
    /// URL is already a container (home-set or any custom location). Discover collections directly
    /// inside it.
    Collections,
}

/// Which segment of a collection's URL should be used for collection ids.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub enum CollectionIdSegment {
    /// Use the last segment as a collection id.
    #[default]
    Last,
    /// Use the second last segment as a collection id.
    SecondLast,
}

/// Generate a path for a collection expected to have id `id`.
pub(crate) fn path_for_collection_in_home_set(home_set: &Uri, id: &str) -> String {
    // TODO: can be simplified with: https://github.com/hyperium/http/pull/623
    let mut path = match home_set.clone().into_parts().path_and_query {
        Some(ref pq) => pq.path(),
        None => "/",
    }
    .to_owned();

    if let Some(index) = path.find('?') {
        path.truncate(index + 1);
    }

    if !path.ends_with('/') {
        path.push('/');
    }
    path.push_str(id);
    path.push('/');
    path
}

pub(crate) fn collection_href_for_item(item_href: &str) -> Result<&str> {
    let mut parts = item_href.rsplitn(2, '/');
    let _resource = parts.next();
    let collection_href = parts
        .next()
        .ok_or_else(|| Error::from(ErrorKind::InvalidInput))?;
    Ok(collection_href)
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum CollectionIdForHrefError {
    #[error(transparent)]
    CollectionIdError(CollectionIdError),
    #[error("missing path segment in href")]
    MissingSegment,
}

/// Returns the last path component.
#[inline]
pub(crate) fn collection_id_for_href(
    href: &str,
    collection_id_segment: CollectionIdSegment,
) -> Result<CollectionId, CollectionIdForHrefError> {
    let mut rsplit = href
        .trim_matches('/') // Remove any trailing slashes.
        .rsplit('/');
    match collection_id_segment {
        CollectionIdSegment::Last => rsplit
            .next()
            .expect("rsplit always returns at least one item")
            .parse(),
        CollectionIdSegment::SecondLast => rsplit
            .nth(1)
            .ok_or(CollectionIdForHrefError::MissingSegment)?
            .parse(),
    }
    .map_err(CollectionIdForHrefError::CollectionIdError)
}

pub(crate) fn parse_list_items(response: Vec<ListedResource>) -> Result<Vec<ItemVersion>> {
    // TODO: should actually check that href's path matches the requested path.
    match response.as_slice() {
        [one] if one.status == Some(StatusCode::NOT_FOUND) => {
            return Err(ErrorKind::DoesNotExist.into());
        }
        _ => {}
    }

    response
        .into_iter()
        .filter_map(|r| match (r.status, r.etag) {
            (Some(StatusCode::OK) | None, Some(etag)) => Some(Ok(ItemVersion {
                href: r.href,
                etag: etag.into(),
            })),
            (Some(status), _) => {
                warn!("Got status code {status} for item: {}.", r.href);
                None
            }
            (_, None) => Some(Err(ErrorKind::InvalidData.error("missing Etag"))),
        })
        .collect()
}

impl From<BootstrapError> for Error {
    fn from(value: BootstrapError) -> Self {
        // TODO: not implemented
        ErrorKind::Uncategorised.error(value)
    }
}

impl<E: std::fmt::Debug + std::fmt::Display + Send + Sync + 'static>
    From<libdav::dav::WebDavError<E>> for Error
{
    fn from(value: libdav::dav::WebDavError<E>) -> Self {
        match value {
            WebDavError::BadStatusCode(StatusCode::NOT_FOUND) => {
                ErrorKind::DoesNotExist.error(value)
            }
            WebDavError::BadStatusCode(StatusCode::FORBIDDEN) => {
                ErrorKind::AccessDenied.error(value)
            }
            WebDavError::PreconditionFailed(precondition) => {
                ErrorKind::PreconditionFailed.error(precondition)
            }
            err => ErrorKind::Uncategorised.error(err), // TODO
        }
    }
}

pub(crate) fn join_hrefs(collection_href: &str, item_href: &str) -> String {
    if item_href.starts_with('/') {
        return item_href.to_string();
    }

    let mut href = collection_href
        .strip_suffix('/')
        .unwrap_or(collection_href)
        .to_string();
    href.push('/');
    href.push_str(item_href);
    href
}

/// Fetch collection changes using RFC 6578, retrying an expired token as an initial sync.
pub(crate) async fn changed_since<C: HttpClient>(
    client: &WebDavClient<C>,
    collection_href: &str,
    sync_token: Option<&str>,
) -> Result<CollectionChanges> {
    let mut requested_token = sync_token.map(str::to_string);
    let mut changed = HashMap::new();
    let mut deleted = HashSet::new();

    let final_token = loop {
        let response = match client
            .request(SyncCollection::new(
                collection_href,
                requested_token.as_deref(),
            ))
            .await
        {
            Ok(response) => response,
            Err(WebDavError::PreconditionFailed(precondition))
                if *precondition.property_name() == names::VALID_SYNC_TOKEN
                    && requested_token.is_some() =>
            {
                // The token expired, including possibly between two truncated pages. Restart the
                // report from an empty token so the result remains a coherent collection state.
                requested_token = None;
                changed.clear();
                deleted.clear();
                continue;
            }
            Err(WebDavError::BadStatusCode(StatusCode::NOT_FOUND)) => {
                return Err(ErrorKind::DoesNotExist.into());
            }
            Err(WebDavError::BadStatusCode(
                StatusCode::FORBIDDEN
                | StatusCode::METHOD_NOT_ALLOWED
                | StatusCode::NOT_IMPLEMENTED,
            )) => return Err(ErrorKind::Unavailable.into()),
            Err(error) => return Err(error.into()),
        };

        let page_token = if !response.truncated
            && let Some(previous) = requested_token.as_deref()
            && response.changed.is_empty()
            && response.deleted.is_empty()
            && response.sync_token != previous
        {
            // Some Rustical versions return a zero token for an empty change set even though the
            // collection's DAV:sync-token property still contains the current token. Verify this
            // otherwise suspicious transition against the authoritative collection property.
            client
                .request(GetProperty::new(collection_href, &names::SYNC_TOKEN))
                .await
                .ok()
                .and_then(|property| property.value)
                .unwrap_or(response.sync_token.clone())
        } else {
            response.sync_token.clone()
        };

        for resource in response.changed {
            deleted.remove(&resource.href);
            changed.insert(resource.href, resource.etag);
        }
        for href in response.deleted {
            changed.remove(&href);
            deleted.insert(href);
        }

        if response.truncated {
            requested_token = Some(page_token);
        } else {
            break page_token;
        }
    };

    let changed_versions = changed
        .into_iter()
        .map(|(href, etag)| ItemVersion {
            href,
            etag: etag.into(),
        })
        .collect::<Vec<_>>();
    Ok(CollectionChanges {
        new_state: Some(final_token),
        changed: changed_versions
            .iter()
            .map(|version| version.href.clone())
            .collect(),
        changed_versions,
        deleted: deleted.into_iter().collect(),
    })
}

/// Returns false if a resource name has any reserved characters.
///
/// ```txt
/// reserved    = gen-delims / sub-delims
/// gen-delims  = ":" / "/" / "?" / "#" / "[" / "]" / "@"
/// sub-delims  = "!" / "$" / "&" / "'" / "(" / ")"
/// ```
fn is_valid_resource_name(name: &str) -> bool {
    if name.is_empty() || name == ".." {
        return false;
    }
    name.chars().all(|c| {
        !c.is_control()
            && !matches!(
                c,
                ':' | '/' | '?' | '#' | '[' | ']' | '@' | '!' | '$' | '&' | '\'' | '(' | ')'
            )
    })
}

pub(crate) fn name_for_creation(collection: &str, item: &Item, opts: CreateItemOptions) -> String {
    if let Some(name) = opts.resource_name
        && is_valid_resource_name(&name)
    {
        return join_hrefs(collection, &name);
    }
    if let Some(name) = item.uid()
        && is_valid_resource_name(&name)
    {
        return join_hrefs(collection, &name);
    }
    join_hrefs(collection, &item.hash().to_string())
}

pub(crate) async fn discover_context<C: HttpClient>(
    client: &WebDavClient<C>,
    service_for_url: fn(&Uri) -> Result<DiscoverableService, ServiceForUrlError>,
) -> Result<Uri> {
    let base_url = client.base_url();
    let service = service_for_url(base_url).map_err(|e| ErrorKind::InvalidInput.error(e))?;
    let host = base_url
        .host()
        .ok_or_else(|| ErrorKind::InvalidInput.error("url must have a host"))?
        .to_string();
    let port = base_url.port_u16().unwrap_or(service.default_port());

    client
        .find_context_path(service, &host, port)
        .await
        .map_err(|e| ErrorKind::Io.error(e))?
        .ok_or_else(|| ErrorKind::Unavailable.error("no usable URL found for service"))
}

pub(crate) async fn list_properties<C: HttpClient>(
    client: &WebDavClient<C>,
    collection_href: &str,
    item_kind: ItemKind,
) -> Result<Vec<FetchedProperty>> {
    let properties = Property::known_properties(item_kind);
    let prop_names = properties
        .iter()
        .map(|p| dav_propname(*p, item_kind))
        .collect::<Result<Vec<_>>>()?;
    let result = client
        .request(GetProperties::new(collection_href, &prop_names))
        .await?
        .values
        .into_iter()
        .zip(properties)
        .filter_map(|((_, v), p): ((_, _), &Property)| {
            v.map(|value| FetchedProperty {
                property: *p,
                value,
            })
        })
        .collect::<Vec<_>>();

    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_valid_names() {
        assert!(is_valid_resource_name("example"));
        assert!(is_valid_resource_name("example.ics"));
        assert!(is_valid_resource_name("resource-1"));
        assert!(is_valid_resource_name("resource_1"));
        assert!(is_valid_resource_name("contact.vcf"));
        assert!(is_valid_resource_name("doc.pdf"));
        assert!(is_valid_resource_name(".hidden"));
        assert!(is_valid_resource_name("-party.ics"));
        assert!(is_valid_resource_name("my event.ics"));
        assert!(is_valid_resource_name("file\\name")); // TODO: review
        assert!(is_valid_resource_name("file*")); // TODO: review
    }

    #[test]
    fn test_invalid_names() {
        assert!(!is_valid_resource_name(""));
        assert!(!is_valid_resource_name("folder/file.txt"));
        assert!(!is_valid_resource_name("path/../file"));
        assert!(!is_valid_resource_name("path//file"));
        assert!(!is_valid_resource_name("file\tname"));
        assert!(!is_valid_resource_name("file\nname"));
        assert!(!is_valid_resource_name("file?query"));
        assert!(!is_valid_resource_name("file#fragment"));
    }
}
