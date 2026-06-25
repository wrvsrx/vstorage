// Copyright 2023-2025 Hugo Osvaldo Barrera
//
// SPDX-License-Identifier: EUPL-1.2

//! A [`CardDavStorage`] is a single carddav repository, as specified in rfc6352.

use std::path::Path;

use async_trait::async_trait;
use http::{StatusCode, Uri};
use libdav::{
    CardDavClient, HttpClient,
    carddav::{
        CreateAddressBook, FindAddressBookHomeSet, FindAddressBooks, GetAddressBookResources,
        service_for_url,
    },
    dav::{
        CheckSupport, Delete, GetProperties, GetProperty, ListResources, PutResource, SetProperty,
        WebDavError, mime_types,
    },
};

use crate::{
    CollectionId, Error, ErrorKind, Etag, Href, ItemKind, Result,
    base::{
        Collection, CreateItemOptions, FetchedItem, FetchedProperty, Item, ItemVersion, Storage,
    },
    dav::{
        self, DiscoveryMode, collection_href_for_item, collection_id_for_href, name_for_creation,
        parse_list_items, path_for_collection_in_home_set,
    },
    disco::{DiscoveredCollection, Discovery},
    property::Property,
};

pub use crate::dav::CollectionIdSegment;

/// Builder for [`CardDavStorage`].
pub struct CardDavStorageBuilder<C: HttpClient> {
    client: CardDavClient<C>,
    collection_id_segment: CollectionIdSegment,
    discovery_mode: DiscoveryMode,
}

impl<C: HttpClient> CardDavStorageBuilder<C> {
    /// Set the collection ID segment strategy.
    ///
    /// Specifies which segment of a collection's URL path should be used as the collection id.
    #[must_use]
    pub fn with_collection_id_segment(mut self, segment: CollectionIdSegment) -> Self {
        self.collection_id_segment = segment;
        self
    }

    /// Set the discovery mode.
    #[must_use]
    pub fn with_discovery(mut self, mode: DiscoveryMode) -> Self {
        self.discovery_mode = mode;
        self
    }

    /// Build the storage instance.
    ///
    /// Performs discovery operations to find the principal and address book home set.
    ///
    /// # Errors
    ///
    /// If there are errors discovering the CardDAV server.
    pub async fn build(self) -> Result<CardDavStorage<C>> {
        let client = match self.discovery_mode {
            DiscoveryMode::Full => {
                CardDavClient::bootstrap_via_service_discovery(self.client.webdav_client)
                    .await
                    .map_err(|e| ErrorKind::Io.error(e))?
            }
            DiscoveryMode::Context => {
                let base_url = self.client.base_url();
                let service =
                    service_for_url(base_url).map_err(|e| ErrorKind::InvalidInput.error(e))?;
                let host = base_url
                    .host()
                    .ok_or_else(|| ErrorKind::InvalidInput.error("url must have a host"))?
                    .to_string();
                let port = base_url.port_u16().unwrap_or(service.default_port());

                let mut webdav = self.client.webdav_client;
                webdav.base_url = webdav
                    .find_context_path(service, &host, port)
                    .await
                    .map_err(|e| ErrorKind::Io.error(e))?
                    .ok_or_else(|| {
                        ErrorKind::Unavailable.error("no usable URL found for service")
                    })?;
                CardDavClient::new(webdav)
            }
            DiscoveryMode::Principal | DiscoveryMode::HomeSet | DiscoveryMode::Collections => {
                self.client
            }
        };

        let principal_path = match self.discovery_mode {
            DiscoveryMode::Full | DiscoveryMode::Context | DiscoveryMode::Principal => Some(
                client
                    .find_current_user_principal()
                    .await
                    .map_err(|e| ErrorKind::Io.error(e))?
                    .ok_or_else(|| ErrorKind::Unavailable.error("no user principal found"))?
                    .path()
                    .to_string(),
            ),
            DiscoveryMode::HomeSet => Some(client.base_url().path().to_string()),
            DiscoveryMode::Collections => None,
        };

        let address_book_home_set = match principal_path {
            Some(principal_path) => {
                client
                    .request(FindAddressBookHomeSet::new(&principal_path))
                    .await
                    .map_err(|e| ErrorKind::Io.error(e))?
                    .home_sets
            }
            None => vec![client.base_url().clone()],
        };

        Ok(CardDavStorage {
            client,
            address_book_home_set,
            address_book_id_segment: self.collection_id_segment,
        })
    }
}

impl<C: HttpClient> CardDavStorage<C> {
    /// Create a new builder for this storage type.
    #[must_use]
    pub fn builder(client: CardDavClient<C>) -> CardDavStorageBuilder<C> {
        CardDavStorageBuilder {
            client,
            collection_id_segment: CollectionIdSegment::default(),
            discovery_mode: DiscoveryMode::default(),
        }
    }
}

/// A storage backed by a carddav server.
///
/// A single storage represents a single server with a specific set of credentials.
pub struct CardDavStorage<C: HttpClient> {
    client: CardDavClient<C>,
    address_book_home_set: Vec<Uri>,
    address_book_id_segment: CollectionIdSegment,
}

#[async_trait]
impl<C: HttpClient> Storage for CardDavStorage<C> {
    fn item_kind(&self) -> ItemKind {
        ItemKind::AddressBook
    }

    async fn check(&self) -> Result<()> {
        self.client
            .request(CheckSupport::carddav(&self.client.base_url))
            .await
            .map_err(|e| ErrorKind::Uncategorised.error(e))
    }

    /// Finds existing collections for this storage.
    ///
    /// Will only return collections stored under the principal's home set. In most common
    /// scenarios, this implies that only collections owned by the current user are found and not
    /// other collections.
    ///
    /// Collections outside the principal's home set can be referenced by using an absolute path.
    async fn discover_collections(&self) -> Result<Discovery> {
        let mut collections = Vec::new();
        for home in &self.address_book_home_set {
            let mut response = self
                .client
                .request(FindAddressBooks::new(home.path()))
                .await
                .map_err(|e| ErrorKind::Io.error(e))?;
            collections.append(&mut response.addressbooks);
        }

        collections
            .into_iter()
            .map(|collection| {
                collection_id_for_href(&collection.href, self.address_book_id_segment)
                    .map_err(|e| ErrorKind::InvalidData.error(e))
                    .map(|id| DiscoveredCollection::new(collection.href, id))
            })
            .collect::<Result<Vec<_>>>()
            .map(Discovery::try_from)?
            .map_err(|e| ErrorKind::InvalidData.error(e))
    }

    async fn create_collection(&self, href: &str) -> Result<Collection> {
        self.client
            .request(CreateAddressBook::new(href))
            .await
            .map_err(|e| ErrorKind::Uncategorised.error(e))?;
        Ok(Collection::new(href.to_string()))
    }

    /// Deletes a carddav collection.
    ///
    /// Performs multiple network calls to ensure that the collection is empty. If the
    /// server supports `Etag` (it MUST as per the spec), this method guarantees that the
    /// collection is empty when deleting it.
    ///
    /// If the server does not support Etags on collections, possible race conditions
    /// could occur and if address book components are added to the collection at the same
    /// time, they may be deleted.
    async fn delete_collection(&self, href: &str) -> Result<()> {
        let mut results = self
            .client
            .request(GetAddressBookResources::new(href).with_hrefs([href]))
            .await
            .map_err(|e| ErrorKind::Uncategorised.error(e))?
            .resources;

        // We requested the collection only; only that should be returned.
        if results.len() > 1 {
            return Err(ErrorKind::InvalidData.into());
        }

        let item = results
            .pop()
            .ok_or_else(|| Error::from(ErrorKind::InvalidData))?;

        if item.href != href {
            return Err(ErrorKind::InvalidData
                .error(format!("Requested href: {}, got: {}", href, item.href)));
        }

        let etag = item
            .content
            .map_err(|e| ErrorKind::Uncategorised.error(format!("Got status code: {e}")))?
            .etag;
        // TODO: specific error kind type for MissingEtag?

        // TODO: if no etag -> use force deletion (and warn)

        // TODO: verify that the collection is actually an address book collection?
        // This could be done by using discover above.
        let items = self.list_items(href).await?;
        if !items.is_empty() {
            return Err(ErrorKind::CollectionNotEmpty.into());
        }

        self.client
            .request(Delete::new(href).with_etag(&etag))
            .await
            .map_err(|e| ErrorKind::Uncategorised.error(e))?;
        Ok(())
    }

    async fn list_items(&self, collection_href: &str) -> Result<Vec<ItemVersion>> {
        let response = self
            .client
            .request(ListResources::new(collection_href))
            .await?
            .resources;
        parse_list_items(response)
    }

    async fn get_item(&self, href: &str) -> Result<(Item, Etag)> {
        let collection_href = collection_href_for_item(href)?;
        let mut results = self
            .client
            .request(GetAddressBookResources::new(collection_href).with_hrefs([href]))
            .await
            .map_err(|e| ErrorKind::Uncategorised.error(e))?
            .resources;

        if results.len() != 1 {
            return Err(ErrorKind::InvalidData.into());
        }

        let item = results.pop().expect("results has exactly one item");
        if item.href != href {
            return Err(ErrorKind::Uncategorised
                .error(format!("Requested href: {}, got: {}", href, item.href)));
        }

        let content = item
            .content
            .map_err(|e| ErrorKind::Uncategorised.error(format!("Got status code: {e}")))?;

        Ok((Item::from(content.data), content.etag.into()))
    }

    async fn get_many_items(&self, hrefs: Vec<Href>) -> Result<Vec<FetchedItem>> {
        // TODO: use generics for CalDavClient+CardDavClient and make this method generic too.
        let Some(first_href) = hrefs.first() else {
            return Ok(Vec::new());
        };
        let collection_href = collection_href_for_item(first_href)?.to_owned();
        self.client
            .request(GetAddressBookResources::new(&collection_href).with_hrefs(hrefs))
            .await
            .map_err(|e| ErrorKind::Uncategorised.error(e))?
            .resources
            .into_iter()
            .filter_map(|resource| match resource.content {
                Ok(content) => Some(Ok(FetchedItem {
                    href: resource.href,
                    item: Item::from(content.data),
                    etag: content.etag.into(),
                })),
                Err(StatusCode::NOT_FOUND) => None,
                Err(e) => Some(Err(
                    ErrorKind::Io.error(format!("Got status code {} for {}", e, resource.href))
                )),
            })
            .collect()
    }

    async fn get_all_items(&self, collection_href: &str) -> Result<Vec<FetchedItem>> {
        let list = self.list_items(collection_href).await?;
        let hrefs = list.into_iter().map(|i| i.href).collect::<Vec<_>>();
        self.get_many_items(hrefs).await
    }

    async fn create_item(
        &self,
        collection_href: &str,
        item: &Item,
        opts: CreateItemOptions,
    ) -> Result<ItemVersion> {
        let mut href = name_for_creation(collection_href, item, opts);
        if !Path::new(&href)
            .extension()
            .is_some_and(|ext| ext.eq_ignore_ascii_case("vcf"))
        {
            href.push_str(".vcf");
        }

        let response = self
            .client
            .request(PutResource::new(&href).create(item.as_str(), mime_types::ADDRESSBOOK))
            .await
            .map_err(|e| match e {
                WebDavError::PreconditionFailed(p) => ErrorKind::Exists.error(p),
                other => Error::from(other),
            })?;
        let etag = match response.etag {
            Some(e) => e,
            // TODO: we should only perform a HEAD request here; we don't need actual data.
            None => self.get_item(&href).await?.1.to_string(),
        };
        Ok(ItemVersion::new(href, Etag::from(etag)))
    }

    async fn update_item(&self, href: &str, etag: &Etag, item: &Item) -> Result<Etag> {
        // TODO: check that href is a sub-path of collection_href
        let response = self
            .client
            .request(PutResource::new(href).update(
                item.as_str(),
                mime_types::ADDRESSBOOK,
                etag.as_str(),
            ))
            .await?;
        if let Some(etag) = response.etag {
            return Ok(Etag::from(etag));
        }
        let (new_item, etag) = self.get_item(href).await?;
        if new_item.hash() == item.hash() {
            return Ok(etag);
        }
        return Err(ErrorKind::Io.error("Item was overwritten replaced before reading Etag"));
    }

    async fn set_property(&self, href: &str, prop: Property, value: &str) -> Result<()> {
        let propname = dav::dav_propname(prop, self.item_kind())?;
        self.client
            .request(SetProperty::new(href, propname, Some(value)))
            .await
            .map(|_| ())
            .map_err(Error::from)
    }

    async fn unset_property(&self, href: &str, prop: Property) -> Result<()> {
        let propname = dav::dav_propname(prop, self.item_kind())?;
        self.client
            .request(SetProperty::new(href, propname, None))
            .await
            .map(|_| ())
            .map_err(Error::from)
    }

    /// Read metadata from a collection.
    ///
    /// Metadata is fetched using the `PROPFIND` method under the hood. Some servers may not
    /// support some properties.
    ///
    /// # Errors
    ///
    /// If the underlying HTTP connection fails or if the server returns invalid data.
    async fn get_property(&self, href: &str, prop: Property) -> Result<Option<String>> {
        let propname = dav::dav_propname(prop, self.item_kind())?;
        self.client
            .request(GetProperty::new(href, propname))
            .await
            .map(|r| r.value)
            .map_err(Error::from)
    }

    async fn delete_item(&self, href: &str, etag: &Etag) -> Result<()> {
        // TODO: check that href is a sub-path of this storage?
        self.client
            .request(Delete::new(href).with_etag(etag.as_str()))
            .await?;

        Ok(())
    }

    /// # Errors
    ///
    /// Returns [`ErrorKind::PreconditionFailed`] if a home set was not found in the carddav
    /// server.
    fn href_for_collection_id(&self, id: &CollectionId) -> Result<Href> {
        if let Some(home_set) = &self.address_book_home_set.first() {
            Ok(path_for_collection_in_home_set(home_set, id.as_ref()))
        } else {
            Err(ErrorKind::PreconditionFailed
                .error("address book home set not found in carddav server"))
        }
    }

    async fn list_properties(&self, collection_href: &str) -> Result<Vec<FetchedProperty>> {
        let properties = Property::known_properties(self.item_kind());
        let prop_names = properties
            .iter()
            .map(|p| dav::dav_propname(*p, self.item_kind()))
            .collect::<Result<Vec<_>>>()?;
        let result = self
            .client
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
}
