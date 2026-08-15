//! Store and query status between synchronisations.
use std::{fs::create_dir_all, path::Path};

use log::{debug, error};
use sqlite::{
    BindableWithIndex, Connection, ConnectionThreadSafe, OpenFlags, ParameterIndex, State,
    Statement,
};

use crate::{
    Etag, Href,
    base::{ItemHash, ItemHashError, ItemVersion},
    property::{self, Property},
    sync::Side,
};

// const SCHEMA_VERSION: i64 = 3;

/// Error interacting with status database.
#[derive(thiserror::Error, Debug)]
pub enum StatusError {
    /// Error interacting with sqlite backed.
    #[error("Interacting with sqlite backend: {0}")]
    Sqlite(#[from] sqlite::Error),
    /// An update query did not affect any rows.
    ///
    /// Usually indicates a programming error.
    #[error("UPDATE did no affect any rows")]
    NoUpdate,
    /// Could not create parent directories for the status database.
    #[error("Creating parent directories")]
    ParentDirs(#[source] std::io::Error),
    /// Database returned a hash that is not valid.
    ///
    /// Indicates either data corruption, or a programming error.
    #[error("Status DB contained an invalid hash")]
    InvalidHash(#[from] ItemHashError),
    /// Database returned a property that is not valid.
    #[error("Status DB contained an invalid hash")]
    InvalidProperty(#[from] property::Invalid),
}

/// Error finding stale collection mappings.
#[derive(thiserror::Error, Debug)]
#[error("Finding stale mapping: {0}")]
pub struct FindStaleMappingsError(#[from] sqlite::Error);

/// State for an item at some point in time.
#[derive(PartialEq, Clone, Debug)]
pub struct ItemState {
    /// Version (href and etag) of the item.
    pub version: ItemVersion,
    /// UID of the item.
    pub uid: String,
    /// Normalised hash of the item. See: [`Item::hash`](crate::base::Item::hash).
    pub hash: ItemHash,
}

/// Status for an item on both sides.
// See: [`StatusDatabase::get_item_by_href`].
pub struct ItemPairStatus {
    /// Mapping UID for this collection.
    pub(crate) mapping_uid: MappingUid,
    pub(crate) uid: String,
    pub(crate) hash: ItemHash,
    pub(crate) a: ItemVersion,
    pub(crate) b: ItemVersion,
}

impl ItemPairStatus {
    /// Get the etag for the specified side.
    #[must_use]
    pub(crate) fn etag(&self, side: Side) -> &Etag {
        match side {
            Side::A => &self.a.etag,
            Side::B => &self.b.etag,
        }
    }
}

impl From<ItemPairStatus> for StatusVersions {
    fn from(value: ItemPairStatus) -> StatusVersions {
        StatusVersions {
            a: value.a,
            b: value.b,
        }
    }
}

/// Type-safe wrapper for item versions, ensuring consistent A/B ordering.
#[derive(PartialEq, Debug, Clone)]
pub struct StatusVersions {
    pub a: ItemVersion,
    pub b: ItemVersion,
}

impl StatusVersions {
    /// Get the version for a specific side.
    #[must_use]
    pub fn for_side(&self, side: Side) -> &ItemVersion {
        match side {
            Side::A => &self.a,
            Side::B => &self.b,
        }
    }
}

pub(super) struct PropertyStatus {
    // The name of the property
    pub(super) property: Property,
    pub(super) value: String,
}

/// A unique ID used for a mapping between two collections.
///
/// An opaque identifier, and can only be obtained from a status database.
#[derive(Clone, Debug, PartialEq, Copy)]
pub struct MappingUid(i64);

#[cfg(test)]
impl MappingUid {
    /// Create a `MappingUid` for testing purposes.
    #[must_use]
    pub fn new_for_test(id: i64) -> Self {
        MappingUid(id)
    }
}

impl BindableWithIndex for MappingUid {
    #[inline]
    fn bind<T: ParameterIndex>(self, statement: &mut Statement, index: T) -> sqlite::Result<()> {
        BindableWithIndex::bind(self.0, statement, index)
    }
}

/// Connection to an on-disk status database.
pub struct StatusDatabase {
    conn: ConnectionThreadSafe,
}

impl StatusDatabase {
    // NOTE: side is stored as boolean, 0=a, 1=b.

    /// Open the database if it does not exists.
    ///
    /// Returns `None` if the database does not exist.
    ///
    /// # Errors
    ///
    /// Returns [`StatusError::Sqlite`] if sqlite fails to open the database.
    pub fn open(path: impl AsRef<Path>) -> Result<Option<StatusDatabase>, StatusError> {
        let flags = OpenFlags::new().with_read_write().with_full_mutex();
        match Connection::open_thread_safe_with_flags(path, flags) {
            Ok(conn) => Ok(Some(StatusDatabase { conn })),
            Err(e) if e.code == Some(14) => Ok(None),
            Err(e) => Err(StatusError::Sqlite(e)),
        }
    }

    /// Open or creates the database in read-write mode.
    ///
    /// # Errors
    ///
    /// Returns [`StatusError::Sqlite`] if sqlite fails to open or create the database.
    pub fn open_or_create(path: impl AsRef<Path>) -> Result<StatusDatabase, StatusError> {
        let path = path.as_ref();
        if let Some(parent) = path.parent() {
            create_dir_all(parent).map_err(StatusError::ParentDirs)?;
        }

        let db = StatusDatabase {
            conn: Connection::open_thread_safe(path)?,
        };

        db.init_schema()?;
        db.conn.execute("PRAGMA foreign_keys = ON")?;

        Ok(db)
    }

    /// Begin a transaction for a batch of status updates.
    ///
    /// # Errors
    ///
    /// Returns [`StatusError::Sqlite`] if SQLite cannot begin the transaction.
    pub fn begin_transaction(&self) -> Result<(), StatusError> {
        self.conn.execute("BEGIN IMMEDIATE")?;
        Ok(())
    }

    /// Commit a batch of status updates.
    ///
    /// # Errors
    ///
    /// Returns [`StatusError::Sqlite`] if SQLite cannot commit the transaction.
    pub fn commit_transaction(&self) -> Result<(), StatusError> {
        self.conn.execute("COMMIT")?;
        Ok(())
    }

    /// Idempotent and safe to call more than once.
    ///
    /// In case of interruption during the first initialisation, later attempts will finalise
    /// creating tables and indexes.
    #[allow(clippy::too_many_lines)]
    fn init_schema(&self) -> Result<(), StatusError> {
        debug!("Ensuring that status database is initialised.");

        if self.get_schema_version()? == 0 {
            self.conn
                .execute("CREATE TABLE IF NOT EXISTS meta (version INTEGER PRIMARY KEY)")?;

            self.conn
                .execute("INSERT OR IGNORE INTO meta (version) VALUES (2)")?;

            self.conn.execute(concat!(
                "CREATE TABLE IF NOT EXISTS collections (",
                " uid INTEGER PRIMARY KEY AUTOINCREMENT,",
                " id_a TEXT,", // Removed in schema 2.
                " href_a TEXT NOT NULL,",
                " id_b TEXT,", // Removed in schema 2.
                " href_b TEXT NOT NULL",
                ")",
            ))?;

            self.conn
                .execute("CREATE UNIQUE INDEX IF NOT EXISTS href_a ON collections(href_a)")?;
            self.conn
                .execute("CREATE UNIQUE INDEX IF NOT EXISTS href_b ON collections(href_b)")?;

            self.conn.execute(concat!(
                "CREATE TABLE IF NOT EXISTS items (",
                " ident TEXT NOT NULL,",
                " mapping_uid TEXT NOT NULL,",
                " hash TEXT NOT NULL,",
                " href_a TEXT NOT NULL,",
                " etag_a TEXT,", // NOT NULL since schema 4.
                " href_b TEXT NOT NULL,",
                " etag_b TEXT,", // NOT NULL since schema 4.
                " FOREIGN KEY(mapping_uid) REFERENCES collections(uid)",
                ")"
            ))?;
            self.conn.execute(
                "CREATE UNIQUE INDEX IF NOT EXISTS by_ident ON items(ident, mapping_uid)",
            )?;
            self.conn
                .execute("CREATE UNIQUE INDEX IF NOT EXISTS by_href ON items(href_a)")?;
            self.conn
                .execute("CREATE UNIQUE INDEX IF NOT EXISTS by_href ON items(href_b)")?;

            self.conn.execute(concat!(
                "CREATE TABLE IF NOT EXISTS properties (",
                " mapping_uid INTEGER NOT NULL,",
                " href_a TEXT NOT NULL,", // Removed in schema 6.
                " href_b TEXT NOT NULL,", // Removed in schema 6.
                " property TEXT NOT NULL,",
                " value TEXT NOT NULL,",
                " FOREIGN KEY(mapping_uid) REFERENCES collections(uid)",
                ")"
            ))?;
            self.conn.execute(
                "CREATE UNIQUE INDEX IF NOT EXISTS by_uid ON properties(mapping_uid, property)",
            )?;
            self.conn.execute(
                "CREATE UNIQUE INDEX IF NOT EXISTS by_href_a ON properties(href_a, property)",
            )?;
            self.conn.execute(
                "CREATE UNIQUE INDEX IF NOT EXISTS by_href_b ON properties(href_b, property)",
            )?;
        }

        // Support for v1 -> v2 is long gone.

        if self.get_schema_version()? < 3 {
            self.migrate_v3()?;
        }
        if self.get_schema_version()? < 4 {
            self.migrate_v4()?;
        }
        if self.get_schema_version()? < 5 {
            self.migrate_v5()?;
        }
        if self.get_schema_version()? < 6 {
            self.migrate_v6()?;
        }
        Ok(())
    }

    /// Returns item from status database by href, if it exists.
    pub(super) fn get_item_by_href(
        &self,
        side: Side,
        href: &str,
        mapping_uid: MappingUid,
    ) -> Result<Option<ItemPairStatus>, StatusError> {
        let query = vec![
            "SELECT ident, href_a, href_b, hash, etag_a, etag_b FROM items",
            &format!(" WHERE href_{side} = ? AND mapping_uid = ?"),
        ]
        .into_iter()
        .collect::<String>();
        let mut statement = self.conn.prepare(query)?;
        statement.bind((1, href))?;
        statement.bind((2, mapping_uid))?;

        if let Ok(State::Row) = statement.next() {
            let hash: ItemHash = statement.read::<String, _>("hash")?.parse()?;
            Ok(Some(ItemPairStatus {
                mapping_uid,
                uid: statement.read::<String, _>("ident")?,
                hash,
                a: ItemVersion {
                    href: statement.read::<String, _>("href_a")?,
                    etag: Etag::from(statement.read::<String, _>("etag_a")?),
                },
                b: ItemVersion {
                    href: statement.read::<String, _>("href_b")?,
                    etag: Etag::from(statement.read::<String, _>("etag_b")?),
                },
            }))
        } else {
            Ok(None)
        }
    }

    pub(super) fn get_item_hash_by_uid(
        &self,
        mapping_uid: MappingUid,
        uid: &str,
    ) -> Result<Option<ItemPairStatus>, StatusError> {
        let query = concat!(
            "SELECT hash, etag_a, etag_b, href_a, href_b",
            " FROM items WHERE ident = ? AND mapping_uid = ?"
        );
        let mut statement = self.conn.prepare(query)?;
        statement.bind((1, uid))?;
        statement.bind((2, mapping_uid))?;

        if let Ok(State::Row) = statement.next() {
            Ok(Some(ItemPairStatus {
                mapping_uid,
                uid: uid.to_string(),
                hash: statement.read::<String, _>("hash")?.parse()?,
                a: ItemVersion {
                    href: statement.read::<String, _>("href_a")?,
                    etag: statement.read::<String, _>("etag_a")?.into(),
                },
                b: ItemVersion {
                    etag: statement.read::<String, _>("etag_b")?.into(),
                    href: statement.read::<String, _>("href_b")?,
                },
            }))
        } else {
            Ok(None)
        }
    }

    pub(super) fn all_uids(&self, mapping: MappingUid) -> Result<Vec<String>, StatusError> {
        let query = "SELECT DISTINCT ident FROM items WHERE mapping_uid = ?";

        let mut statement = self.conn.prepare(query)?;
        statement.bind((1, mapping.0))?;

        let mut results = Vec::new();
        while let Ok(State::Row) = statement.next() {
            results.push(statement.read::<String, _>(0)?);
        }

        Ok(results)
    }

    /// Get the (internal) UID for a collection mapping.
    pub(super) fn get_mapping_uid(
        &self,
        href_a: &Href,
        href_b: &Href,
    ) -> Result<Option<MappingUid>, StatusError> {
        let query = "SELECT uid FROM collections WHERE href_a = ? AND href_b = ?";
        let mut statement = self.conn.prepare(query)?;
        statement.bind((1, href_a.as_str()))?;
        statement.bind((2, href_b.as_str()))?;

        if let State::Row = statement.next()? {
            Ok(Some(MappingUid(statement.read::<i64, _>("uid")?)))
        } else {
            Ok(None)
        }
    }

    pub(super) fn remove_collection(&self, mapping_uid: MappingUid) -> Result<(), StatusError> {
        let query = "DELETE FROM collections WHERE uid = ?";
        let mut statement = self.conn.prepare(query)?;
        statement.bind((1, mapping_uid))?;
        statement.next()?;
        Ok(())
    }

    pub(super) fn add_collection(
        &self,
        href_a: &str,
        href_b: &str,
    ) -> Result<MappingUid, StatusError> {
        let query = concat!(
            "INSERT INTO collections(href_a, href_b)",
            " VALUES (?, ?)",
            " RETURNING uid",
        );
        let mut statement = self.conn.prepare(query)?;
        statement.bind((1, href_a))?;
        statement.bind((2, href_b))?;

        if statement.next()? == State::Row {
            Ok(MappingUid(statement.read::<i64, _>("uid")?))
        } else {
            unreachable!("INSERT INTO .. RETURNING must always return a value.");
        }
    }

    pub(super) fn get_or_add_collection(
        &self,
        href_a: &str,
        href_b: &str,
    ) -> Result<MappingUid, StatusError> {
        let query = concat!(
            "INSERT OR IGNORE INTO collections(href_a, href_b)",
            " VALUES (?, ?)",
            " RETURNING uid",
        );
        let mut statement = self.conn.prepare(query)?;
        statement.bind((1, href_a))?;
        statement.bind((2, href_b))?;
        // If a uid was returned (just inserted) return that.
        if statement.next()? == State::Row {
            return Ok(MappingUid(statement.read::<i64, _>("uid")?));
        }

        let query = "SELECT uid FROM collections WHERE href_a = ? AND href_b = ?";
        let mut statement = self.conn.prepare(query)?;
        statement.bind((1, href_a))?;
        statement.bind((2, href_b))?;

        if let State::Row = statement.next()? {
            Ok(MappingUid(statement.read::<i64, _>("uid")?))
        } else {
            // FIXME: reachable if existing an existing HREF conflicted only one row.
            unreachable!("uid missing for mapping immediately after INSERT");
        }
    }

    pub(super) fn insert_item(
        &self,
        mapping_uid: MappingUid,
        uid: &str,
        hash: &ItemHash,
        ref_a: &ItemVersion,
        ref_b: &ItemVersion,
    ) -> Result<(), StatusError> {
        let query = concat!(
            "INSERT INTO items(ident, mapping_uid, hash, href_a, etag_a, href_b, etag_b)",
            " VALUES (?, ?, ?, ?, ?, ?, ?)"
        );
        let mut statement = self.conn.prepare(query)?;
        statement.bind((1, uid))?;
        statement.bind((2, mapping_uid))?;
        statement.bind((3, hash.to_string().as_str()))?;
        statement.bind((4, ref_a.href.as_str()))?;
        statement.bind((5, ref_a.etag.as_ref()))?;
        statement.bind((6, ref_b.href.as_str()))?;
        statement.bind((7, ref_b.etag.as_ref()))?;
        statement.next()?;
        Ok(())
    }

    pub(super) fn update_item(
        &self,
        new_hash: &ItemHash,
        old_a: &ItemVersion,
        old_b: &ItemVersion,
        new_a: &ItemVersion,
        new_b: &ItemVersion,
    ) -> Result<(), StatusError> {
        // Items in other collections may have the same UID, so update by href.
        let query = concat!(
            "UPDATE items",
            " SET hash = :hash, etag_a = :new_etag_a, etag_b = :new_etag_b, href_a = :new_href_a, href_b = :new_href_b",
            " WHERE href_a = :old_href_a AND href_b = :old_href_b AND etag_a = :old_etag_a AND etag_b = :old_etag_b"
        );
        let mut statement = self.conn.prepare(query)?;
        statement.bind((":hash", new_hash.to_string().as_str()))?;

        statement.bind((":new_href_a", new_a.href.as_str()))?;
        statement.bind((":new_href_b", new_b.href.as_str()))?;
        statement.bind((":new_etag_a", Some(new_a.etag.as_str())))?;
        statement.bind((":new_etag_b", Some(new_b.etag.as_str())))?;

        statement.bind((":old_href_a", old_a.href.as_str()))?;
        statement.bind((":old_href_b", old_b.href.as_str()))?;
        statement.bind((":old_etag_a", Some(old_a.etag.as_str())))?;
        statement.bind((":old_etag_b", Some(old_b.etag.as_str())))?;
        statement.next()?;

        if self.conn.change_count() == 0 {
            error!("update_item did not affect any rows! old_a: {old_a:?}, old_b: {old_b:?}");
            Err(StatusError::NoUpdate)
        } else {
            Ok(())
        }
    }

    pub(super) fn delete_item(
        &self,
        mapping_uid: MappingUid,
        uid: &str,
        // FIXME: should take etag, in case another instance raced us and updated the item?
    ) -> Result<(), StatusError> {
        let query = "DELETE FROM items WHERE mapping_uid = ? AND ident = ?";
        let mut statement = self.conn.prepare(query)?;
        statement.bind((1, mapping_uid))?;
        statement.bind((2, uid))?;
        statement.next()?;
        Ok(())
    }

    pub(super) fn list_properties_for_collection(
        &self,
        mapping_uid: MappingUid,
    ) -> Result<Vec<PropertyStatus>, StatusError> {
        let query = concat!(
            "SELECT property, value",
            " FROM properties",
            " WHERE mapping_uid = :mapping_uid"
        );
        let mut statement = self.conn.prepare(query)?;
        statement.bind((":mapping_uid", mapping_uid))?;

        let mut results = Vec::new();
        while let Ok(State::Row) = statement.next() {
            results.push(PropertyStatus {
                property: statement.read::<String, _>("property")?.parse()?,
                value: statement.read::<String, _>("value")?,
            });
        }
        Ok(results)
    }

    pub(super) fn get_property(
        &self,
        mapping_uid: MappingUid,
        property: Property,
    ) -> Result<Option<String>, StatusError> {
        let query = concat!(
            "SELECT value",
            " FROM properties",
            " WHERE mapping_uid = :mapping_uid AND property = :property"
        );
        let mut statement = self.conn.prepare(query)?;
        statement.bind((":mapping_uid", mapping_uid))?;
        statement.bind((":property", property.name()))?;

        if let Ok(State::Row) = statement.next() {
            Ok(Some(statement.read::<String, _>("value")?))
        } else {
            Ok(None)
        }
    }

    pub(super) fn set_property(
        &self,
        mapping_uid: MappingUid,
        property: Property,
        value: &str,
    ) -> Result<(), StatusError> {
        let query = concat!(
            "INSERT OR REPLACE INTO properties (mapping_uid, property, value) ",
            "VALUES (:mapping_uid, :property, :value)",
        );
        let mut statement = self.conn.prepare(query)?;
        statement.bind((":mapping_uid", mapping_uid))?;
        statement.bind((":property", property.name()))?;
        statement.bind((":value", value))?;
        statement.next()?;
        Ok(())
    }

    pub(super) fn delete_property(
        &self,
        mapping_uid: MappingUid,
        property: Property,
    ) -> Result<(), StatusError> {
        let query = concat!(
            "DELETE FROM properties",
            " WHERE mapping_uid = :mapping_uid AND property = :property",
        );
        let mut statement = self.conn.prepare(query)?;
        statement.bind((":mapping_uid", mapping_uid))?;
        statement.bind((":property", property.name()))?;
        statement.next()?;
        Ok(())
    }

    /// Get the sync token for a collection on the specified side.
    pub(super) fn get_sync_token(
        &self,
        mapping_uid: MappingUid,
        side: Side,
    ) -> Result<Option<String>, StatusError> {
        let query = match side {
            Side::A => "SELECT sync_token_a FROM collections WHERE uid = ?",
            Side::B => "SELECT sync_token_b FROM collections WHERE uid = ?",
        };
        let mut statement = self.conn.prepare(query)?;
        statement.bind((1, mapping_uid))?;

        if let State::Row = statement.next()? {
            Ok(statement.read::<Option<String>, _>(0)?)
        } else {
            Ok(None)
        }
    }

    /// Set the sync token for a collection on the specified side.
    pub(super) fn set_sync_token(
        &self,
        mapping_uid: MappingUid,
        side: Side,
        token: &str,
    ) -> Result<(), StatusError> {
        let query = match side {
            Side::A => "UPDATE collections SET sync_token_a = ? WHERE uid = ?",
            Side::B => "UPDATE collections SET sync_token_b = ? WHERE uid = ?",
        };
        let mut statement = self.conn.prepare(query)?;
        statement.bind((1, token))?;
        statement.bind((2, mapping_uid))?;
        statement.next()?;
        Ok(())
    }

    /// Get all items for a collection on the specified side.
    ///
    /// Used for incremental sync to get unchanged items from status.
    pub(super) fn get_all_items(
        &self,
        mapping_uid: MappingUid,
        side: Side,
    ) -> Result<Vec<ItemState>, StatusError> {
        let (href_col, etag_col) = match side {
            Side::A => ("href_a", "etag_a"),
            Side::B => ("href_b", "etag_b"),
        };
        let query =
            format!("SELECT ident, hash, {href_col}, {etag_col} FROM items WHERE mapping_uid = ?");
        let mut statement = self.conn.prepare(query)?;
        statement.bind((1, mapping_uid))?;

        let mut results = Vec::new();
        while let Ok(State::Row) = statement.next() {
            results.push(ItemState {
                uid: statement.read::<String, _>("ident")?,
                hash: statement.read::<String, _>("hash")?.parse()?,
                version: ItemVersion {
                    href: statement.read::<String, _>(href_col)?,
                    etag: statement.read::<String, _>(etag_col)?.into(),
                },
            });
        }
        Ok(results)
    }

    pub(super) fn find_stale_mappings(
        &self,
        active: impl Iterator<Item = MappingUid>,
    ) -> Result<Vec<MappingUid>, FindStaleMappingsError> {
        let params = active
            .map(|uid| uid.0.to_string())
            .collect::<Vec<_>>()
            .join(",");

        // No support for arrays. See: https://github.com/stainless-steel/sqlite/issues/38
        // The replacement String is constructed inside this function and its input is an i64.
        let query = "SELECT uid FROM collections WHERE uid NOT IN (?)".replace('?', &params);
        let mut statement = self.conn.prepare(query)?;

        let mut results = Vec::new();
        while let Ok(State::Row) = statement.next() {
            results.push(MappingUid(statement.read::<i64, _>("uid")?));
        }
        Ok(results)
    }

    pub(super) fn flush_stale_mappings(
        &self,
        active: impl IntoIterator<Item = MappingUid>,
    ) -> Result<(), StatusError> {
        let params = active
            .into_iter()
            .map(|uid| uid.0.to_string())
            .collect::<Vec<_>>()
            .join(",");

        // No support for arrays. See: https://github.com/stainless-steel/sqlite/issues/38
        // The replacement String is constructed inside this function and its input is an i64.
        self.conn
            .execute("DELETE FROM items WHERE mapping_uid IN (?)".replace('?', &params))?;
        self.conn
            .execute("DELETE FROM properties WHERE mapping_uid IN (?)".replace('?', &params))?;
        self.conn
            .execute("DELETE FROM collections WHERE uid IN (?)".replace('?', &params))?;

        Ok(())
    }

    fn get_schema_version(&self) -> Result<i64, StatusError> {
        // Table doesn't exist on new database; check for this first.
        let mut statement = self
            .conn
            .prepare("SELECT name FROM sqlite_master WHERE type='table' AND name='meta'")?;

        if statement.next()? != State::Row {
            return Ok(0);
        }

        let mut statement = self.conn.prepare("SELECT MAX(version) AS ver FROM meta")?;
        if let State::Row = statement.next()? {
            Ok(statement.read::<i64, _>("ver")?)
        } else {
            Ok(0)
        }
    }

    fn migrate_v3(&self) -> Result<(), StatusError> {
        self.conn.execute("BEGIN TRANSACTION")?;
        self.conn
            .execute("ALTER TABLE collections DROP COLUMN id_a")?;
        self.conn
            .execute("ALTER TABLE collections DROP COLUMN id_b")?;
        self.conn.execute("INSERT INTO meta (version) VALUES (3)")?;
        self.conn.execute("COMMIT TRANSACTION")?;
        Ok(())
    }

    fn migrate_v4(&self) -> Result<(), StatusError> {
        self.conn.execute("BEGIN TRANSACTION")?;
        // SQLite has not way to alter a table and make it NOT NULL. We need to create a
        // new table, copy all the data, swap the tables, and then delete the old one.
        self.conn.execute(concat!(
            "CREATE TABLE items_new (",
            " ident TEXT NOT NULL,",
            " mapping_uid TEXT NOT NULL,",
            " hash TEXT NOT NULL,",
            " href_a TEXT NOT NULL,",
            " etag_a TEXT NOT NULL,",
            " href_b TEXT NOT NULL,",
            " etag_b TEXT NOT NULL,",
            " FOREIGN KEY(mapping_uid) REFERENCES collections(uid)",
            ")"
        ))?;
        self.conn.execute(
            "INSERT INTO items_new SELECT ident, mapping_uid, hash, href_a, etag_a, href_b, etag_b FROM items"
        )?;
        self.conn.execute("DROP TABLE items")?;
        self.conn.execute("ALTER TABLE items_new RENAME TO items")?;

        // Also recreate indexes.
        self.conn
            .execute("CREATE UNIQUE INDEX IF NOT EXISTS by_ident ON items(ident, mapping_uid)")?;
        self.conn
            .execute("CREATE UNIQUE INDEX IF NOT EXISTS by_href ON items(href_b)")?;
        self.conn.execute("INSERT INTO meta (version) VALUES (4)")?;
        self.conn.execute("COMMIT TRANSACTION")?;
        Ok(())
    }

    fn migrate_v5(&self) -> Result<(), StatusError> {
        self.conn.execute("BEGIN TRANSACTION")?;
        self.conn
            .execute("ALTER TABLE collections ADD COLUMN sync_token_a TEXT")?;
        self.conn
            .execute("ALTER TABLE collections ADD COLUMN sync_token_b TEXT")?;
        self.conn.execute("INSERT INTO meta (version) VALUES (5)")?;
        self.conn.execute("COMMIT TRANSACTION")?;
        Ok(())
    }

    fn migrate_v6(&self) -> Result<(), StatusError> {
        self.conn.execute("BEGIN TRANSACTION")?;
        self.conn.execute("DROP INDEX IF EXISTS by_href_a")?;
        self.conn.execute("DROP INDEX IF EXISTS by_href_b")?;
        self.conn
            .execute("ALTER TABLE properties DROP COLUMN href_a")?;
        self.conn
            .execute("ALTER TABLE properties DROP COLUMN href_b")?;
        self.conn.execute("INSERT INTO meta (version) VALUES (6)")?;
        self.conn.execute("COMMIT TRANSACTION")?;
        Ok(())
    }
}

#[cfg(test)]
mod test {
    use crate::{
        Etag,
        base::ItemVersion,
        property::Property,
        sync::{
            Side,
            status::{MappingUid, StatusDatabase, StatusError},
        },
    };

    #[test]
    fn test_open_non_existant() {
        let db = StatusDatabase::open("/doesnotexist/status/my.db").unwrap();
        assert!(db.is_none());
    }

    #[test]
    fn test_insert_and_get_item() {
        let db = StatusDatabase::open_or_create(":memory:").unwrap();
        let mapping_uid = MappingUid(1);
        let uid = "07da74e5-0a32-482a-bbdd-13fd1e45cce3";
        let hash = "133ee989293f92736301280c6f14c89d521200c17dcdcecca30cd20705332d44"
            .parse()
            .unwrap();
        let item_a = ItemVersion {
            href: "/collections/work/item.ics".into(),
            etag: "123".into(),
        };
        let item_b = ItemVersion {
            href: "work/item.ics".into(),
            etag: "abc000".into(),
        };
        db.get_or_add_collection("/collections/work/", "work")
            .unwrap();
        db.insert_item(mapping_uid, uid, &hash, &item_a, &item_b)
            .unwrap();

        let item_a_fetched = db
            .get_item_by_href(Side::A, &item_a.href, mapping_uid)
            .unwrap()
            .unwrap();
        assert_eq!(item_a_fetched.uid, uid);
        assert_eq!(item_a_fetched.hash, hash);
        assert_eq!(item_a_fetched.a.href, item_a.href);
        assert_eq!(item_a_fetched.etag(Side::A), &item_a.etag);

        let item_b_fetched = db
            .get_item_by_href(Side::B, &item_b.href, mapping_uid)
            .unwrap()
            .unwrap();
        assert_eq!(item_b_fetched.uid, uid);
        assert_eq!(item_b_fetched.hash, hash);
        assert_eq!(item_b_fetched.b.href, item_b.href);
        assert_eq!(item_b_fetched.etag(Side::B), &item_b.etag);

        let item_status = db
            .get_item_hash_by_uid(mapping_uid, uid)
            .unwrap()
            .expect("status should return items that were just inserted");
        assert_eq!(item_status.hash, hash);

        let all = db.all_uids(mapping_uid).unwrap();
        let all_expected = vec![uid];
        assert_eq!(all, all_expected);

        db.delete_item(mapping_uid, uid).unwrap();
        assert!(
            db.get_item_by_href(Side::A, &item_a.href, mapping_uid)
                .unwrap()
                .is_none()
        );
        assert!(
            db.get_item_by_href(Side::B, &item_b.href, mapping_uid)
                .unwrap()
                .is_none()
        );
        assert!(db.get_item_hash_by_uid(mapping_uid, uid).unwrap().is_none());
        assert!(db.all_uids(mapping_uid).unwrap().is_empty());
    }
    #[test]
    fn test_insert_update_and_get_item() {
        let db = StatusDatabase::open_or_create(":memory:").unwrap();
        let mapping_uid = MappingUid(1);
        let uid = "07da74e5-0a32-482a-bbdd-13fd1e45cce3";
        let hash = "0000000000000000000000000000000000000000000000000000000000000000"
            .parse()
            .unwrap();
        let item_a = ItemVersion {
            href: "/collections/work/item.ics".into(),
            etag: "123".into(),
        };
        let item_b = ItemVersion {
            href: "work/item.ics".into(),
            etag: "abc000".into(),
        };
        db.get_or_add_collection("/collections/work/", "work")
            .unwrap();
        db.insert_item(mapping_uid, uid, &hash, &item_a, &item_b)
            .unwrap();

        let updated_hash = "1111111111111111111111111111111111111111111111111111111111111111"
            .parse()
            .unwrap();
        let updated_etag_a = Etag::from("456");
        let updated_etag_b = Etag::from("def111");
        db.update_item(
            &updated_hash,
            &item_a,
            &item_b,
            &ItemVersion {
                etag: updated_etag_a.clone(),
                href: item_a.href.clone(),
            },
            &ItemVersion {
                etag: updated_etag_b.clone(),
                href: item_b.href.clone(),
            },
        )
        .unwrap();

        let item_a_fetched = db
            .get_item_by_href(Side::A, &item_a.href, mapping_uid)
            .unwrap()
            .unwrap();
        assert_eq!(item_a_fetched.uid, uid);
        assert_eq!(item_a_fetched.hash, updated_hash);
        assert_eq!(item_a_fetched.a.href, item_a.href);
        assert_eq!(item_a_fetched.etag(Side::A), &updated_etag_a);

        let item_b_fetched = db
            .get_item_by_href(Side::B, &item_b.href, mapping_uid)
            .unwrap()
            .unwrap();
        assert_eq!(item_b_fetched.uid, uid);
        assert_eq!(item_b_fetched.hash, updated_hash);
        assert_eq!(item_b_fetched.b.href, item_b.href);
        assert_eq!(item_b_fetched.etag(Side::B), &updated_etag_b);

        let item_status = db
            .get_item_hash_by_uid(mapping_uid, uid)
            .unwrap()
            .expect("status should return items that were just inserted");
        assert_eq!(item_status.hash, updated_hash);

        let all = db.all_uids(mapping_uid).unwrap();
        let all_expected = vec![uid];
        assert_eq!(all, all_expected);
    }
    #[test]
    fn test_wrong_update() {
        let db = StatusDatabase::open_or_create(":memory:").unwrap();
        let mapping_uid = MappingUid(1);
        let uid = "07da74e5-0a32-482a-bbdd-13fd1e45cce3";
        let hash = "2222222222222222222222222222222222222222222222222222222222222222"
            .parse()
            .unwrap();
        let item_a = ItemVersion {
            href: "/collections/work/item.ics".into(),
            etag: "123".into(),
        };
        let item_b = ItemVersion {
            href: "work/item.ics".into(),
            etag: "abc000".into(),
        };
        db.get_or_add_collection("/collections/work/", "work")
            .unwrap();
        db.insert_item(mapping_uid, uid, &hash, &item_a, &item_b)
            .unwrap();

        let updated_hash = "3333333333333333333333333333333333333333333333333333333333333333"
            .parse()
            .unwrap();
        let updated_etag_a = "456".into();
        let updated_etag_b = "def111".into();
        let err = db
            .update_item(
                &updated_hash,
                &ItemVersion {
                    href: "not/correct.ics".into(),
                    etag: item_a.etag,
                },
                &item_b,
                &ItemVersion {
                    href: "not/correct.ics".into(),
                    etag: updated_etag_a,
                },
                &ItemVersion {
                    href: item_b.href.clone(),
                    etag: updated_etag_b,
                },
            )
            .unwrap_err();
        assert!(matches!(err, StatusError::NoUpdate));
    }

    #[test]
    fn test_add_and_get_collection() {
        let db = StatusDatabase::open_or_create(":memory:").unwrap();
        let href_a = "/collections/guests";
        let href_b = "guests";
        let mapping_uid = db.get_or_add_collection(href_a, href_b).unwrap();

        let gotten_uid = db
            .get_mapping_uid(&href_a.to_string(), &href_b.to_string())
            .unwrap()
            .expect("should obtain mapping that was just inserted");
        assert_eq!(mapping_uid, gotten_uid);

        db.remove_collection(mapping_uid).unwrap();

        let gotten_uid = db
            .get_mapping_uid(&href_a.to_string(), &href_b.to_string())
            .unwrap();
        assert!(gotten_uid.is_none());
    }

    #[test]
    fn test_get_property() {
        let db = StatusDatabase::open_or_create(":memory:").unwrap();
        let mapping_uid = db.get_or_add_collection("a", "b").unwrap();

        // No property set => None.
        assert_eq!(
            db.get_property(mapping_uid, Property::DisplayName).unwrap(),
            None
        );

        // Set a property.
        db.set_property(mapping_uid, Property::DisplayName, "Work")
            .unwrap();
        assert_eq!(
            db.get_property(mapping_uid, Property::DisplayName).unwrap(),
            Some("Work".into())
        );

        // Other property still unset.
        assert_eq!(
            db.get_property(mapping_uid, Property::Colour).unwrap(),
            None
        );

        // Update property.
        db.set_property(mapping_uid, Property::DisplayName, "Personal")
            .unwrap();
        assert_eq!(
            db.get_property(mapping_uid, Property::DisplayName).unwrap(),
            Some("Personal".into())
        );

        // Delete property.
        db.delete_property(mapping_uid, Property::DisplayName)
            .unwrap();
        assert_eq!(
            db.get_property(mapping_uid, Property::DisplayName).unwrap(),
            None
        );
    }
}
