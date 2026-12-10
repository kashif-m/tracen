use super as compatibility;
use crate::event_store;
use std::{num, path, sync::atomic};

struct Store(path::PathBuf);

impl Store {
    fn new() -> Self {
        static NEXT: atomic::AtomicU64 = atomic::AtomicU64::new(0);
        let suffix = NEXT.fetch_add(1, atomic::Ordering::Relaxed);
        let root = std::env::temp_dir().join(format!(
            "tracen-host-version-{}-{suffix}",
            std::process::id()
        ));
        std::fs::create_dir(&root).unwrap();
        Self(root)
    }

    fn path(&self) -> path::PathBuf {
        self.0.join("store.sqlite")
    }
}

impl Drop for Store {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn host(value: u16) -> num::NonZeroU16 {
    num::NonZeroU16::new(value).unwrap()
}

#[test]
fn host_format_is_opt_in_and_comes_with_an_independent_core_version() {
    let root = Store::new();
    let path = root.path();
    event_store::EventStore::open_with_host_versions(&path, &[host(1)]).unwrap();
    let mut connection = rusqlite::Connection::open(&path).unwrap();
    assert_eq!(
        compatibility::inspect(&connection, &[]).unwrap(),
        compatibility::SchemaVersion {
            core: 3,
            host: None
        }
    );
    let transaction = connection.transaction().unwrap();
    compatibility::advance_host_version(&transaction, host(1)).unwrap();
    transaction.commit().unwrap();
    assert!(event_store::EventStore::open(&path).is_err());
    assert!(event_store::EventStore::open_with_host_versions(&path, &[host(2)]).is_err());
    assert!(event_store::EventStore::open_with_host_versions(&path, &[host(1), host(2)]).is_ok());
    assert_eq!(
        compatibility::inspect(&connection, &[host(1)]).unwrap(),
        compatibility::SchemaVersion {
            core: 3,
            host: Some(host(1))
        }
    );
    let raw: i32 = connection
        .pragma_query_value(None, "user_version", |row| row.get(0))
        .unwrap();
    assert!(raw > 3);
}

#[test]
fn version_and_data_commit_together_and_the_version_cannot_move_backward() {
    let root = Store::new();
    let path = root.path();
    event_store::EventStore::open(&path).unwrap();
    let mut connection = rusqlite::Connection::open(&path).unwrap();
    let transaction = connection.transaction().unwrap();
    transaction
        .execute("INSERT INTO store_state VALUES('domain_data', 'true')", [])
        .unwrap();
    compatibility::advance_host_version(&transaction, host(2)).unwrap();
    transaction.rollback().unwrap();
    assert!(event_store::EventStore::open(&path).is_ok());
    assert_eq!(
        connection
            .query_row(
                "SELECT count(*) FROM store_state WHERE key='domain_data'",
                [],
                |row| row.get::<_, u32>(0)
            )
            .unwrap(),
        0
    );
    let transaction = connection.transaction().unwrap();
    compatibility::advance_host_version(&transaction, host(2)).unwrap();
    assert!(compatibility::advance_host_version(&transaction, host(1)).is_err());
    transaction.commit().unwrap();
    assert!(event_store::EventStore::open_with_host_versions(&path, &[host(2)]).is_ok());
}

#[test]
fn supported_host_formats_do_not_open_unknown_core_schemas() {
    let next_core = compatibility::CURRENT_CORE_VERSION + 1;
    let root = Store::new();
    let path = root.path();
    event_store::EventStore::open(&path).unwrap();
    let connection = rusqlite::Connection::open(&path).unwrap();
    let unknown = compatibility::SchemaVersion {
        core: next_core,
        host: Some(host(1)),
    }
    .encode();
    connection
        .pragma_update(None, "user_version", unknown)
        .unwrap();
    assert!(event_store::EventStore::open_with_host_versions(&path, &[host(1)]).is_err());
    connection
        .pragma_update(None, "user_version", next_core)
        .unwrap();
    assert!(event_store::EventStore::open_with_host_versions(&path, &[host(1)]).is_err());
}

#[test]
fn compatible_core_migration_retains_the_host_format() {
    let root = Store::new();
    let path = root.path();
    event_store::EventStore::open(&path).unwrap();
    let connection = rusqlite::Connection::open(&path).unwrap();
    connection
        .execute_batch("DROP INDEX store_undelivered_operations; ALTER TABLE store_operations DROP COLUMN delivered;")
        .unwrap();
    let old = compatibility::SchemaVersion {
        core: 2,
        host: Some(host(1)),
    }
    .encode();
    connection.pragma_update(None, "user_version", old).unwrap();

    event_store::EventStore::open_with_host_versions(&path, &[host(1)]).unwrap();

    let migrated = compatibility::inspect(&connection, &[host(1)]).unwrap();
    assert_eq!(migrated.core, compatibility::CURRENT_CORE_VERSION);
    assert_eq!(migrated.host, Some(host(1)));
    connection
        .prepare("SELECT delivered FROM store_operations")
        .unwrap();
}

#[test]
fn incompatible_open_does_not_change_the_journal_mode() {
    let root = Store::new();
    let path = root.path();
    event_store::EventStore::open(&path).unwrap();
    let mut connection = rusqlite::Connection::open(&path).unwrap();
    connection
        .pragma_update(None, "journal_mode", "DELETE")
        .unwrap();
    let transaction = connection.transaction().unwrap();
    compatibility::advance_host_version(&transaction, host(1)).unwrap();
    transaction.commit().unwrap();
    assert!(event_store::EventStore::open(&path).is_err());
    let journal: String = connection
        .pragma_query_value(None, "journal_mode", |row| row.get(0))
        .unwrap();
    assert_eq!(journal, "delete");
}

#[test]
fn failed_core_migration_leaves_the_legacy_schema_and_data_retryable() {
    let root = Store::new();
    let path = root.path();
    event_store::EventStore::open(&path).unwrap();
    let connection = rusqlite::Connection::open(&path).unwrap();
    connection
        .execute_batch(
            "DROP TABLE store_operations;
             CREATE INDEX store_undelivered_operations ON store_events(event_id);
             INSERT INTO store_state VALUES('legacy_data', 'true');
             PRAGMA user_version=1;",
        )
        .unwrap();

    let failure = event_store::EventStore::open(&path).err().unwrap();
    assert!(failure.contains("store_undelivered_operations"));
    assert_eq!(compatibility::inspect(&connection, &[]).unwrap().core, 1);
    let operations_table_count: u32 = connection
        .query_row(
            "SELECT count(*) FROM sqlite_schema WHERE name='store_operations'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(operations_table_count, 0);

    connection
        .execute("DROP INDEX store_undelivered_operations", [])
        .unwrap();
    let mut store = event_store::EventStore::open(&path).unwrap();
    let (_, values) = store.metadata(&["legacy_data".into()]).unwrap();
    assert_eq!(values["legacy_data"], true);
    assert_eq!(
        compatibility::inspect(&connection, &[]).unwrap().core,
        compatibility::CURRENT_CORE_VERSION
    );
}
