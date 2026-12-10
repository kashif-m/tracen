//! Compatibility checks for hosts that add their own durable data format.

use std::num;

pub const CURRENT_CORE_VERSION: u16 = 3;

// Keep core migrations and host formats independently versioned in SQLite's
// signed 32-bit user_version. Older readers reject a tagged value as newer.
const HOST_FORMAT_TAG: u32 = 1 << 30;
const CORE_VERSION_SHIFT: u32 = 16;
const CORE_VERSION_MASK: u32 = (1 << 14) - 1;
const HOST_VERSION_MASK: u32 = (1 << 16) - 1;
const UNSUPPORTED_SCHEMA: &str = "event store schema is newer than this host";

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SchemaVersion {
    pub core: u16,
    pub host: Option<num::NonZeroU16>,
}

impl SchemaVersion {
    fn decode(raw: i32) -> Result<Self, String> {
        match u32::try_from(raw) {
            Ok(raw) if raw <= u32::from(CURRENT_CORE_VERSION) => Ok(Self {
                core: raw as u16,
                host: None,
            }),
            Ok(raw) if raw & HOST_FORMAT_TAG != 0 => {
                let core = ((raw >> CORE_VERSION_SHIFT) & CORE_VERSION_MASK) as u16;
                let host = num::NonZeroU16::new((raw & HOST_VERSION_MASK) as u16)
                    .ok_or("invalid host schema version")?;
                if core == 0 {
                    Err("invalid core schema version".into())
                } else if core > CURRENT_CORE_VERSION {
                    Err(UNSUPPORTED_SCHEMA.into())
                } else {
                    Ok(Self {
                        core,
                        host: Some(host),
                    })
                }
            }
            Ok(_) => Err(UNSUPPORTED_SCHEMA.into()),
            Err(_) => Err("invalid event store schema version".into()),
        }
    }

    pub(super) fn encode(self) -> i32 {
        self.host.map_or(i32::from(self.core), |host| {
            (HOST_FORMAT_TAG | (u32::from(self.core) << CORE_VERSION_SHIFT) | u32::from(host.get()))
                as i32
        })
    }
}

/// Verify the version before reading or writing a store through a raw SQLite
/// connection. An untagged store is compatible with every host that supports
/// its core schema. A tagged store requires an explicitly supported host format.
pub fn inspect(
    connection: &rusqlite::Connection,
    supported_host_versions: &[num::NonZeroU16],
) -> Result<SchemaVersion, String> {
    let raw = connection
        .pragma_query_value(None, "user_version", |row| row.get(0))
        .map_err(|error| error.to_string())?;
    let version = SchemaVersion::decode(raw)?;
    if version
        .host
        .is_some_and(|host| !supported_host_versions.contains(&host))
    {
        Err(UNSUPPORTED_SCHEMA.into())
    } else {
        Ok(version)
    }
}

/// Record a newer host format in the same transaction as its data changes.
/// A rollback also restores the previous version marker. The caller must
/// coordinate this change with any already-open clients that lack support for
/// the new format.
pub fn advance_host_version(
    transaction: &rusqlite::Transaction<'_>,
    host: num::NonZeroU16,
) -> Result<(), String> {
    let raw = transaction
        .pragma_query_value(None, "user_version", |row| row.get(0))
        .map_err(|error| error.to_string())?;
    let current = SchemaVersion::decode(raw)?;
    if current.core != CURRENT_CORE_VERSION {
        Err("event store core schema must be initialized first".into())
    } else if current.host.is_some_and(|accepted| accepted > host) {
        Err("cannot lower the host schema version".into())
    } else {
        let version = SchemaVersion {
            core: current.core,
            host: Some(host),
        };
        transaction
            .pragma_update(None, "user_version", version.encode())
            .map_err(|error| error.to_string())
    }
}

#[cfg(test)]
mod tests;
