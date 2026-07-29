use crate::{Body, Config, Error, Object, Result, Tick, Version};
use rusqlite::limits::Limit;
use rusqlite::{Connection, OptionalExtension, Transaction, params};
use serde::Serialize;
use std::fs::{File, OpenOptions};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

const MAGIC: &[u8; 8] = b"EPCOBJ01";
const HEADER: usize = 8 + 6 * 8 + 2 * 4 + 1;
const OVERHEAD: usize = HEADER + 4;
const ROW_CHARGE: usize = 128;
const APP_ID: u32 = 0x4550_4348;

#[derive(Clone, Debug, Default, Serialize)]
pub struct DiskStatus {
    pub records: u64,
    pub charged_bytes: u64,
    pub corrupt_removed: u64,
    pub expired_removed: u64,
}

pub(crate) struct Disk {
    connection: Connection,
    _lock: File,
    max_payload: usize,
    corrupt_removed: u64,
    expired_removed: u64,
}

fn error(cause: impl std::fmt::Display) -> Error {
    Error::Disk(cause.to_string())
}

fn encode(object: &Object, tenant: &str, key: &str) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(OVERHEAD + object.body.len());
    bytes.extend(MAGIC);
    for number in [
        object.version.epoch,
        object.version.revision,
        object.validated_at,
        object.fresh_until,
        object.revalidate_until,
        object.error_until,
    ] {
        bytes.extend(number.to_be_bytes());
    }
    bytes.extend(object.origin_cost.to_be_bytes());
    bytes.extend((object.body.len() as u32).to_be_bytes());
    bytes.push(u8::from(matches!(object.body, Body::Missing)));
    if let Body::Value(payload) = &object.body {
        bytes.extend(payload.iter());
    }
    bytes.extend(checksum(&bytes, tenant, key).to_be_bytes());
    bytes
}

fn checksum(bytes: &[u8], tenant: &str, key: &str) -> u32 {
    let mut crc = crc32fast::Hasher::new();
    crc.update(&(tenant.len() as u32).to_be_bytes());
    crc.update(tenant.as_bytes());
    crc.update(key.as_bytes());
    crc.update(bytes);
    crc.finalize()
}

fn decode(bytes: &[u8], tenant: &str, key: &str, payload_limit: usize) -> Option<Object> {
    if bytes.len() < OVERHEAD || &bytes[..8] != MAGIC {
        return None;
    }
    let (content, trailer) = bytes.split_at(bytes.len() - 4);
    if u32::from_be_bytes(trailer.try_into().ok()?) != checksum(content, tenant, key) {
        return None;
    }
    let read =
        |offset| u64::from_be_bytes(bytes[offset..offset + 8].try_into().expect("header u64"));
    let version = Version {
        epoch: read(8),
        revision: read(16),
    };
    let validated_at = read(24);
    let fresh_until = read(32);
    let revalidate_until = read(40);
    let error_until = read(48);
    let origin_cost = u32::from_be_bytes(bytes[56..60].try_into().ok()?);
    let length = u32::from_be_bytes(bytes[60..64].try_into().ok()?) as usize;
    let payload = &content[HEADER..];
    if length != payload.len()
        || length > payload_limit
        || validated_at > fresh_until
        || fresh_until > revalidate_until
        || fresh_until > error_until
    {
        return None;
    }
    let body = match bytes[64] {
        0 => Body::Value(Arc::from(payload)),
        1 if length == 0 && fresh_until == revalidate_until && fresh_until == error_until => {
            Body::Missing
        }
        _ => return None,
    };
    Some(Object {
        body,
        version,
        validated_at,
        fresh_until,
        revalidate_until,
        error_until,
        origin_cost,
    })
}

impl Disk {
    pub fn open(path: &Path, config: &Config, now: Tick) -> Result<Self> {
        let mut lock_path = path.as_os_str().to_os_string();
        lock_path.push(".lock");
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(lock_path)
            .map_err(error)?;
        fs2::FileExt::try_lock_exclusive(&lock).map_err(error)?;

        let mut connection = Connection::open(path).map_err(error)?;
        connection
            .busy_timeout(Duration::from_millis(250))
            .map_err(error)?;
        connection
            .set_limit(
                Limit::SQLITE_LIMIT_LENGTH,
                (config.max_payload_bytes + 2048) as i32,
            )
            .map_err(error)?;
        let app_id: u32 = connection
            .pragma_query_value(None, "application_id", |row| row.get(0))
            .map_err(error)?;
        let version: u32 = connection
            .pragma_query_value(None, "user_version", |row| row.get(0))
            .map_err(error)?;
        let tables: i64 = connection
            .query_row("SELECT count(*) FROM sqlite_schema", [], |row| row.get(0))
            .map_err(error)?;
        let fresh = app_id == 0 && version == 0 && tables == 0;
        if !fresh && (app_id != APP_ID || version != 1) {
            return Err(error("unknown database or disk schema"));
        }
        let integrity: String = connection
            .pragma_query_value(None, "integrity_check", |row| row.get(0))
            .map_err(error)?;
        if integrity != "ok" {
            return Err(error(integrity));
        }
        let journal: String = connection
            .query_row("PRAGMA journal_mode=DELETE", [], |row| row.get(0))
            .map_err(error)?;
        if journal != "delete" {
            return Err(error("could not enable rollback journaling"));
        }
        connection
            .pragma_update(None, "synchronous", "EXTRA")
            .map_err(error)?;
        connection
            .pragma_update(None, "trusted_schema", false)
            .map_err(error)?;
        let budget: usize = config
            .tenants
            .values()
            .map(|tenant| tenant.disk_bytes)
            .sum();
        let page_size: usize = connection
            .pragma_query_value(None, "page_size", |row| row.get(0))
            .map_err(error)?;
        let pages = (budget * 2 + 8 * 1024 * 1024) / page_size;
        let _: usize = connection
            .query_row(&format!("PRAGMA max_page_count={pages}"), [], |row| {
                row.get(0)
            })
            .map_err(error)?;

        let transaction = connection.transaction().map_err(error)?;
        if fresh {
            transaction
                .execute_batch(
                    "CREATE TABLE records (
                    tenant TEXT NOT NULL, key TEXT NOT NULL, record BLOB NOT NULL,
                    expires BLOB NOT NULL CHECK(length(expires)=8),
                    touched BLOB NOT NULL CHECK(length(touched)=8),
                    charge INTEGER NOT NULL CHECK(charge > 0),
                    PRIMARY KEY(tenant, key)
                ) STRICT, WITHOUT ROWID;
                CREATE INDEX disk_lru ON records(tenant, touched, key);
                CREATE TABLE timeline (
                    id INTEGER PRIMARY KEY CHECK(id=1),
                    high_water BLOB NOT NULL CHECK(length(high_water)=8)
                ) STRICT;",
                )
                .map_err(error)?;
            transaction
                .execute("INSERT INTO timeline VALUES(1, ?1)", [now.to_be_bytes()])
                .map_err(error)?;
            transaction
                .pragma_update(None, "application_id", APP_ID)
                .map_err(error)?;
            transaction
                .pragma_update(None, "user_version", 1)
                .map_err(error)?;
        }
        let watermark: [u8; 8] = transaction
            .query_row("SELECT high_water FROM timeline WHERE id=1", [], |row| {
                row.get(0)
            })
            .map_err(error)?;
        if now < u64::from_be_bytes(watermark) {
            return Err(Error::Clock);
        }
        let tenants: Vec<String> = transaction
            .prepare("SELECT DISTINCT tenant FROM records")
            .map_err(error)?
            .query_map([], |row| row.get(0))
            .map_err(error)?
            .collect::<rusqlite::Result<_>>()
            .map_err(error)?;
        for tenant in tenants {
            match config.tenants.get(&tenant) {
                Some(limits) if limits.disk_bytes > 0 => {
                    trim(&transaction, &tenant, limits.disk_bytes)?
                }
                _ => {
                    transaction
                        .execute("DELETE FROM records WHERE tenant=?1", [&tenant])
                        .map_err(error)?;
                }
            }
        }
        bump(&transaction, now)?;
        transaction.commit().map_err(error)?;
        Ok(Self {
            connection,
            _lock: lock,
            max_payload: config.max_payload_bytes,
            corrupt_removed: 0,
            expired_removed: 0,
        })
    }

    pub fn get(&mut self, tenant: &str, key: &str, now: Tick) -> Result<Option<Object>> {
        let transaction = self.connection.transaction().map_err(error)?;
        let raw: Option<Option<Vec<u8>>> = transaction
            .query_row(
                "SELECT CASE WHEN length(record) <= ?3 THEN record ELSE NULL END
             FROM records WHERE tenant=?1 AND key=?2",
                params![tenant, key, self.max_payload + OVERHEAD],
                |row| row.get(0),
            )
            .optional()
            .map_err(error)?;
        let Some(raw) = raw else {
            return Ok(None);
        };
        let object = raw
            .as_deref()
            .and_then(|record| decode(record, tenant, key, self.max_payload));
        let usable = object.filter(|entry| entry.validated_at <= now);
        if usable.is_some() {
            transaction
                .execute(
                    "UPDATE records SET touched=max(touched, ?3) WHERE tenant=?1 AND key=?2",
                    params![tenant, key, now.to_be_bytes()],
                )
                .map_err(error)?;
        } else {
            remove(&transaction, tenant, Some(key))?;
        }
        bump(&transaction, now)?;
        transaction.commit().map_err(error)?;
        if usable.is_none() {
            self.corrupt_removed = self.corrupt_removed.saturating_add(1);
        }
        Ok(usable)
    }

    pub fn replace(
        &mut self,
        tenant: &str,
        key: &str,
        now: Tick,
        object: Option<&Object>,
        budget: usize,
    ) -> Result<bool> {
        let transaction = self.connection.transaction().map_err(error)?;
        let mut stored = false;
        if let Some(object) =
            object.filter(|object| key.len() + object.body.len() + OVERHEAD + ROW_CHARGE <= budget)
        {
            let charge = key.len() + object.body.len() + OVERHEAD + ROW_CHARGE;
            let expires = object
                .revalidate_until
                .max(object.error_until)
                .to_be_bytes();
            transaction.execute(
                "INSERT INTO records VALUES (?1, ?2, ?3, ?4, ?5, ?6)
                 ON CONFLICT(tenant,key) DO UPDATE SET
                 record=excluded.record, expires=excluded.expires, touched=excluded.touched, charge=excluded.charge",
                params![tenant, key, encode(object, tenant, key), expires, now.to_be_bytes(), charge],
            ).map_err(error)?;
            disk_checkpoint("after_record", &transaction);
            trim(&transaction, tenant, budget)?;
            disk_checkpoint("after_trim", &transaction);
            stored = transaction
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM records WHERE tenant=?1 AND key=?2)",
                    params![tenant, key],
                    |row| row.get(0),
                )
                .map_err(error)?;
        } else {
            remove(&transaction, tenant, Some(key))?;
        }
        bump(&transaction, now)?;
        disk_checkpoint("after_watermark", &transaction);
        transaction.commit().map_err(error)?;
        disk_checkpoint("after_commit", &self.connection);
        Ok(stored)
    }

    pub fn purge(&mut self, tenant: &str, key: Option<&str>, now: Tick) -> Result<usize> {
        let transaction = self.connection.transaction().map_err(error)?;
        let removed = remove(&transaction, tenant, key)?;
        disk_checkpoint("after_delete", &transaction);
        bump(&transaction, now)?;
        disk_checkpoint("after_watermark", &transaction);
        transaction.commit().map_err(error)?;
        disk_checkpoint("after_commit", &self.connection);
        Ok(removed)
    }

    pub fn collect(&mut self, tenant: &str, now: Tick) -> Result<DiskStatus> {
        let transaction = self.connection.transaction().map_err(error)?;
        let removed = transaction
            .execute(
                "DELETE FROM records WHERE tenant=?1 AND expires<=?2",
                params![tenant, now.to_be_bytes()],
            )
            .map_err(error)?;
        bump(&transaction, now)?;
        transaction.commit().map_err(error)?;
        self.expired_removed = self.expired_removed.saturating_add(removed as u64);
        self.status(tenant)
    }

    pub fn status(&self, tenant: &str) -> Result<DiskStatus> {
        let (records, charged_bytes) = self
            .connection
            .query_row(
                "SELECT count(*), coalesce(sum(charge),0) FROM records WHERE tenant=?1",
                [tenant],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .map_err(error)?;
        Ok(DiskStatus {
            records,
            charged_bytes,
            corrupt_removed: self.corrupt_removed,
            expired_removed: self.expired_removed,
        })
    }
}

fn trim(transaction: &Transaction<'_>, tenant: &str, budget: usize) -> Result<()> {
    let used: usize = transaction
        .query_row(
            "SELECT coalesce(sum(charge),0) FROM records WHERE tenant=?1",
            [tenant],
            |row| row.get(0),
        )
        .map_err(error)?;
    if used <= budget {
        return Ok(());
    }
    transaction.execute(
        "DELETE FROM records WHERE tenant=?1 AND key IN (
            SELECT key FROM (
                SELECT key, sum(charge) OVER (ORDER BY touched DESC, key DESC ROWS UNBOUNDED PRECEDING) AS retained
                FROM records WHERE tenant=?1
            ) WHERE retained > ?2
        )", params![tenant, budget],
    ).map_err(error)?;
    Ok(())
}

fn bump(transaction: &Transaction<'_>, now: Tick) -> Result<()> {
    transaction
        .execute(
            "UPDATE timeline SET high_water=max(high_water,?1) WHERE id=1",
            [now.to_be_bytes()],
        )
        .map_err(error)?;
    Ok(())
}

fn remove(transaction: &Transaction<'_>, tenant: &str, key: Option<&str>) -> Result<usize> {
    match key {
        Some(key) => transaction.execute(
            "DELETE FROM records WHERE tenant=?1 AND key=?2",
            params![tenant, key],
        ),
        None => transaction.execute("DELETE FROM records WHERE tenant=?1", [tenant]),
    }
    .map_err(error)
}

#[cfg(not(test))]
fn disk_checkpoint(_: &str, _: &Connection) {}

#[cfg(test)]
fn disk_checkpoint(stage: &str, connection: &Connection) {
    if std::env::var("EPOCH_TEST_HOLD_AT").as_deref() == Ok(stage) {
        // Force dirty pages out before the parent kills us. The rollback
        // journal still owns the pre-transaction images at this point.
        connection.cache_flush().unwrap();
        let ready = std::env::var_os("EPOCH_TEST_READY").unwrap();
        std::fs::write(ready, stage).unwrap();
        loop {
            std::thread::park();
        }
    }
    if std::env::var("EPOCH_TEST_EXIT_AT").as_deref() == Ok(stage) {
        std::process::exit(73);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::process::{Command, Stdio};

    fn config() -> Config {
        let mut config = Config {
            max_payload_bytes: 1024,
            ..Default::default()
        };
        let tenant = config.tenants.get_mut("alpha").unwrap();
        tenant.disk_bytes = 1_600;
        config
    }

    fn object(at: Tick, revision: u64, size: usize) -> Object {
        Object {
            body: Body::Value(vec![revision as u8; size].into()),
            version: Version { epoch: 1, revision },
            validated_at: at,
            fresh_until: at + 20,
            revalidate_until: at + 30,
            error_until: at + 40,
            origin_cost: 90,
        }
    }

    #[test]
    fn injected_child() {
        let Ok(path) = std::env::var("EPOCH_TEST_DB") else {
            return;
        };
        let mut disk = Disk::open(Path::new(&path), &config(), 10).unwrap();
        let case = std::env::var("EPOCH_TEST_CASE")
            .unwrap()
            .parse::<usize>()
            .unwrap();
        if std::env::var("EPOCH_TEST_MUTATION").as_deref() == Ok("write") {
            disk.replace(
                "alpha",
                "asset",
                20,
                Some(&object(20, 2, 600 + case * 12)),
                1_600,
            )
            .unwrap();
        } else {
            let key = (case % 2 == 0).then_some("asset");
            disk.purge("alpha", key, 20).unwrap();
        }
        panic!("checkpoint was not reached");
    }

    #[test]
    fn forty_two_process_loss_schedules_recover_transaction_and_lru() {
        let directory = tempfile::tempdir().unwrap();
        for (mutation, stages) in [
            (
                "write",
                &[
                    "after_record",
                    "after_trim",
                    "after_watermark",
                    "after_commit",
                ][..],
            ),
            (
                "purge",
                &["after_delete", "after_watermark", "after_commit"][..],
            ),
        ] {
            for stage in stages {
                for case in 0..6 {
                    let path = directory
                        .path()
                        .join(format!("{mutation}-{stage}-{case}.db"));
                    let mut disk = Disk::open(&path, &config(), 5).unwrap();
                    disk.replace("alpha", "side", 5, Some(&object(5, 1, 650)), 1_600)
                        .unwrap();
                    disk.replace("alpha", "asset", 9, Some(&object(9, 1, 100 + case)), 1_600)
                        .unwrap();
                    drop(disk);
                    let exit = Command::new(std::env::current_exe().unwrap())
                        .args(["--exact", "disk::tests::injected_child"])
                        .env("EPOCH_TEST_DB", &path)
                        .env("EPOCH_TEST_EXIT_AT", stage)
                        .env("EPOCH_TEST_MUTATION", mutation)
                        .env("EPOCH_TEST_CASE", case.to_string())
                        .stdout(Stdio::null())
                        .status()
                        .unwrap();
                    assert_eq!(exit.code(), Some(73));
                    let reopened = Connection::open(&path).unwrap();
                    let watermark: [u8; 8] = reopened
                        .query_row("SELECT high_water FROM timeline WHERE id=1", [], |row| {
                            row.get(0)
                        })
                        .unwrap();
                    assert_eq!(
                        u64::from_be_bytes(watermark),
                        if *stage == "after_commit" { 20 } else { 10 }
                    );
                    drop(reopened);
                    let mut disk = Disk::open(&path, &config(), 21).unwrap();
                    let saved = disk
                        .get("alpha", "asset", 21)
                        .unwrap()
                        .map(|entry| entry.version.revision);
                    let side = disk.get("alpha", "side", 21).unwrap().is_some();
                    let committed = *stage == "after_commit";
                    let expect = match (mutation, committed) {
                        ("write", true) => Some(2),
                        ("purge", true) => None,
                        _ => Some(1),
                    };
                    assert_eq!(saved, expect, "{mutation} {stage} {case}");
                    assert_eq!(side, !committed || (mutation == "purge" && case % 2 == 0));
                    let charged = disk.status("alpha").unwrap().charged_bytes;
                    assert!(charged <= 1_600);
                    println!(
                        "recovery exit {mutation} {stage} {case} {} {} {} {charged}",
                        u64::from_be_bytes(watermark),
                        saved.unwrap_or(0),
                        u8::from(side)
                    );
                }
            }
        }
    }

    fn spill_config() -> Config {
        let mut config = Config {
            max_payload_bytes: 256 * 1024,
            ..Default::default()
        };
        for tenant in config.tenants.values_mut() {
            tenant.disk_bytes = 1024 * 1024;
        }
        config
    }

    #[test]
    fn spill_child() {
        let Some(path) = std::env::var_os("EPOCH_SPILL_DISK") else {
            return;
        };
        let mutation = std::env::var("EPOCH_SPILL_MUTATION").unwrap();
        let mut disk = Disk::open(Path::new(&path), &spill_config(), 10).unwrap();
        disk.connection
            .execute_batch("PRAGMA cache_size=2; PRAGMA cache_spill=ON; PRAGMA secure_delete=ON;")
            .unwrap();
        std::fs::copy(&path, Path::new(&path).with_extension("before")).unwrap();
        if mutation == "replace" {
            disk.replace(
                "alpha",
                "00",
                20,
                Some(&object(20, 2, 240 * 1024)),
                1024 * 1024,
            )
            .unwrap();
        } else {
            disk.purge("alpha", None, 20).unwrap();
        }
        panic!("parent never reached the kill checkpoint");
    }

    #[test]
    fn kill_after_main_file_spill_recovers_a_hot_rollback_journal() {
        let directory = tempfile::tempdir().unwrap();
        for (mutation, stage, committed) in [
            ("replace", "after_trim", false),
            ("purge", "after_delete", false),
            ("purge", "after_commit", true),
        ] {
            let path = directory.path().join(format!("{mutation}-{stage}.db"));
            let marker = path.with_extension("ready");
            let journal = path.with_file_name(format!(
                "{}.db-journal",
                path.file_stem().unwrap().to_string_lossy()
            ));
            let mut disk = Disk::open(&path, &spill_config(), 8).unwrap();
            for id in 0..16 {
                disk.replace(
                    "alpha",
                    &format!("{id:02}"),
                    8,
                    Some(&object(8, 1, 18 * 1024)),
                    1024 * 1024,
                )
                .unwrap();
            }
            disk.replace(
                "beta",
                "untouched",
                9,
                Some(&object(9, 1, 18 * 1024)),
                1024 * 1024,
            )
            .unwrap();
            drop(disk);
            let mut child = Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "disk::tests::spill_child"])
                .env("EPOCH_SPILL_DISK", &path)
                .env("EPOCH_SPILL_MUTATION", mutation)
                .env("EPOCH_TEST_HOLD_AT", stage)
                .env("EPOCH_TEST_READY", &marker)
                .stdout(Stdio::null())
                .spawn()
                .unwrap();
            let started = std::time::Instant::now();
            while !marker.exists() && started.elapsed() < Duration::from_secs(5) {
                if child.try_wait().unwrap().is_some() {
                    break;
                }
                std::thread::sleep(Duration::from_millis(10));
            }
            let drive_state = std::fs::read(&path);
            let journal_state = std::fs::read(journal);
            let killed = child.kill();
            let exit = child.wait().unwrap();
            assert!(
                killed.is_ok() && !exit.success(),
                "{mutation} {stage}: child exited before kill"
            );
            assert!(
                marker.exists(),
                "{mutation} {stage}: checkpoint was never reached"
            );
            assert_ne!(
                drive_state.unwrap(),
                std::fs::read(path.with_extension("before")).unwrap(),
                "{mutation} {stage}: no main-file write was witnessed"
            );
            let journal_bytes = journal_state.as_ref().map_or(0, Vec::len);
            if committed {
                assert!(
                    matches!(journal_state, Err(error) if error.kind() == std::io::ErrorKind::NotFound)
                );
            } else {
                assert!(
                    journal_state
                        .unwrap()
                        .starts_with(&[0xd9, 0xd5, 0x05, 0xf9, 0x20, 0xa1, 0x63, 0xd7]),
                    "{mutation} {stage}: journal was not hot"
                );
            }

            let mut disk = Disk::open(&path, &spill_config(), 21).unwrap();
            assert_eq!(
                disk.status("alpha").unwrap().records,
                if committed { 0 } else { 16 }
            );
            for id in 0..16 {
                let saved = disk.get("alpha", &format!("{id:02}"), 21).unwrap();
                if committed {
                    assert!(saved.is_none());
                } else {
                    assert_eq!(saved, Some(object(8, 1, 18 * 1024)));
                }
            }
            assert_eq!(
                disk.get("beta", "untouched", 21).unwrap(),
                Some(object(9, 1, 18 * 1024))
            );
            println!(
                "recovery kill {mutation} {stage} {journal_bytes} {} {}",
                disk.status("alpha").unwrap().records,
                disk.status("beta").unwrap().records
            );
        }
    }

    #[test]
    fn damaged_records_are_isolated_and_a_damaged_catalog_fails_closed() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("disk.db");
        let mut disk = Disk::open(&path, &config(), 5).unwrap();
        disk.replace("alpha", "bad", 6, Some(&object(6, 1, 28)), 1_600)
            .unwrap();
        disk.replace("alpha", "good", 7, Some(&object(7, 1, 28)), 1_600)
            .unwrap();
        disk.connection
            .execute(
                "UPDATE records SET record=zeroblob(length(record)) WHERE key='bad'",
                [],
            )
            .unwrap();
        assert!(disk.get("alpha", "bad", 8).unwrap().is_none());
        assert!(disk.get("alpha", "good", 8).unwrap().is_some());
        assert_eq!(disk.status("alpha").unwrap().corrupt_removed, 1);
        assert!(Disk::open(&path, &config(), 9).is_err());
        let root: usize = disk
            .connection
            .query_row(
                "SELECT rootpage FROM sqlite_schema WHERE name='disk_lru'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        let page: usize = disk
            .connection
            .pragma_query_value(None, "page_size", |row| row.get(0))
            .unwrap();
        drop(disk);
        assert!(matches!(Disk::open(&path, &config(), 7), Err(Error::Clock)));
        let mut bytes = std::fs::read(&path).unwrap();
        bytes[(root - 1) * page] = 255;
        std::fs::write(&path, bytes).unwrap();
        assert!(Disk::open(&path, &config(), 9).is_err());
    }
}
