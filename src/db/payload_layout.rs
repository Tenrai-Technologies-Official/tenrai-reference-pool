//! Transactional found-block payload migrations between hex and BLOB storage.
use anyhow::{Context, Result, ensure};
use rusqlite::{Connection, TransactionBehavior};
use std::path::Path;

const COLUMNS: &str = "
  block_id INTEGER PRIMARY KEY,
  retry_height INTEGER NOT NULL DEFAULT 0 CHECK(typeof(retry_height)='integer' AND retry_height>=0),
  retry_at INTEGER NOT NULL DEFAULT 0 CHECK(typeof(retry_at)='integer' AND retry_at>=0),
  header BLOB NOT NULL CHECK(typeof(header)='blob' AND length(header)=312),";
const BYTES: &str = "body BLOB NOT NULL CHECK(typeof(body)='blob' AND length(body)<=47104)";
const HEX: &str = "body_hex TEXT NOT NULL CHECK(typeof(body_hex)='text'
  AND length(body_hex)<=94208 AND length(body_hex)%2=0)";

/// Detects the hex column used by older schemas.
pub(super) fn holds_hex(connection: &Connection) -> Result<bool> {
    let mut columns = connection.prepare("SELECT name FROM pragma_table_info('found_payload')")?;
    let names = columns
        .query_map([], |row| row.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    Ok(names.iter().any(|name| name == "body_hex"))
}

/// Decodes hex bodies. Invalid hex aborts the migration.
pub(super) fn to_bytes(connection: &Connection) -> Result<()> {
    rebuild(
        connection,
        BYTES,
        "INSERT INTO found_payload_next(block_id,retry_height,retry_at,header,body)
         SELECT block_id,retry_height,retry_at,header,unhex(body_hex) FROM found_payload",
        "SELECT COUNT(*) FROM found_payload old JOIN found_payload_next new USING(block_id)
         WHERE lower(hex(new.body)) IS NOT lower(old.body_hex)",
    )
}

/// Encodes bodies as lowercase hex for the previous schema.
fn to_hex(connection: &Connection) -> Result<()> {
    rebuild(
        connection,
        HEX,
        "INSERT INTO found_payload_next(block_id,retry_height,retry_at,header,body_hex)
         SELECT block_id,retry_height,retry_at,header,lower(hex(body)) FROM found_payload",
        "SELECT COUNT(*) FROM found_payload old JOIN found_payload_next new USING(block_id)
         WHERE lower(hex(old.body)) IS NOT new.body_hex",
    )?;
    connection.execute_batch("CREATE INDEX found_payload_due ON found_payload(block_id)")?;
    Ok(())
}

fn rebuild(connection: &Connection, body: &str, copy: &str, differing: &str) -> Result<()> {
    connection.execute_batch(&format!(
        "CREATE TABLE found_payload_next ({COLUMNS}\n  {body})"
    ))?;
    let copied = connection
        .execute(copy, [])
        .context("a durable work body cannot be converted")?;
    let rows: usize =
        connection.query_row("SELECT COUNT(*) FROM found_payload", [], |row| row.get(0))?;
    ensure!(
        copied == rows,
        "the payload rebuild copied {copied} of {rows} rows"
    );
    let differing: i64 = connection.query_row(differing, [], |row| row.get(0))?;
    ensure!(
        differing == 0,
        "{differing} payload bodies differ after the rebuild"
    );
    connection.execute_batch(
        "DROP TABLE found_payload;
         ALTER TABLE found_payload_next RENAME TO found_payload;
         CREATE INDEX found_payload_retry ON found_payload(retry_at,block_id);",
    )?;
    Ok(())
}

/// Restores the previous schema while no pool holds the database.
pub fn downgrade_to_hex(path: &Path) -> Result<()> {
    ensure!(
        path.is_file(),
        "there is no pool database at {}",
        path.display()
    );
    let (path, _owner) = super::process_owner::ProcessOwner::acquire(path)?;
    let mut connection = super::connect(&path, false)?;
    let version: i64 = connection.pragma_query_value(None, "user_version", |row| row.get(0))?;
    ensure!(
        version == super::SCHEMA_VERSION,
        "the database has schema version {version}; only version {} goes back to {}",
        super::SCHEMA_VERSION,
        super::PREVIOUS_SCHEMA_VERSION
    );
    let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
    to_hex(&transaction)?;
    transaction.pragma_update(None, "user_version", super::PREVIOUS_SCHEMA_VERSION)?;
    transaction.commit()?;
    Ok(())
}

#[cfg(test)]
#[path = "payload_layout_tests.rs"]
mod tests;
