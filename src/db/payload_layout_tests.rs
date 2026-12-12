use super::*;
use crate::db::downgrade;
use crate::test_support::temp_path;
use rusqlite::TransactionBehavior;

/// A database in the schema 5 layout, as a pool before this change left it, with `bodies` as rows.
fn schema_5(name: &str, bodies: &[&str]) -> std::path::PathBuf {
    let path = temp_path(name).join("pool.sqlite");
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    let mut connection = super::super::connect(&path, false).unwrap();
    super::super::migrate(&mut connection).unwrap();
    connection
        .execute_batch(&format!(
            "DROP TABLE found_payload;
             DROP TABLE accepted_receipts;
             CREATE TABLE found_payload ({COLUMNS}\n  {HEX});
             CREATE INDEX found_payload_due ON found_payload(block_id);
             CREATE INDEX found_payload_retry ON found_payload(retry_at,block_id);
             PRAGMA user_version = 5;"
        ))
        .unwrap();
    for (index, body) in bodies.iter().enumerate() {
        connection
            .execute(
                "INSERT INTO found_payload(block_id,retry_at,header,body_hex)
                 VALUES(?1,?2,zeroblob(312),?3)",
                rusqlite::params![index as i64 + 1, index as i64 * 10, body],
            )
            .unwrap();
    }
    path
}

fn version(connection: &Connection) -> i64 {
    connection
        .pragma_query_value(None, "user_version", |row| row.get(0))
        .unwrap()
}

fn rows(connection: &Connection, column: &str) -> Vec<(i64, i64, String)> {
    let mut query = connection
        .prepare(&format!(
            "SELECT block_id,retry_at,{column} FROM found_payload ORDER BY block_id"
        ))
        .unwrap();
    query
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap()
}

fn has_index(connection: &Connection, name: &str) -> bool {
    connection
        .query_row(
            "SELECT COUNT(*) FROM sqlite_schema WHERE type='index' AND name=?1",
            [name],
            |row| row.get::<_, i64>(0),
        )
        .unwrap()
        == 1
}

fn largest() -> String {
    "ab".repeat(47104)
}

#[test]
fn hex_bodies_move_to_bytes_unchanged() {
    let largest = largest();
    let bodies = ["00", "deadbeef", "", largest.as_str()];
    let path = schema_5("payload-layout-up", &bodies);
    let mut connection = super::super::connect(&path, false).unwrap();
    super::super::migrate(&mut connection).unwrap();
    assert_eq!(version(&connection), 7);
    assert!(!holds_hex(&connection).unwrap());
    let moved = rows(&connection, "lower(hex(body))");
    let expected: Vec<_> = bodies
        .iter()
        .enumerate()
        .map(|(index, body)| (index as i64 + 1, index as i64 * 10, body.to_string()))
        .collect();
    assert_eq!(moved, expected);
    let typed: i64 = connection
        .query_row(
            "SELECT COUNT(*) FROM found_payload WHERE typeof(body)<>'blob'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(typed, 0);
    assert!(has_index(&connection, "found_payload_retry"));
    assert!(!has_index(&connection, "found_payload_due"));
}

#[test]
fn schema_4_bodies_move_to_bytes() {
    let path = schema_5("payload-layout-v4", &["00", "beef"]);
    let mut connection = super::super::connect(&path, false).unwrap();
    connection.pragma_update(None, "user_version", 4).unwrap();
    let before = rows(&connection, "body_hex");
    super::super::migrate(&mut connection).unwrap();
    assert_eq!(version(&connection), 7);
    assert_eq!(rows(&connection, "lower(hex(body))"), before);
}

#[test]
fn a_body_that_is_not_hex_keeps_the_schema_5_table_whole() {
    let path = schema_5("payload-layout-bad", &["00", "zz", "ff"]);
    let mut connection = super::super::connect(&path, false).unwrap();
    let before = rows(&connection, "body_hex");
    assert!(super::super::migrate(&mut connection).is_err());
    assert_eq!(version(&connection), 5);
    assert!(holds_hex(&connection).unwrap());
    assert_eq!(rows(&connection, "body_hex"), before);
    assert!(has_index(&connection, "found_payload_due"));
}

#[test]
fn a_move_cut_off_before_its_commit_leaves_the_schema_5_table_whole() {
    let path = schema_5("payload-layout-cut-off", &["00", "beef"]);
    let mut connection = super::super::connect(&path, false).unwrap();
    let before = rows(&connection, "body_hex");
    {
        let transaction = connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .unwrap();
        to_bytes(&transaction).unwrap();
        assert!(!holds_hex(&transaction).unwrap());
    }
    drop(connection);
    let connection = super::super::connect(&path, false).unwrap();
    assert_eq!(version(&connection), 5);
    assert!(holds_hex(&connection).unwrap());
    assert_eq!(rows(&connection, "body_hex"), before);
    assert!(has_index(&connection, "found_payload_due"));
}

#[test]
fn the_downgrade_gives_an_older_pool_the_same_hex_and_the_upgrade_the_same_bytes() {
    let largest = largest();
    let bodies = ["00", "0123456789abcdef", "", largest.as_str()];
    let path = schema_5("payload-layout-down", &bodies);
    let original = {
        let mut connection = super::super::connect(&path, false).unwrap();
        let original = rows(&connection, "body_hex");
        super::super::migrate(&mut connection).unwrap();
        original
    };
    assert_eq!(downgrade(&path).unwrap(), 6);
    assert_eq!(downgrade(&path).unwrap(), 5);
    let connection = super::super::connect(&path, false).unwrap();
    assert_eq!(version(&connection), 5);
    assert!(holds_hex(&connection).unwrap());
    assert_eq!(rows(&connection, "body_hex"), original);
    assert!(has_index(&connection, "found_payload_due"));
    assert!(has_index(&connection, "found_payload_retry"));
    drop(connection);
    let mut again = super::super::connect(&path, false).unwrap();
    super::super::migrate(&mut again).unwrap();
    assert_eq!(version(&again), 7);
    assert_eq!(rows(&again, "lower(hex(body))"), original);
}

#[test]
fn the_downgrade_is_refused_while_a_pool_holds_the_database() {
    let path = schema_5("payload-layout-held", &["00"]);
    {
        let mut connection = super::super::connect(&path, false).unwrap();
        super::super::migrate(&mut connection).unwrap();
    }
    let held = super::super::process_owner::ProcessOwner::acquire(&path).unwrap();
    assert!(downgrade(&path).is_err());
    drop(held);
    assert_eq!(downgrade(&path).unwrap(), 6);
    let connection = super::super::connect(&path, false).unwrap();
    assert_eq!(version(&connection), 6);
}

#[test]
fn a_downgrade_creates_no_database_where_there_is_none() {
    let path = temp_path("payload-layout-missing").join("pool.sqlite");
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    assert!(downgrade(&path).is_err());
    assert!(!path.exists());
}

#[test]
fn a_downgrade_of_a_schema_5_database_is_refused() {
    let path = schema_5("payload-layout-old", &["00"]);
    assert!(downgrade(&path).is_err());
    let connection = super::super::connect(&path, false).unwrap();
    assert_eq!(version(&connection), 5);
    assert_eq!(rows(&connection, "body_hex").len(), 1);
}
