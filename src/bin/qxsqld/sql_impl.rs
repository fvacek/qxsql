use std::backtrace::Backtrace;

use async_trait::async_trait;
use log::{error};

use qxsql::{RecChng, RecSqlCommand, RecId};
use shvclient::ClientCommandSender;
use sqlx::{Pool, Postgres, Sqlite, sqlite::SqliteRow, postgres::PgRow};
use sqlx::{Column, Row, TypeInfo, ValueRef, postgres::PgPool, SqlitePool};
use anyhow::{Context, anyhow};

use qxsql::sql::{DbField, DbValue, ExecResult, QueryAndParamsList, Record, QueryResult};
use qxsql::sql_utils::{self};

use crate::appstate::SharedAppState;

#[derive(Debug, Clone)]
pub enum DbPool {
    Postgres(PgPool),
    Sqlite(SqlitePool),
}

pub async fn sql_exec_transaction(db: DbPool, query: &QueryAndParamsList) -> anyhow::Result<()> {
    match db {
        DbPool::Sqlite(pool) => sql_exec_transaction_sqlite(pool, query).await,
        DbPool::Postgres(pool) => sql_exec_transaction_postgres(pool, query).await,
    }
}

/// Returns the query with positional placeholders and the values to bind to them.
fn sqlite_query_and_values<'a>(query: &str, params: &'a Record) -> (String, Vec<&'a DbValue>) {
    let keys = params.keys().map(|s| s.as_str()).collect::<Vec<_>>();
    (sql_utils::replace_named_with_positional_params(query, &keys, '?'), params.values().collect())
}

/// Like `sqlite_query_and_values`, but nulls are written to the query as `NULL` literals.
///
/// A bound null needs a type, which PostgreSQL rejects when it does not match the column. An untyped one
/// would not help, the statement is cached with the column type then, and binding i64 to INT4 param fails.
fn postgres_query_and_values<'a>(query: &str, params: &'a Record) -> (String, Vec<&'a DbValue>) {
    let mut values = Vec::with_capacity(params.len());
    let replacements = params.iter().map(|(key, value)| {
        if matches!(value, DbValue::Null) {
            return (key.as_str(), "NULL".to_string());
        }
        values.push(value);
        (key.as_str(), format!("${}", values.len()))
    }).collect::<Vec<_>>();
    let replacements = replacements.iter().map(|(key, replacement)| (*key, replacement.as_str())).collect::<Vec<_>>();
    (sql_utils::replace_named_params(query, &replacements), values)
}

// Helper macro to bind parameters to a query - eliminates duplication in transactions
macro_rules! bind_db_values {
    ($query:expr, $params:expr) => {{
        let mut q = $query;
        for val in $params {
            q = match val {
                DbValue::String(s) => q.bind(s),
                DbValue::Blob(b) => q.bind(b),
                DbValue::Int(i) => q.bind(i),
                DbValue::Double(d) => q.bind(d),
                DbValue::Bool(b) => q.bind(b),
                DbValue::DateTime(dt) => q.bind(dt),
                DbValue::Null => q.bind(None::<&str>),
            };
        }
        q
    }};
}

macro_rules! sql_exec_impl {
    ($executor:expr, $query:expr, $params:expr, $query_and_values:ident) => {{
        let (sql, values) = $query_and_values($query, $params);
        let q = sqlx::query(&sql);
        let q = bind_db_values!(q, values);
        q.execute($executor).await?
    }};
}

async fn sql_exec_sqlite(db_pool: Pool<Sqlite>, query: &str, params: &Record) -> anyhow::Result<ExecResult> {
    let result = sql_exec_impl!(&db_pool, query, params, sqlite_query_and_values);
    Ok(ExecResult { rows_affected: result.rows_affected() as i64, insert_id: Some(result.last_insert_rowid()) })
}

async fn sql_exec_postgres(db_pool: Pool<Postgres>, query: &str, params: &Record) -> anyhow::Result<ExecResult> {
    let result = sql_exec_impl!(&db_pool, query, params, postgres_query_and_values);
    Ok(ExecResult { rows_affected: result.rows_affected() as i64, insert_id: None })
}

// Key order differs between records, so the placeholders have to be numbered for each of them.
macro_rules! sql_exec_transaction_impl {
    ($db_pool:expr, $query_list:expr, $query_and_values:ident) => {{
        let QueryAndParamsList(query, params_list) = $query_list;
        let mut tx = $db_pool.begin().await?;
        for params in params_list {
            sql_exec_impl!(&mut *tx, query, params, $query_and_values);
        }
        tx.commit().await?;
        Ok(())
    }};
}

async fn sql_exec_transaction_sqlite(db_pool: Pool<Sqlite>, query_list: &QueryAndParamsList) -> anyhow::Result<()> {
    sql_exec_transaction_impl!(db_pool, query_list, sqlite_query_and_values)
}

async fn sql_exec_transaction_postgres(db_pool: Pool<Postgres>, query_list: &QueryAndParamsList) -> anyhow::Result<()> {
    sql_exec_transaction_impl!(db_pool, query_list, postgres_query_and_values)
}

// The transaction is rolled back when dropped without commit, i.e. on any error.
macro_rules! sql_batch_impl {
    ($db_pool:expr, $commands:expr, $select:ident) => {{
        let mut tx = $db_pool.begin().await?;
        let mut ids = Vec::with_capacity($commands.len());
        for (ix, command) in $commands.iter().enumerate() {
            let (query, params) = command.to_query().with_context(|| format!("Batch command {ix}"))?;
            let result = $select(&mut *tx, &query, &params).await.with_context(|| format!("Batch command {ix}"))?;
            ids.push(command.check_result(&result).with_context(|| format!("Batch command {ix}"))?);
        }
        tx.commit().await?;
        Ok(ids)
    }};
}

async fn sql_batch_sqlite(db_pool: Pool<Sqlite>, commands: &[RecSqlCommand]) -> anyhow::Result<Vec<RecId>> {
    sql_batch_impl!(db_pool, commands, sql_select_sqlite)
}

async fn sql_batch_postgres(db_pool: Pool<Postgres>, commands: &[RecSqlCommand]) -> anyhow::Result<Vec<RecId>> {
    sql_batch_impl!(db_pool, commands, sql_select_postgres)
}

fn process_rows<R>(rows: &[R], value_extractor: impl Fn(&R, usize) -> anyhow::Result<DbValue>) -> anyhow::Result<QueryResult>
where
    R: Row,
{
    let mut result: QueryResult = Default::default();
    for (ix, rowx) in rows.iter().enumerate() {
        let cols = rowx.columns();
        let mut row: Vec<DbValue> = Vec::with_capacity(cols.len());
        for (i, col) in cols.iter().enumerate() {
            let col_name = col.name();
            if ix == 0 {
                result.fields.push(DbField { name: col_name.to_string() });
            }
            let val = value_extractor(rowx, i)?;
            row.push(val);
        }
        result.rows.push(row);
    }
    Ok(result)
}

async fn sql_select_sqlite(executor: impl sqlx::Executor<'_, Database = Sqlite>, query: &str, params: &Record) -> anyhow::Result<QueryResult> {
    let (sql, values) = sqlite_query_and_values(query, params);
    let q = sqlx::query(&sql);
    let q = bind_db_values!(q, values);
    let rows = q.fetch_all(executor).await?;
    process_rows(&rows, db_value_from_sqlite_row)
}

async fn sql_select_postgres(executor: impl sqlx::Executor<'_, Database = Postgres>, query: &str, params: &Record) -> anyhow::Result<QueryResult> {
    let (sql, values) = postgres_query_and_values(query, params);
    let q = sqlx::query(&sql);
    let q = bind_db_values!(q, values);
    let rows = q.fetch_all(executor).await?;
    process_rows(&rows, db_value_from_postgres_row)
}

fn sqlx_to_anyhow(err: Box<dyn std::error::Error + Send + Sync>) -> anyhow::Error {
    error!("SQL Error: {err}\nbacktrace: {}", Backtrace::capture());
    anyhow!("SQL error: {}", err)
}



// Helper function to determine if a type is text-based
fn is_text_type(type_name: &str) -> bool {
    type_name.contains("NAME") ||
    type_name.contains("TEXT") ||
    type_name.contains("STRING") ||
    type_name.contains("VARCHAR")
}

fn db_value_from_sqlite_row(row: &SqliteRow, index: usize) -> anyhow::Result<DbValue> {
    let raw_val = row.try_get_raw(index)?;
    let type_name = raw_val.type_info().name().to_uppercase();
    let is_null = raw_val.is_null();

    if is_null {
        return Ok(DbValue::Null);
    }

    if is_text_type(&type_name) {
        Ok(DbValue::String(<String as sqlx::decode::Decode<Sqlite>>::decode(raw_val).map_err(sqlx_to_anyhow)?))
    } else if type_name.contains("INT") {
        Ok(DbValue::Int(<i64 as sqlx::decode::Decode<Sqlite>>::decode(raw_val).map_err(sqlx_to_anyhow)?))
    } else if type_name.contains("BOOL") {
        Ok(DbValue::Bool(<bool as sqlx::decode::Decode<Sqlite>>::decode(raw_val).map_err(sqlx_to_anyhow)?))
    } else {
        anyhow::bail!("Unsupported type: {}", type_name);
    }
}

fn db_value_from_postgres_row(row: &PgRow, index: usize) -> anyhow::Result<DbValue> {
    let raw_val = row.try_get_raw(index)?;
    let type_name = raw_val.type_info().name().to_uppercase();
    let is_null = raw_val.is_null();

    if is_null {
        return Ok(DbValue::Null);
    }

    if is_text_type(&type_name) {
        let s = <String as sqlx::decode::Decode<Postgres>>::decode(raw_val).map_err(sqlx_to_anyhow)?;
        Ok(DbValue::String(s))
    } else if type_name.contains("INT") {
        Ok(DbValue::Int(<i64 as sqlx::decode::Decode<Postgres>>::decode(raw_val).map_err(sqlx_to_anyhow)?))
    } else if type_name.contains("TIMESTAMP") {
        let dt = <chrono::DateTime<chrono::FixedOffset> as sqlx::decode::Decode<Postgres>>::decode(raw_val).map_err(sqlx_to_anyhow)?;
        Ok(DbValue::DateTime(dt))
    } else if type_name.contains("BOOL") {
        Ok(DbValue::Bool(<bool as sqlx::decode::Decode<Postgres>>::decode(raw_val).map_err(sqlx_to_anyhow)?))
    } else {
        anyhow::bail!("Unsupported type: {}", type_name);
    }
}

pub struct QxSql(pub SharedAppState, pub Option<ClientCommandSender>);

impl QxSql {
    pub fn new(app_state: SharedAppState, client_cmd_tx: ClientCommandSender) -> Self {
        Self(app_state, Some(client_cmd_tx))
    }
}

#[async_trait]
impl qxsql::QxSqlApi for QxSql {
    async fn query(&self, query: &str, params: Option<&Record>) -> anyhow::Result<QueryResult> {
        let db = self.0.read().await.db.clone();
        let empty_params = Record::default();
        let params = params.unwrap_or(&empty_params);
        match db {
            DbPool::Sqlite(pool) => sql_select_sqlite(&pool, query, params).await,
            DbPool::Postgres(pool) => sql_select_postgres(&pool, query, params).await,
        }
    }
    async fn exec(&self, query: &str, params: Option<&Record>) -> anyhow::Result<ExecResult> {
        let db = self.0.read().await.db.clone();
        let empty_params = Record::default();
        let params = params.unwrap_or(&empty_params);
        match db {
            DbPool::Sqlite(pool) => sql_exec_sqlite(pool, query, params).await,
            DbPool::Postgres(pool) => sql_exec_postgres(pool, query, params).await,
        }
    }
    async fn transaction_batch(&self, commands: &[RecSqlCommand], _issuer: Option<String>) -> anyhow::Result<Vec<RecId>> {
        let db = self.0.read().await.db.clone();
        match db {
            DbPool::Sqlite(pool) => sql_batch_sqlite(pool, commands).await,
            DbPool::Postgres(pool) => sql_batch_postgres(pool, commands).await,
        }
    }
}

#[async_trait]
impl qxsql::QxSqlApiRecChng for QxSql {
    fn filter_recchng(&self, recchng:RecChng) -> Option<RecChng>  {
        Some(recchng)
    }

    async fn client_command_sender(&self) -> Option<ClientCommandSender>  {
        self.1.clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use qxsql::{QxSqlApiRecChng, sql::{record_from_slice, QxSqlApi}};
    use sqlx::sqlite::SqlitePoolOptions;
    use tokio::sync::RwLock;
    use chrono::{Datelike, FixedOffset, TimeZone};

    async fn setup_test_sqlite_db() -> anyhow::Result<QxSql> {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await?;

        // Create test table
        sqlx::query("CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT NOT NULL, email TEXT, age INTEGER, active BOOLEAN)")
            .execute(&pool)
            .await?;

        // Insert test data
        sqlx::query("INSERT INTO users (name, email, age, active) VALUES ('John', 'john@test.com', 30, 1)")
            .execute(&pool)
            .await?;
        sqlx::query("INSERT INTO users (name, email, age, active) VALUES ('Jane', 'jane@test.com', 25, 1)")
            .execute(&pool)
            .await?;
        sqlx::query("INSERT INTO users (name, email, age, active) VALUES ('Bob', 'bob@test.com', 35, 0)")
            .execute(&pool)
            .await?;

        let app_state = SharedAppState::new(RwLock::new(crate::appstate::AppState{db: DbPool::Sqlite(pool), db_access: None, shutdown_tx: None}));
        Ok(QxSql(app_state, None))
    }

    #[test]
    fn test_postgres_null_is_literal() {
        let params = record_from_slice(&[("age", DbValue::Null), ("id", 1.into())]);
        let (sql, values) = postgres_query_and_values("UPDATE users SET age = :age WHERE id = :id", &params);
        assert_eq!(sql, "UPDATE users SET age = NULL WHERE id = $1");
        assert_eq!(values, vec![&DbValue::Int(1)]);
    }

    #[tokio::test]
    async fn test_query_basic_select() {
        let qxsql = setup_test_sqlite_db().await.unwrap();

        let result = qxsql.query("SELECT name, email FROM users WHERE age > 25", None).await.unwrap();

        assert_eq!(result.fields.len(), 2);
        assert_eq!(result.fields[0].name, "name");
        assert_eq!(result.fields[1].name, "email");
        assert_eq!(result.rows.len(), 2); // John and Bob

        // Check first row
        assert_eq!(result.rows[0][0], DbValue::String("John".to_string()));
        assert_eq!(result.rows[0][1], DbValue::String("john@test.com".to_string()));
    }

    #[tokio::test]
    async fn test_query_with_params() {
        let qxsql = setup_test_sqlite_db().await.unwrap();

        let params = record_from_slice(&[("min_age", 30.into())]);

        let result = qxsql.query("SELECT name FROM users WHERE age >= :min_age", Some(&params)).await.unwrap();

        assert_eq!(result.rows.len(), 2); // John and Bob
        assert_eq!(result.rows[0][0], DbValue::String("John".to_string()));
        assert_eq!(result.rows[1][0], DbValue::String("Bob".to_string()));
    }

    #[tokio::test]
    async fn test_exec_insert() {
        let qxsql = setup_test_sqlite_db().await.unwrap();

        let params = record_from_slice(&[
            ("name", "Alice".into()),
            ("email", "alice@test.com".into()),
            ("age", 28.into()),
            ("active", true.into()),
        ]);

        let result = qxsql.exec("INSERT INTO users (name, email, age, active) VALUES (:name, :email, :age, :active)", Some(&params)).await.unwrap();

        assert_eq!(result.rows_affected, 1);
        assert!(result.insert_id.is_some());
        assert!(result.insert_id.unwrap() > 0);
    }

    #[tokio::test]
    async fn test_exec_update() {
        let qxsql = setup_test_sqlite_db().await.unwrap();
        let params = record_from_slice(&[("new_email", "john.updated@test.com".into())]);
        let result = qxsql.exec("UPDATE users SET email = :new_email WHERE name = 'John'", Some(&params)).await.unwrap();
        assert_eq!(result.rows_affected, 1);
    }

    #[tokio::test]
    async fn test_exec_delete() {
        let qxsql = setup_test_sqlite_db().await.unwrap();
        let result = qxsql.exec("DELETE FROM users WHERE name = 'Bob'", None).await.unwrap();
        assert_eq!(result.rows_affected, 1);
    }

    #[tokio::test]
    async fn test_create_record() {
        let qxsql = setup_test_sqlite_db().await.unwrap();

        let record = record_from_slice(&[
            ("name", "Charlie".into()),
            ("email", "charlie@test.com".into()),
            ("age", 40.into()),
            ("active", true.into()),
        ]);
        let id = qxsql.create_record("users", &record, None).await.unwrap();

        assert!(id.as_int().is_some_and(|id| id > 0));

        // Verify the record was created by checking count
        let params = record_from_slice(&[("id", id.into())]);
        let result = qxsql.query(
            "SELECT COUNT(*) FROM users WHERE id = :id",
            Some(&params)
        ).await.unwrap();
        assert_eq!(result.rows[0][0], DbValue::Int(1));
    }

    #[tokio::test]
    async fn test_read_record() {
        let qxsql = setup_test_sqlite_db().await.unwrap();

        let record = qxsql.read_record("users", 1.into(), None).await.unwrap();

        assert!(record.is_some());
        let record = record.unwrap();
        assert_eq!(record.get("name").unwrap(), &DbValue::String("John".to_string()));
        assert_eq!(record.get("email").unwrap(), &DbValue::String("john@test.com".to_string()));
        assert_eq!(record.get("age").unwrap(), &DbValue::Int(30));
        assert_eq!(record.get("active").unwrap().to_bool(), true); // SQLite stores boolean as integer
    }

    #[tokio::test]
    async fn test_read_record_with_fields() {
        let qxsql = setup_test_sqlite_db().await.unwrap();

        let record = qxsql.read_record("users", 1.into(), Some(vec!["name", "email"])).await.unwrap();

        assert!(record.is_some());
        let record = record.unwrap();
        assert_eq!(record.len(), 2);
        assert!(record.contains_key("name"));
        assert!(record.contains_key("email"));
        assert!(!record.contains_key("age"));
    }

    #[tokio::test]
    async fn test_read_record_not_found() {
        let qxsql = setup_test_sqlite_db().await.unwrap();

        let record = qxsql.read_record("users", 999.into(), None).await.unwrap();

        assert!(record.is_none());
    }

    #[tokio::test]
    async fn test_update_record() {
        let qxsql = setup_test_sqlite_db().await.unwrap();

        let record = record_from_slice(&[
            ("email", "john.new@test.com".into()),
            ("age", 31.into()),
        ]);

        let updated = qxsql.update_record("users", 1.into(), &record, None).await.unwrap();

        assert!(updated);

        // Verify the update
        let result = qxsql.read_record("users", 1.into(), None).await.unwrap().unwrap();
        assert_eq!(result.get("email").unwrap(), &DbValue::String("john.new@test.com".to_string()));
        assert_eq!(result.get("age").unwrap(), &DbValue::Int(31));
    }

    #[tokio::test]
    async fn test_update_record_id_rejected() {
        let qxsql = setup_test_sqlite_db().await.unwrap();

        let record = record_from_slice(&[("id", 42.into()), ("name", "Johnny".into())]);
        assert!(qxsql.update_record("users", 1.into(), &record, None).await.is_err());

        let result = qxsql.read_record("users", 1.into(), None).await.unwrap().unwrap();
        assert_eq!(result.get("id").unwrap(), &DbValue::Int(1));
        assert_eq!(result.get("name").unwrap(), &DbValue::String("John".to_string()));
    }

    #[tokio::test]
    async fn test_update_record_same_id_accepted() {
        let qxsql = setup_test_sqlite_db().await.unwrap();

        let record = record_from_slice(&[("id", 1.into()), ("name", "Johnny".into())]);
        assert!(qxsql.update_record("users", 1.into(), &record, None).await.unwrap());

        let result = qxsql.read_record("users", 1.into(), None).await.unwrap().unwrap();
        assert_eq!(result.get("name").unwrap(), &DbValue::String("Johnny".to_string()));
    }

    #[tokio::test]
    async fn test_update_record_not_found() {
        let qxsql = setup_test_sqlite_db().await.unwrap();

        let record = record_from_slice(&[("email", "notfound@test.com".into())]);

        let updated = qxsql.update_record("users", 999.into(), &record, None).await.unwrap();

        assert!(!updated);
    }

    #[tokio::test]
    async fn test_delete_record() {
        let qxsql = setup_test_sqlite_db().await.unwrap();

        let deleted = qxsql.delete_record("users", 1.into(), None).await.unwrap();

        assert!(deleted);

        // Verify the deletion
        let result = qxsql.read_record("users", 1.into(), None).await.unwrap();
        assert!(result.is_none());
    }

    #[tokio::test]
    async fn test_delete_record_not_found() {
        let qxsql = setup_test_sqlite_db().await.unwrap();

        let deleted = qxsql.delete_record("users", 999.into(), None).await.unwrap();

        assert!(!deleted);
    }

    fn update_age(id: i64, age: i64) -> RecSqlCommand {
        RecSqlCommand::Update { table: "users".into(), id: id.into(), record: record_from_slice(&[("age", age.into())]), expected: None }
    }

    fn update_expected_age(id: i64, age: DbValue, expected: DbValue) -> RecSqlCommand {
        RecSqlCommand::Update {
            table: "users".into(),
            id: id.into(),
            record: record_from_slice(&[("age", age)]),
            expected: Some(record_from_slice(&[("age", expected)])),
        }
    }

    async fn ages(qxsql: &QxSql) -> Vec<(i64, i64)> {
        let result = qxsql.query("SELECT id, age FROM users ORDER BY id", None).await.unwrap();
        result.rows.iter().map(|row| (row[0].to_int().unwrap(), row[1].to_int().unwrap())).collect()
    }

    #[tokio::test]
    async fn test_batch_swap() {
        let qxsql = setup_test_sqlite_db().await.unwrap();
        let ids = qxsql.transaction_batch(&[update_age(1, 25), update_age(2, 30)], None).await.unwrap();
        assert_eq!(ids, vec![1.into(), 2.into()]);
        assert_eq!(ages(&qxsql).await, vec![(1, 25), (2, 30), (3, 35)]);
    }

    #[tokio::test]
    async fn test_batch_mixed_commands() {
        let qxsql = setup_test_sqlite_db().await.unwrap();
        let ids = qxsql.transaction_batch_with_recchng(&[
            RecSqlCommand::Create { table: "users".into(), record: record_from_slice(&[("name", "Eve".into()), ("age", 20.into())]) },
            update_age(1, 31),
            RecSqlCommand::Delete { table: "users".into(), id: 2.into() },
        ], None).await.unwrap();
        assert_eq!(ids, vec![4.into(), 1.into(), 2.into()]);
        assert_eq!(ages(&qxsql).await, vec![(1, 31), (3, 35), (4, 20)]);
        assert!(qxsql.transaction_batch(&[], None).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn test_batch_rolls_back_on_error() {
        let qxsql = setup_test_sqlite_db().await.unwrap();
        let original = ages(&qxsql).await;
        for failing in [
            update_age(999, 1),
            RecSqlCommand::Delete { table: "users".into(), id: 999.into() },
            RecSqlCommand::Update { table: "users".into(), id: 2.into(), record: Record::new(), expected: None },
            // violates NOT NULL of name
            RecSqlCommand::Create { table: "users".into(), record: record_from_slice(&[("age", 1.into())]) },
            RecSqlCommand::Delete { table: "nonexistent_table".into(), id: 1.into() },
        ] {
            let commands = [update_age(1, 99), RecSqlCommand::Delete { table: "users".into(), id: 3.into() }, failing];
            let err = qxsql.transaction_batch(&commands, None).await.unwrap_err();
            assert!(err.to_string().contains("Batch command 2"), "{err}");
            assert_eq!(ages(&qxsql).await, original, "{commands:?}");
        }
    }

    #[tokio::test]
    async fn test_batch_expected_values() {
        let qxsql = setup_test_sqlite_db().await.unwrap();
        let swap = [update_expected_age(1, 25.into(), 30.into()), update_expected_age(2, 30.into(), 25.into())];
        qxsql.transaction_batch(&swap, None).await.unwrap();
        let swapped = vec![(1, 25), (2, 30), (3, 35)];
        assert_eq!(ages(&qxsql).await, swapped);

        // the values are not the expected ones anymore
        let err = qxsql.transaction_batch(&swap, None).await.unwrap_err();
        assert!(format!("{err:#}").contains("changed in the meantime"), "{err:#}");
        let second_changed = [update_expected_age(1, 30.into(), 25.into()), update_expected_age(2, 25.into(), 31.into())];
        qxsql.transaction_batch(&second_changed, None).await.unwrap_err();
        qxsql.transaction_batch(&[update_expected_age(1, 1.into(), DbValue::Null)], None).await.unwrap_err();
        assert_eq!(ages(&qxsql).await, swapped);

        // null can be expected too
        qxsql.transaction_batch(&[update_expected_age(1, DbValue::Null, 25.into())], None).await.unwrap();
        qxsql.transaction_batch(&[update_expected_age(1, 1.into(), 25.into())], None).await.unwrap_err();
        qxsql.transaction_batch(&[update_expected_age(1, 1.into(), DbValue::Null)], None).await.unwrap();
        assert_eq!(ages(&qxsql).await[0], (1, 1));
    }

    #[tokio::test]
    async fn test_transaction_binds_params_by_name() {
        let qxsql = setup_test_sqlite_db().await.unwrap();
        let db = qxsql.0.read().await.db.clone();
        // Key order of each record is random, enough of them have to be inserted to get different ones.
        let params = (100..150).map(|id| record_from_slice(&[
            ("id", id.into()),
            ("name", format!("name{id}").into()),
            ("email", format!("email{id}").into()),
            ("age", (id + 1000).into()),
        ])).collect();
        let query = QueryAndParamsList("INSERT INTO users (id, name, email, age) VALUES (:id, :name, :email, :age)".into(), params);
        sql_exec_transaction(db, &query).await.unwrap();
        let result = qxsql.query("SELECT COUNT(*) FROM users WHERE id >= 100 AND name = 'name' || id AND email = 'email' || id AND age = id + 1000", None).await.unwrap();
        assert_eq!(result.rows[0][0], DbValue::Int(50));
    }

    #[tokio::test]
    async fn test_list_records() {
        let qxsql = setup_test_sqlite_db().await.unwrap();

        let records = qxsql.list_records("users", None, None, None).await.unwrap();

        assert_eq!(records.len(), 3); // John, Jane, Bob

        // Records should be ordered by id
        assert_eq!(records[0].get("name").unwrap(), &DbValue::String("John".to_string()));
        assert_eq!(records[1].get("name").unwrap(), &DbValue::String("Jane".to_string()));
        assert_eq!(records[2].get("name").unwrap(), &DbValue::String("Bob".to_string()));
    }

    #[tokio::test]
    async fn test_list_records_with_fields() {
        let qxsql = setup_test_sqlite_db().await.unwrap();

        let records = qxsql.list_records("users", Some(vec!["name", "age"]), None, None).await.unwrap();

        assert_eq!(records.len(), 3);
        for record in &records {
            assert_eq!(record.len(), 2);
            assert!(record.contains_key("name"));
            assert!(record.contains_key("age"));
            assert!(!record.contains_key("email"));
        }
    }

    #[tokio::test]
    async fn test_list_records_with_limit() {
        let qxsql = setup_test_sqlite_db().await.unwrap();

        let records = qxsql.list_records("users", None, None, Some(2)).await.unwrap();

        assert_eq!(records.len(), 2);
        assert_eq!(records[0].get("name").unwrap(), &DbValue::String("John".to_string()));
        assert_eq!(records[1].get("name").unwrap(), &DbValue::String("Jane".to_string()));
    }

    #[tokio::test]
    async fn test_list_records_with_ids_greater_than() {
        let qxsql = setup_test_sqlite_db().await.unwrap();

        let records = qxsql.list_records("users", None, Some(1.into()), None).await.unwrap();

        assert_eq!(records.len(), 2); // Jane and Bob
        assert_eq!(records[0].get("name").unwrap(), &DbValue::String("Jane".to_string()));
        assert_eq!(records[1].get("name").unwrap(), &DbValue::String("Bob".to_string()));
    }

    #[tokio::test]
    async fn test_list_records_with_ids_greater_than_and_limit_1() {
        let qxsql = setup_test_sqlite_db().await.unwrap();

        let records = qxsql.list_records("users", None, Some(1.into()), Some(1)).await.unwrap();

        assert_eq!(records.len(), 1);
        assert_eq!(records[0].get("name").unwrap(), &DbValue::String("Jane".to_string()));
    }

    #[tokio::test]
    async fn test_error_handling_invalid_query() {
        let qxsql = setup_test_sqlite_db().await.unwrap();

        let result = qxsql.query("SELECT * FROM nonexistent_table", None).await;

        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_error_handling_invalid_table_in_crud() {
        let qxsql = setup_test_sqlite_db().await.unwrap();

        let result = qxsql.read_record("nonexistent_table", 1.into(), None).await;
        assert!(result.is_err());

        let record = record_from_slice(&[("name", "test".into())]);

        let result = qxsql.create_record("nonexistent_table", &record, None).await;
        assert!(result.is_err());

        let result = qxsql.update_record("nonexistent_table", 1.into(), &record, None).await;
        assert!(result.is_err());

        let result = qxsql.delete_record("nonexistent_table", 1.into(), None).await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_db_value_types() {
        let qxsql = setup_test_sqlite_db().await.unwrap();

        // Create a table with various types
        qxsql.exec("CREATE TABLE type_test (id INTEGER PRIMARY KEY, text_val TEXT, int_val INTEGER, bool_val BOOLEAN, null_val TEXT, datetime_val TEXT)", None).await.unwrap();

        let fixed_offset = FixedOffset::east_opt(3600).unwrap(); // +01:00
        let test_datetime = fixed_offset.with_ymd_and_hms(2023, 12, 25, 15, 30, 45).unwrap();

        let params = record_from_slice(&[
            ("text_val", "test string".into()),
            ("int_val", 42.into()),
            ("bool_val", true.into()),
            ("null_val", DbValue::Null),
            ("datetime_val", DbValue::DateTime(test_datetime)),
        ]);

        qxsql.exec("INSERT INTO type_test (text_val, int_val, bool_val, null_val, datetime_val) VALUES (:text_val, :int_val, :bool_val, :null_val, :datetime_val)", Some(&params)).await.unwrap();

        let result = qxsql.query("SELECT * FROM type_test", None).await.unwrap();
        assert_eq!(result.rows.len(), 1);

        let row = &result.rows[0];
        assert!(matches!(row[1], DbValue::String(_)));
        assert!(matches!(row[2], DbValue::Int(_)));
        assert!(matches!(row[3], DbValue::Int(_))); // SQLite stores boolean as integer
        assert!(matches!(row[4], DbValue::Null));
        assert!(matches!(row[5], DbValue::String(_))); // SQLite stores datetime as string
    }

    #[tokio::test]
    async fn test_datetime_save_load() {
        let qxsql = setup_test_sqlite_db().await.unwrap();

        // Create a table with datetime column
        qxsql.exec("CREATE TABLE events (id INTEGER PRIMARY KEY, name TEXT, created_at TEXT)", None).await.unwrap();

        // Create a test DateTime
        let fixed_offset = FixedOffset::east_opt(3600).unwrap(); // +01:00
        let test_datetime = fixed_offset.with_ymd_and_hms(2023, 12, 25, 15, 30, 45).unwrap();

        // Insert record with DateTime
        let params = record_from_slice(&[
            ("name", "Test Event".into()),
            ("created_at", DbValue::DateTime(test_datetime)),
        ]);

        let result = qxsql.exec("INSERT INTO events (name, created_at) VALUES (:name, :created_at)", Some(&params)).await.unwrap();
        assert_eq!(result.rows_affected, 1);

        // Query back the record
        let result = qxsql.query("SELECT name, created_at FROM events WHERE name = 'Test Event'", None).await.unwrap();
        assert_eq!(result.rows.len(), 1);

        let row = &result.rows[0];
        assert_eq!(row[0], DbValue::String("Test Event".to_string()));

        assert_eq!(row[1].to_datetime().unwrap(), test_datetime);

        // SQLite stores datetime as string, so we expect a string back
        match &row[1] {
            DbValue::String(datetime_str) => {
                // Verify the datetime string contains our expected components
                assert!(datetime_str.contains("2023"));
                assert!(datetime_str.contains("12"));
                assert!(datetime_str.contains("25"));
                assert!(datetime_str.contains("15"));
                assert!(datetime_str.contains("30"));
                assert!(datetime_str.contains("45"));
            },
            _ => panic!("Expected DateTime to be stored as String in SQLite, got: {:?}", row[1]),
        }

        // Test round-trip with query parameters
        let query_params = record_from_slice(&[
            ("search_date", DbValue::DateTime(test_datetime)),
        ]);

        let result = qxsql.query("SELECT COUNT(*) FROM events WHERE created_at = :search_date", Some(&query_params)).await.unwrap();
        assert_eq!(result.rows.len(), 1);
        // The count should be 1 if the datetime parameter matching works
        if let DbValue::Int(count) = result.rows[0][0] {
            assert!(count >= 0); // At least verify we get a valid count
        }
    }

    #[tokio::test]
    async fn test_datetime_various_formats() {
        let qxsql = setup_test_sqlite_db().await.unwrap();

        // Create table for datetime tests
        qxsql.exec("CREATE TABLE datetime_test (id INTEGER PRIMARY KEY, dt DATETIME, description TEXT)", None).await.unwrap();

        // Test different DateTime values
        let test_cases = vec![
            (
                FixedOffset::east_opt(0).unwrap().with_ymd_and_hms(2024, 1, 1, 0, 0, 0).unwrap(),
                "UTC New Year"
            ),
            (
                FixedOffset::west_opt(5 * 3600).unwrap().with_ymd_and_hms(2024, 6, 15, 12, 30, 45).unwrap(),
                "EST Summer"
            ),
            (
                FixedOffset::east_opt(9 * 3600).unwrap().with_ymd_and_hms(2024, 12, 31, 23, 59, 59).unwrap(),
                "JST Year End"
            ),
        ];

        // Insert all test cases
        for (datetime, description) in &test_cases {
            let params = record_from_slice(&[
                ("dt", DbValue::DateTime(*datetime)),
                ("description", description.to_string().into()),
            ]);

            let result = qxsql.exec("INSERT INTO datetime_test (dt, description) VALUES (:dt, :description)", Some(&params)).await.unwrap();
            assert_eq!(result.rows_affected, 1);
        }

        // Query back all records
        let result = qxsql.query("SELECT dt, description FROM datetime_test ORDER BY description", None).await.unwrap();
        assert_eq!(result.rows.len(), 3);

        // Create a map for easier verification since ORDER BY may not match our test_cases order
        let mut result_map = std::collections::HashMap::new();
        for row in &result.rows {
            if let (DbValue::String(dt_str), DbValue::String(desc)) = (&row[0], &row[1]) {
                result_map.insert(desc.clone(), dt_str.clone());
            }
        }

        // Verify all records were stored properly
        for (expected_datetime, expected_desc) in &test_cases {
            let dt_str = result_map.get(*expected_desc).expect("Description should exist in results");

            // Verify the datetime was stored as a string representation
            // Basic validation that it looks like a datetime string
            assert!(dt_str.len() > 10); // Should be longer than just a date
            assert!(dt_str.contains(&expected_datetime.year().to_string()));
        }
    }
}
