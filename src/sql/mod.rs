use anyhow::anyhow;
use async_trait::async_trait;
use chrono::FixedOffset;
use serde::{Deserialize, Serialize};
use shvproto::{RpcValue, from_rpcvalue};
use std::collections::{HashMap};

#[cfg(feature = "recchng")]
pub mod recchng;

pub const QUERY_PARAMS: &str = "[s:query,{s|i|b|t|n}:params]";
pub const QUERY_RESULT: &str = "{{s:name}:fields,[[s|i|b|t|n]]:rows}";
pub const EXEC_PARAMS: &str = "[s:query,{s|i|b|t|n}:params]";
pub const EXEC_RESULT: &str = "{i:rows_affected,i|n:insert_id}";
pub const TRANSACTION_PARAMS: &str = "[s:query,[[s|i|b|t|n]]:params]";
pub const TRANSACTION_RESULT: &str = "n";
pub const LIST_PARAMS: &str = "{s:table,[s]|n:fields,i|s|n:ids_above,i|n:limit}";
pub const LIST_RESULT: &str = "[{s|i|b|t|n}]";
pub const CREATE_PARAMS: &str = "{s:table,{s|i|b|t|n}:record}";
pub const CREATE_RESULT: &str = "i|s";
pub const READ_PARAMS: &str = "{s:table,i|s:id,{s}|n:fields}";
pub const READ_RESULT: &str = "{s|i|b|t|n}|n";
pub const UPDATE_PARAMS: &str = "{s:table,i|s:id,{s|i|b|t|n}:record}";
pub const UPDATE_RESULT: &str = "b";
pub const DELETE_PARAMS: &str = "{s:table,i|s:id}";
pub const DELETE_RESULT: &str = "b";
pub const TRANSACTION_BATCH_PARAMS: &str = "{[{{s:table,{s|i|b|t|n}:record}|n:Create,{s:table,i|s:id,{s|i|b|t|n}:record,{s|i|b|t|n}|n:expected}|n:Update,{s:table,i|s:id}|n:Delete}]:commands,s|n:issuer}";
pub const TRANSACTION_BATCH_RESULT: &str = "[i|s]";

#[async_trait]
pub trait QxSqlApi: Send + Sync {
    async fn query(&self, query: &str, params: Option<&Record>) -> anyhow::Result<QueryResult>;
    async fn exec(&self, query: &str, params: Option<&Record>) -> anyhow::Result<ExecResult>;

    async fn list_records(
        &self,
        table: &str,
        fields: Option<Vec<&str>>,
        ids_above: Option<RecId>,
        limit: Option<i64>,
    ) -> anyhow::Result<Vec<Record>> {
        list_one_or_more_records(
            self,
            table,
            fields,
            ids_above.map(IdFilter::Above),
            limit,
        )
        .await
    }
    /// The `issuer` of `create_record`, `update_record` and `delete_record` is for implementations forwarding
    /// the call to a remote `sql` node, which emits `recchng` with it. The default ones execute SQL and ignore it,
    /// see `QxSqlApiRecChng` for the variants emitting `recchng`.
    async fn create_record(&self, table: &str, record: &Record, _issuer: Option<String>) -> anyhow::Result<RecId> {
        let query = insert_query(table, record);
        let result = self.query(&query, Some(record)).await?;
        returned_id(&result)?.ok_or_else(|| anyhow!("Insert should return an ID"))
    }
    async fn read_record(
        &self,
        table: &str,
        id: RecId,
        fields: Option<Vec<&str>>,
    ) -> anyhow::Result<Option<Record>> {
        let records =
            list_one_or_more_records(self, table, fields, Some(IdFilter::Equal(id)), Some(1))
                .await?;
        Ok(records.into_iter().next())
    }
    async fn update_record(&self, table: &str, id: RecId, record: &Record, _issuer: Option<String>) -> anyhow::Result<bool> {
        let (query, params) = update_query(table, id, record, None)?;
        self.exec(&query, Some(&params))
            .await
            .map(|exec_result| exec_result.rows_affected == 1)
    }
    async fn delete_record(&self, table: &str, id: RecId, _issuer: Option<String>) -> anyhow::Result<bool> {
        let (query, params) = delete_query(table, id);
        self.exec(&query, Some(&params))
            .await
            .map(|exec_result| exec_result.rows_affected == 1)
    }
    /// Executes all the commands in order in a single transaction, returns the record ID for each of them.
    ///
    /// Nothing is changed when any command fails, `Update` or `Delete` of a record which does not exist is a failure too,
    /// as well as `Update` of a record which does not have the `expected` values.
    ///
    /// There is no default implementation, since `query` and `exec` calls need not share a DB connection.
    /// Implementations executing SQL should run [`RecSqlCommand::to_query`] of each command in the transaction
    /// and check its result by [`RecSqlCommand::check_result`] before the commit.
    /// The `issuer` has the same meaning as in `create_record`.
    async fn transaction_batch(&self, commands: &[RecSqlCommand], issuer: Option<String>) -> anyhow::Result<Vec<RecId>>;
}

fn insert_query(table: &str, record: &Record) -> String {
    let keys = record
        .keys()
        .map(|k| k.to_string())
        .collect::<Vec<_>>()
        .join(", ");
    let vals = record
        .keys()
        .map(|k| format!(":{k}"))
        .collect::<Vec<_>>()
        .join(", ");
    format!("INSERT INTO {table} ({keys}) VALUES ({vals}) RETURNING id")
}

/// The record is updated only if it still has the `expected` values.
fn update_query(table: &str, id: RecId, record: &Record, expected: Option<&Record>) -> anyhow::Result<(String, Record)> {
    let id: DbValue = id.into();
    if let Some(record_id) = record.get("id") && *record_id != id {
        return Err(anyhow!("Record ID cannot be updated"));
    }
    let key_vals = record
        .keys()
        .filter(|k| *k != "id")
        .map(|k| format!("{k} = :{k}"))
        .collect::<Vec<_>>()
        .join(", ");
    if key_vals.is_empty() {
        return Err(anyhow!("Nothing to update"));
    }
    let mut params = record.clone();
    params.insert("id".to_string(), id);
    let mut query = format!("UPDATE {table} SET {key_vals} WHERE id = :id");
    for (key, value) in expected.into_iter().flatten() {
        if *value == DbValue::Null {
            query.push_str(&format!(" AND {key} IS NULL"));
        } else {
            // the same column can be in the record too
            let param = format!("expected__{key}");
            query.push_str(&format!(" AND {key} = :{param}"));
            params.insert(param, value.clone());
        }
    }
    Ok((query, params))
}

fn delete_query(table: &str, id: RecId) -> (String, Record) {
    (format!("DELETE FROM {table} WHERE id = :id"), record_from_slice(&[("id", id.into())]))
}

/// ID returned by a `RETURNING id` statement, `None` if no row was affected.
fn returned_id(result: &QueryResult) -> anyhow::Result<Option<RecId>> {
    match result.value(0, 0) {
        None => Ok(None),
        Some(DbValue::Int(id)) => Ok(Some(RecId::Int(*id))),
        Some(DbValue::String(id)) => Ok(Some(RecId::String(id.clone()))),
        Some(other) => Err(anyhow!("Statement should return an integer or string ID, got {other:?}")),
    }
}

enum IdFilter {
    /// `id = :id`
    Equal(RecId),
    /// `id > :id`
    Above(RecId),
}

async fn list_one_or_more_records<T: QxSqlApi + ?Sized>(
    sql: &T,
    table: &str,
    fields: Option<Vec<&str>>,
    id_filter: Option<IdFilter>,
    limit: Option<i64>,
) -> anyhow::Result<Vec<Record>> {
    let fields_str = fields.unwrap_or_else(|| vec!["*"]).join(", ");
    let mut qs = format!("SELECT {} FROM {}", fields_str, table);
    let mut params = Record::new();
    if let Some(id_filter) = id_filter {
        let (op, id) = match id_filter {
            IdFilter::Equal(id) => ("=", id),
            IdFilter::Above(id) => (">", id),
        };
        qs.push_str(&format!(" WHERE id {op} :id"));
        params.insert("id".to_string(), id.into());
    }
    qs.push_str(" ORDER BY id");
    if let Some(limit) = limit {
        qs.push_str(&format!(" LIMIT {}", limit));
    }
    let result = sql.query(&qs, Some(&params)).await?;
    Ok((0..result.rows.len())
        .filter_map(|i| result.record(i))
        .collect())
}

pub type DateTime = chrono::DateTime<FixedOffset>;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(untagged)]
pub enum DbValue {
    String(String),
    Blob(Vec<u8>),
    Int(i64),
    Double(f64),
    Bool(bool),
    DateTime(DateTime),
    Null,
}
impl DbValue {
    pub fn current_timestamp() -> Self {
        DbValue::DateTime(chrono::Utc::now().into())
    }
    pub fn to_bool(&self) -> bool {
        match self {
            DbValue::Bool(value) => *value,
            DbValue::Int(value) => *value != 0,
            _ => false,
        }
    }
    pub fn to_int(&self) -> Option<i64> {
        match self {
            DbValue::Int(value) => Some(*value),
            _ => None,
        }
    }
    pub fn to_datetime(&self) -> Option<DateTime> {
        match self {
            DbValue::DateTime(value) => Some(*value),
            DbValue::String(value) => value.parse().ok(),
            _ => None,
        }
    }
    pub fn as_str(&self) -> Option<&str> {
        match self {
            DbValue::String(value) => Some(value.as_str()),
            _ => None,
        }
    }
}
impl From<i32> for DbValue {
    fn from(value: i32) -> Self {
        DbValue::Int(value as i64)
    }
}

impl From<i64> for DbValue {
    fn from(value: i64) -> Self {
        DbValue::Int(value)
    }
}

impl From<f64> for DbValue {
    fn from(value: f64) -> Self {
        DbValue::Double(value)
    }
}

impl From<&[u8]> for DbValue {
    fn from(value: &[u8]) -> Self {
        DbValue::Blob(value.to_vec())
    }
}

impl From<Vec<u8>> for DbValue {
    fn from(value: Vec<u8>) -> Self {
        DbValue::Blob(value)
    }
}

impl From<&str> for DbValue {
    fn from(value: &str) -> Self {
        DbValue::String(value.to_string())
    }
}

impl From<String> for DbValue {
    fn from(value: String) -> Self {
        DbValue::String(value)
    }
}

impl From<bool> for DbValue {
    fn from(value: bool) -> Self {
        DbValue::Bool(value)
    }
}

impl From<()> for DbValue {
    fn from(_value: ()) -> Self {
        DbValue::Null
    }
}

impl From<DateTime> for DbValue {
    fn from(value: DateTime) -> Self {
        DbValue::DateTime(value)
    }
}

impl TryFrom<&RpcValue> for DbValue {
    type Error = String;

    fn try_from(value: &RpcValue) -> Result<Self, Self::Error> {
        match &value.value {
            shvproto::Value::String(s) => Ok(DbValue::String(s.as_ref().clone())),
            shvproto::Value::Int(n) => Ok(DbValue::Int(*n)),
            shvproto::Value::UInt(n) => Ok(DbValue::Int(*n as i64)),
            shvproto::Value::Bool(b) => Ok(DbValue::Bool(*b)),
            shvproto::Value::Null => Ok(DbValue::Null),
            shvproto::Value::DateTime(date_time) => Ok(DbValue::DateTime(date_time.to_chrono_datetime())),
            shvproto::Value::Double(_) => Err("Double value not supported".to_string()),
            shvproto::Value::Decimal(_) => Err("Decimal value not supported".to_string()),
            shvproto::Value::Blob(_) => Err("Blob value not supported".to_string()),
            shvproto::Value::List(_) => Err("List value not supported".to_string()),
            shvproto::Value::Map(_) => Err("Map value not supported".to_string()),
            shvproto::Value::IMap(_) => Err("IMap value not supported".to_string()),
        }
    }
}

pub type Record = HashMap<String, DbValue>;

/// Conversion from a [`DbValue`] into a concrete Rust type, used by the
/// `TryFromRecord` derive macro.  Implement this for your own types if you
/// store them in the database as one of the primitive `DbValue` variants.
pub trait FromDbValue: Sized {
    fn from_db_value(v: DbValue) -> Result<Self, String>;
}

impl FromDbValue for String {
    fn from_db_value(v: DbValue) -> Result<Self, String> {
        match v {
            DbValue::String(s) => Ok(s),
            other => Err(format!("expected String, got {other:?}")),
        }
    }
}

impl FromDbValue for i64 {
    fn from_db_value(v: DbValue) -> Result<Self, String> {
        match v {
            DbValue::Int(n) => Ok(n),
            other => Err(format!("expected Int, got {other:?}")),
        }
    }
}

impl FromDbValue for i32 {
    fn from_db_value(v: DbValue) -> Result<Self, String> {
        match v {
            DbValue::Int(n) => Ok(n as i32),
            other => Err(format!("expected Int, got {other:?}")),
        }
    }
}

impl FromDbValue for f64 {
    fn from_db_value(v: DbValue) -> Result<Self, String> {
        match v {
            DbValue::Double(f) => Ok(f),
            DbValue::Int(n) => Ok(n as f64),
            other => Err(format!("expected Double, got {other:?}")),
        }
    }
}

impl FromDbValue for bool {
    fn from_db_value(v: DbValue) -> Result<Self, String> {
        match v {
            DbValue::Bool(b) => Ok(b),
            DbValue::Int(n) => Ok(n != 0),
            other => Err(format!("expected Bool, got {other:?}")),
        }
    }
}

impl FromDbValue for Vec<u8> {
    fn from_db_value(v: DbValue) -> Result<Self, String> {
        match v {
            DbValue::Blob(b) => Ok(b),
            other => Err(format!("expected Blob, got {other:?}")),
        }
    }
}

impl FromDbValue for DateTime {
    fn from_db_value(v: DbValue) -> Result<Self, String> {
        match v {
            DbValue::DateTime(dt) => Ok(dt),
            DbValue::String(s) => s.parse().map_err(|e| format!("invalid datetime: {e}")),
            other => Err(format!("expected DateTime, got {other:?}")),
        }
    }
}

impl FromDbValue for DbValue {
    fn from_db_value(v: DbValue) -> Result<Self, String> {
        Ok(v)
    }
}

impl<T: FromDbValue> FromDbValue for Option<T> {
    fn from_db_value(v: DbValue) -> Result<Self, String> {
        match v {
            DbValue::Null => Ok(None),
            other => T::from_db_value(other).map(Some),
        }
    }
}

pub fn record_from_slice(arr: &[(&str, DbValue)]) -> Record {
    arr.iter()
        .map(|(key, value)| (key.to_string(), value.clone()))
        .collect()
}

// pub fn record_from_rpcvalue(val: &RpcValue) -> anyhow::Result<Record> {
//     let rec: Result<HashMap<String, DbValue>, String> = val.as_map().iter()
//         .map(|(key, value)| {
//             DbValue::try_from(value).map(|db_value| (key.to_string(), db_value))
//         })
//         .collect();
//     rec.map_err(|e| anyhow!(e))
// }

#[derive(Debug, Copy, Clone, Serialize, Deserialize, PartialEq)]
pub enum SqlOperation {
    Create,
    Read,
    Update,
    Delete,
}
impl From<SqlOperation> for &str {
    fn from(op: SqlOperation) -> Self {
        match op {
            SqlOperation::Create => "Create",
            SqlOperation::Read => "Read",
            SqlOperation::Update => "Update",
            SqlOperation::Delete => "Delete",
        }
    }
}

/// Query and parameters tuple struct.
///
/// Supports deserialization from JSON arrays:
/// - `["SELECT * FROM users"]` - query only, params default to empty HashMap
/// - `["SELECT * WHERE id = :id", {"id": 42}]` - query with parameters
/// - `["SELECT * FROM table", {}]` - query with empty parameters object
#[derive(Debug, Serialize, Deserialize)]
pub struct QueryAndParams(
    pub String,                           // query
    #[serde(default)] pub Option<Record>, // params
    #[serde(default)] pub Option<String>, // issuer
);

impl QueryAndParams {
    pub fn query(&self) -> &str {
        &self.0
    }

    pub fn params(&self) -> Option<&Record> {
        self.1.as_ref()
    }

    pub fn issuer(&self) -> Option<&str> {
        self.2.as_deref()
    }
}

impl TryFrom<&RpcValue> for QueryAndParams {
    type Error = String;

    fn try_from(value: &RpcValue) -> Result<Self, Self::Error> {
        from_rpcvalue(value).map_err(|e| e.to_string())
    }
}

#[derive(Debug, Serialize, Deserialize)]
pub struct QueryAndParamsList(pub String, #[serde(default)] pub Vec<Record>);
impl TryFrom<&RpcValue> for QueryAndParamsList {
    type Error = String;

    fn try_from(value: &RpcValue) -> Result<Self, Self::Error> {
        from_rpcvalue(value).map_err(|e| e.to_string())
    }
}

#[derive(Debug, Serialize, Deserialize)]
pub struct RecUpdateParam {
    pub table: String,
    pub id: RecId,
    pub record: Record,
    #[serde(default)]
    pub issuer: Option<String>,
}
impl TryFrom<&RpcValue> for RecUpdateParam {
    type Error = String;

    fn try_from(value: &RpcValue) -> Result<Self, Self::Error> {
        from_rpcvalue(value).map_err(|e| e.to_string())
    }
}

#[derive(Debug, Serialize, Deserialize)]
pub struct RecInsertParam {
    pub table: String,
    pub record: Record,
    #[serde(default)]
    pub issuer: Option<String>,
}
impl TryFrom<&RpcValue> for RecInsertParam {
    type Error = String;

    fn try_from(value: &RpcValue) -> Result<Self, Self::Error> {
        from_rpcvalue(value).map_err(|e| e.to_string())
    }
}

#[derive(Debug, Serialize, Deserialize)]
pub struct RecListParam {
    pub table: String,
    #[serde(default)]
    pub fields: Option<Vec<String>>,
    #[serde(default)]
    pub ids_above: Option<RecId>,
    /// IDs greater than
    #[serde(default)]
    pub limit: Option<i64>,
}
impl TryFrom<&RpcValue> for RecListParam {
    type Error = String;

    fn try_from(value: &RpcValue) -> Result<Self, Self::Error> {
        from_rpcvalue(value).map_err(|e| e.to_string())
    }
}

#[derive(Debug, Serialize, Deserialize)]
pub struct RecReadParam {
    pub table: String,
    pub id: RecId,
    #[serde(default)]
    pub fields: Option<Vec<String>>,
}
impl TryFrom<&RpcValue> for RecReadParam {
    type Error = String;

    fn try_from(value: &RpcValue) -> Result<Self, Self::Error> {
        from_rpcvalue(value).map_err(|e| e.to_string())
    }
}

#[derive(Debug, Serialize, Deserialize)]
pub struct RecDeleteParam {
    pub table: String,
    pub id: RecId,
    #[serde(default)]
    pub issuer: Option<String>,
}
impl TryFrom<&RpcValue> for RecDeleteParam {
    type Error = String;

    fn try_from(value: &RpcValue) -> Result<Self, Self::Error> {
        from_rpcvalue(value).map_err(|e| e.to_string())
    }
}

/// Single command of [`QxSqlApi::transaction_batch`].
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub enum RecSqlCommand {
    Create { table: String, record: Record },
    Update {
        table: String,
        id: RecId,
        record: Record,
        /// Values the record must have before the update, the command fails when any of them differs.
        /// It prevents overwriting of a change made by somebody else in the meantime.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        expected: Option<Record>,
    },
    Delete { table: String, id: RecId },
}
impl RecSqlCommand {
    pub fn table(&self) -> &str {
        match self {
            RecSqlCommand::Create { table, .. } | RecSqlCommand::Update { table, .. } | RecSqlCommand::Delete { table, .. } => table,
        }
    }
    /// SQL statement with its named params, it returns `id` of the affected record.
    pub fn to_query(&self) -> anyhow::Result<(String, Record)> {
        match self {
            RecSqlCommand::Create { table, record } => Ok((insert_query(table, record), record.clone())),
            RecSqlCommand::Update { table, id, record, expected } => {
                let (query, params) = update_query(table, id.clone(), record, expected.as_ref())?;
                Ok((format!("{query} RETURNING id"), params))
            }
            RecSqlCommand::Delete { table, id } => {
                let (query, params) = delete_query(table, id.clone());
                Ok((format!("{query} RETURNING id"), params))
            }
        }
    }
    /// Returns ID of the affected record from the result of [`RecSqlCommand::to_query`] statement.
    /// Error means that the transaction must be rolled back.
    pub fn check_result(&self, result: &QueryResult) -> anyhow::Result<RecId> {
        if result.row_count() > 1 {
            return Err(anyhow!("More than one record affected in {}", self.table()));
        }
        returned_id(result)?.ok_or_else(|| match self {
            RecSqlCommand::Create { .. } => anyhow!("Insert should return an ID"),
            RecSqlCommand::Update { table, id, expected: Some(_), .. } => anyhow!("Record {id} does not exist in {table} or it was changed in the meantime"),
            RecSqlCommand::Update { table, id, .. } | RecSqlCommand::Delete { table, id } => anyhow!("Record {id} does not exist in {table}"),
        })
    }
}

#[derive(Debug, Serialize, Deserialize)]
pub struct TransactionBatchParam {
    pub commands: Vec<RecSqlCommand>,
    #[serde(default)]
    pub issuer: Option<String>,
}
impl TryFrom<&RpcValue> for TransactionBatchParam {
    type Error = String;

    fn try_from(value: &RpcValue) -> Result<Self, Self::Error> {
        from_rpcvalue(value).map_err(|e| e.to_string())
    }
}

#[derive(Debug, Serialize, Deserialize, PartialEq)]
pub struct DbField {
    pub name: String,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct ExecResult {
    pub rows_affected: i64,
    pub insert_id: Option<i64>,
}
#[derive(Debug, Serialize, Deserialize, Default, PartialEq)]
pub struct QueryResult {
    pub fields: Vec<DbField>,
    pub rows: Vec<Vec<DbValue>>,
}
impl QueryResult {
    pub fn record(&self, row: usize) -> Option<Record> {
        self.rows.get(row).map(|row| {
            row.iter()
                .zip(self.fields.iter())
                .map(|(value, field)| (field.name.clone(), value.clone()))
                .collect()
        })
    }
    pub fn value(&self, row: usize, col: usize) -> Option<&DbValue> {
        self.rows.get(row).and_then(|row| row.get(col))
    }
    pub fn value_by_name(&self, row: usize, col: &str) -> Option<&DbValue> {
        self.rows.get(row).and_then(|row| {
            row.iter()
                .zip(self.fields.iter())
                .find(|(_, field)| field.name == col)
                .map(|(value, _)| value)
        })
    }
    pub fn row_count(&self) -> usize {
        self.rows.len()
    }
    pub fn column_count(&self) -> usize {
        self.fields.len()
    }
}

#[derive(Debug, Serialize, Deserialize, PartialEq)]
pub enum RecOp {
    Insert,
    Update,
    Delete,
}

/// Record ID, either an integer or a string.
///
/// Serialized untagged, so it appears as a plain `i` or `s` RPC value.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Hash)]
#[serde(untagged)]
pub enum RecId {
    Int(i64),
    String(String),
}
impl RecId {
    pub fn as_int(&self) -> Option<i64> {
        match self {
            RecId::Int(id) => Some(*id),
            RecId::String(_) => None,
        }
    }
    pub fn as_str(&self) -> Option<&str> {
        match self {
            RecId::Int(_) => None,
            RecId::String(id) => Some(id.as_str()),
        }
    }
}
impl std::fmt::Display for RecId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            RecId::Int(id) => write!(f, "{id}"),
            RecId::String(id) => write!(f, "{id}"),
        }
    }
}
impl From<i64> for RecId {
    fn from(value: i64) -> Self {
        RecId::Int(value)
    }
}
impl From<i32> for RecId {
    fn from(value: i32) -> Self {
        RecId::Int(value as i64)
    }
}
impl From<String> for RecId {
    fn from(value: String) -> Self {
        RecId::String(value)
    }
}
impl From<&str> for RecId {
    fn from(value: &str) -> Self {
        RecId::String(value.to_string())
    }
}
impl From<RecId> for DbValue {
    fn from(value: RecId) -> Self {
        match value {
            RecId::Int(id) => DbValue::Int(id),
            RecId::String(id) => DbValue::String(id),
        }
    }
}

#[derive(Debug, Serialize, Deserialize, PartialEq)]
pub struct RecChng {
    pub table: String,
    pub id: RecId,
    pub record: Option<Record>,
    pub op: RecOp,
    pub issuer: Option<String>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn batch_param_from_rpcvalue() {
        let cpon = r#"{"commands":[
            {"Create":{"table":"runs","record":{"siid":5}}},
            {"Update":{"table":"runs","id":1,"record":{"starttimems":null}}},
            {"Update":{"table":"runs","id":2,"record":{"starttimems":1},"expected":{"starttimems":null}}},
            {"Delete":{"table":"config","id":"key"}}
        ]}"#;
        let param = TransactionBatchParam::try_from(&RpcValue::from_cpon(cpon).unwrap()).unwrap();
        assert_eq!(param.issuer, None);
        assert_eq!(param.commands, vec![
            RecSqlCommand::Create { table: "runs".into(), record: record_from_slice(&[("siid", 5.into())]) },
            RecSqlCommand::Update { table: "runs".into(), id: 1.into(), record: record_from_slice(&[("starttimems", DbValue::Null)]), expected: None },
            RecSqlCommand::Update { table: "runs".into(), id: 2.into(), record: record_from_slice(&[("starttimems", 1.into())]), expected: Some(record_from_slice(&[("starttimems", DbValue::Null)])) },
            RecSqlCommand::Delete { table: "config".into(), id: "key".into() },
        ]);
        let value = shvproto::to_rpcvalue(&param).unwrap();
        assert_eq!(TransactionBatchParam::try_from(&value).unwrap().commands, param.commands);
    }
}
