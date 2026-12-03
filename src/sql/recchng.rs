use shvclient::ClientCommandSender;
use shvproto::to_rpcvalue;
use async_trait::async_trait;

use crate::{RecChng, RecId, RecOp, Record};

#[async_trait]
pub trait QxSqlApiRecChng: super::QxSqlApi {
    fn filter_recchng(&self, recchng: RecChng) -> Option<RecChng>;
    async fn client_command_sender(&self) -> Option<ClientCommandSender>;
    /// SHV path (relative to the client mount point) the `recchng` signal is emitted on.
    fn recchng_shv_path(&self) -> String {
        "sql".to_string()
    }

    async fn create_record_with_recchng(&self, table: &str, record: &Record, issuer: Option<String>) -> anyhow::Result<RecId> {
        let insert_id = self.create_record(table, record, issuer.clone()).await?;
        let recchng = RecChng {table: table.to_string(), id: insert_id.clone(), record:Some(record.clone()), op: RecOp::Insert, issuer };
        if let Some(recchng) = self.filter_recchng(recchng) && let Some(client_cmd_tx) = self.client_command_sender().await {
            let rec = to_rpcvalue(&recchng)?;
            client_cmd_tx.send_message(shvrpc::RpcMessage::new_signal(&self.recchng_shv_path(), "recchng").with_param(rec))?;
        }
        Ok(insert_id)
    }
    async fn update_record_with_recchng(&self, table: &str, id: RecId, record: &Record, issuer: Option<String>) -> anyhow::Result<bool> {
        let updated = self.update_record(table, id.clone(), record, issuer.clone()).await?;
        if updated {
            let recchng = RecChng {table: table.to_string(), id, record:Some(record.clone()), op: RecOp::Update, issuer };
            if let Some(recchng) = self.filter_recchng(recchng) && let Some(client_cmd_tx) = self.client_command_sender().await {
                let rec = to_rpcvalue(&recchng)?;
                client_cmd_tx.send_message(shvrpc::RpcMessage::new_signal(&self.recchng_shv_path(), "recchng").with_param(rec))?;
            }
        }
        Ok(updated)
    }
    async fn delete_record_with_recchng(&self, table: &str, id: RecId, issuer: Option<String>) -> anyhow::Result<bool> {
        let deleted = self.delete_record(table, id.clone(), issuer.clone()).await?;
        if deleted {
            let recchng = RecChng {table: table.to_string(), id, record:None, op: RecOp::Delete, issuer };
            if let Some(recchng) = self.filter_recchng(recchng) && let Some(client_cmd_tx) = self.client_command_sender().await {
                let rec = to_rpcvalue(&recchng)?;
                client_cmd_tx.send_message(shvrpc::RpcMessage::new_signal(&self.recchng_shv_path(), "recchng").with_param(rec))?;
            }
        }
        Ok(deleted)
    }
}
