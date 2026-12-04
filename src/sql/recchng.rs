use shvclient::ClientCommandSender;
use shvproto::to_rpcvalue;
use async_trait::async_trait;

use crate::{RecChng, RecSqlCommand, RecId, RecOp, Record};

#[async_trait]
pub trait QxSqlApiRecChng: super::QxSqlApi {
    fn filter_recchng(&self, recchng: RecChng) -> Option<RecChng>;
    async fn client_command_sender(&self) -> Option<ClientCommandSender>;
    /// SHV path (relative to the client mount point) the `recchng` signal is emitted on.
    fn recchng_shv_path(&self) -> String {
        "sql".to_string()
    }

    /// Sends the `recchng` signal, if it passes `filter_recchng`.
    async fn emit_recchng(&self, recchng: RecChng) -> anyhow::Result<()> {
        if let Some(recchng) = self.filter_recchng(recchng) && let Some(client_cmd_tx) = self.client_command_sender().await {
            let rec = to_rpcvalue(&recchng)?;
            client_cmd_tx.send_message(shvrpc::RpcMessage::new_signal(&self.recchng_shv_path(), "recchng").with_param(rec))?;
        }
        Ok(())
    }

    async fn create_record_with_recchng(&self, table: &str, record: &Record, issuer: Option<String>) -> anyhow::Result<RecId> {
        let insert_id = self.create_record(table, record, issuer.clone()).await?;
        let recchng = RecChng {table: table.to_string(), id: insert_id.clone(), record:Some(record.clone()), op: RecOp::Insert, issuer };
        self.emit_recchng(recchng).await?;
        Ok(insert_id)
    }
    async fn update_record_with_recchng(&self, table: &str, id: RecId, record: &Record, issuer: Option<String>) -> anyhow::Result<bool> {
        let updated = self.update_record(table, id.clone(), record, issuer.clone()).await?;
        if updated {
            let recchng = RecChng {table: table.to_string(), id, record:Some(record.clone()), op: RecOp::Update, issuer };
            self.emit_recchng(recchng).await?;
        }
        Ok(updated)
    }
    async fn delete_record_with_recchng(&self, table: &str, id: RecId, issuer: Option<String>) -> anyhow::Result<bool> {
        let deleted = self.delete_record(table, id.clone(), issuer.clone()).await?;
        if deleted {
            let recchng = RecChng {table: table.to_string(), id, record:None, op: RecOp::Delete, issuer };
            self.emit_recchng(recchng).await?;
        }
        Ok(deleted)
    }
    /// Emits `recchng` for each command after the whole batch is committed, see `QxSqlApi::transaction_batch`.
    async fn transaction_batch_with_recchng(&self, commands: &[RecSqlCommand], issuer: Option<String>) -> anyhow::Result<Vec<RecId>> {
        let ids = self.transaction_batch(commands, issuer.clone()).await?;
        for (command, id) in commands.iter().zip(&ids) {
            let (record, op) = match command {
                RecSqlCommand::Create { record, .. } => (Some(record.clone()), RecOp::Insert),
                RecSqlCommand::Update { record, .. } => (Some(record.clone()), RecOp::Update),
                RecSqlCommand::Delete { .. } => (None, RecOp::Delete),
            };
            let recchng = RecChng { table: command.table().to_string(), id: id.clone(), record, op, issuer: issuer.clone() };
            // The batch is committed already, an error would tell the caller that nothing was changed.
            if let Err(err) = self.emit_recchng(recchng).await {
                log::error!("Cannot emit recchng of {} record {id}: {err}", command.table());
            }
        }
        Ok(ids)
    }
}
