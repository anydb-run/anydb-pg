//! Row-level change projection into `pgoutput` insert, update and delete
//! messages.

use anydb_base::KeyspaceId;
use anydb_catalog::{ReplicaIdentity, TableMeta};
use anydb_pg_proto::{OldTuple, PgOutputMsg};
use anydb_store::{RowKeyAad, decode_row};

use crate::{
  backend::{in_scope, parse_event_key},
  command::Origin,
  pgoutput,
  sink::{Error, NO_SCOPE, PgReplSink, ReplBackend, Result, RowChange, RowOp},
};

impl<B: ReplBackend + 'static> PgReplSink<B> {
  /// Applies one row-level change.
  pub async fn apply_row(&mut self, commit_ts: u64, change: &RowChange<'_>) -> Result<()> {
    if self.origin == Origin::None && change.origin.is_replica() {
      return Ok(());
    }
    let Some(event_key) = parse_event_key(change.key) else {
      return Ok(());
    };
    let Some((scope, relation)) = self
      .resolve_event(event_key.phys_table_id, event_key.scope_id)
      .await?
    else {
      return Ok(());
    };
    let meta = &relation.meta;
    if !in_scope(meta, self.cfg.org_id, self.cfg.db_id) || !self.is_published(meta.pg_oid) {
      return Ok(());
    }
    let expected_scope = (scope != NO_SCOPE).then_some(scope);
    if meta.scope_id.map(|scope| scope.get()) != expected_scope {
      // A Mode A table belongs to exactly one scope; events from another org
      // share the physical template but never its publication.
      return Ok(());
    }
    if self.is_retired(event_key.phys_table_id, scope, commit_ts) {
      return Ok(());
    }
    match change.op {
      RowOp::Insert => {}
      RowOp::Update | RowOp::Delete if !has_identity(meta) => {
        return Err(Error::Protocol(format!(
          "cannot replicate {} on a table without a replica identity",
          if change.op == RowOp::Delete {
            "DELETE"
          } else {
            "UPDATE"
          }
        )));
      }
      RowOp::Update | RowOp::Delete => {}
    }
    let keyspace_id =
      KeyspaceId::new(self.backend.keyspace_id()).map_err(|err| Error::Backend(err.to_string()))?;
    let aad = RowKeyAad::new(keyspace_id, change.key);
    let projection = &relation.projection_li;
    let new_payload = if change.op == RowOp::Delete {
      None
    } else {
      let raw = change
        .value
        .ok_or_else(|| Error::Protocol("insert or update carries no after-image".into()))?;
      let value_li =
        decode_row(raw, projection, meta, aad).map_err(|err| Error::Backend(err.to_string()))?;
      Some(pgoutput::encode_row_cell_with(
        &value_li,
        &relation.enc_type_li,
        self.binary,
        &relation.ext_array_li,
      )?)
    };
    let old_payload = match change.op {
      RowOp::Insert => None,
      RowOp::Update | RowOp::Delete => {
        // `engine/cdc` already resolved the before-image through its
        // `OldValueCache` and point-lookup fallback, so the batch is complete.
        let raw = change
          .old_value
          .ok_or_else(|| Error::Protocol("update is missing its previous row".into()))?;
        let value_li =
          decode_row(raw, projection, meta, aad).map_err(|err| Error::Backend(err.to_string()))?;
        Some(pgoutput::encode_row_cell_with(
          &value_li,
          &relation.enc_type_li,
          self.binary,
          &relation.ext_array_li,
        )?)
      }
    };
    self.ensure_begin(commit_ts)?;
    self.ensure_relation(commit_ts, event_key.phys_table_id, scope, &relation)?;
    let old_payload = old_payload.unwrap_or_default();
    let new_payload = new_payload.unwrap_or_default();
    // Key payloads are kept alive here because the wire view borrows them for
    // as long as the message exists. PostgreSQL only needs a `'K'` old tuple
    // when an `UPDATE` changes a replica-identity key; an unchanged key is
    // omitted, while `REPLICA IDENTITY FULL` always sends the whole old row.
    let old_key_store: Option<Vec<pgoutput::EncodedCell>>;
    let message = match change.op {
      RowOp::Insert => PgOutputMsg::Insert {
        stream_xid: None,
        rel_id: meta.pg_oid,
        tuple: pgoutput::tuple_data_mixed(&new_payload),
      },
      RowOp::Update => {
        let old = if meta.replica_identity == ReplicaIdentity::Full {
          Some(OldTuple::Full(pgoutput::tuple_data_mixed(&old_payload)))
        } else {
          // Compare only the replica-identity columns before materializing a
          // key tuple: an unchanged key needs no `'K'` message, and the check
          // itself allocates nothing.
          let key_unchanged = relation
            .key_index_li
            .iter()
            .all(|index| old_payload.get(*index) == new_payload.get(*index));
          if key_unchanged {
            None
          } else {
            old_key_store = Some(key_payload(&relation.key_index_li, &old_payload));
            Some(OldTuple::Key(pgoutput::tuple_data_mixed(
              old_key_store.as_deref().unwrap_or(&[]),
            )))
          }
        };
        PgOutputMsg::Update {
          stream_xid: None,
          rel_id: meta.pg_oid,
          old,
          tuple: pgoutput::tuple_data_mixed(&new_payload),
        }
      }
      RowOp::Delete => {
        let old = if meta.replica_identity == ReplicaIdentity::Full {
          OldTuple::Full(pgoutput::tuple_data_mixed(&old_payload))
        } else {
          old_key_store = Some(key_payload(&relation.key_index_li, &old_payload));
          OldTuple::Key(pgoutput::tuple_data_mixed(
            old_key_store.as_deref().unwrap_or(&[]),
          ))
        };
        PgOutputMsg::Delete {
          stream_xid: None,
          rel_id: meta.pg_oid,
          old,
        }
      }
    };
    self.queue_msg(commit_ts, message)
  }
}

/// Whether a table exposes any replica identity column.
fn has_identity(meta: &TableMeta) -> bool {
  meta.replica_identity == ReplicaIdentity::Full || !pgoutput::key_col_li(meta).is_empty()
}

/// Selects the replica-identity key columns from a full row projection.
///
/// PostgreSQL 19 `logicalrep_read_tuple` requires a `'K'` tuple to carry one
/// entry per relation column, with `'n'` on every non-key column, so the key
/// payload keeps the full width instead of collapsing to the key columns.
fn key_payload<T: Clone>(key_index_li: &[usize], payload_li: &[Option<T>]) -> Vec<Option<T>> {
  let mut out = vec![None; payload_li.len()];
  for index in key_index_li {
    if let Some(value) = payload_li.get(*index) {
      out[*index] = value.clone();
    }
  }
  out
}
