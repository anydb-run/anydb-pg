use std::error;

use anydb_base::IndexId;
use anydb_index::KvHnsw;
use anydb_kv::KeyspaceCodec;
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_pg_engine::EmbedSqlSession;

use crate::hnsw::scalar_text;

type PackedPair = (Vec<u8>, Option<Vec<u8>>);
type RawPair = (Vec<u8>, Vec<u8>);

pub(super) async fn relation_id(
  session: &mut EmbedSqlSession<MockTiKvClient>,
  relname: &str,
  relkind: &str,
  column: &str,
) -> Result<u64, Box<dyn error::Error>> {
  let sql =
    format!("SELECT oid::text FROM pg_class WHERE relname = '{relname}' AND relkind = '{relkind}'");
  scalar_text(session, &sql)
    .await?
    .parse::<u64>()
    .map_err(|err| format!("{column}: {err}").into())
}

pub(super) async fn index_spec(
  session: &mut EmbedSqlSession<MockTiKvClient>,
  table: &str,
  index: &str,
  relkind: &str,
) -> Result<KvHnsw, Box<dyn error::Error>> {
  let phys_raw = scalar_text(
    session,
    &format!("SELECT relfilenode::text FROM pg_class WHERE relname = '{table}'"),
  )
  .await
  .map_err(|err| format!("relfilenode probe of {table}: {err}"))?;
  let phys_table_id = phys_raw
    .parse::<i64>()
    .map_err(|err| format!("relfilenode of {table}: {err}"))?;
  let index_id = relation_id(session, index, relkind, "index oid").await?;
  Ok(KvHnsw {
    phys_table_id,
    index_id: IndexId::new(index_id),
    scope_id: None,
  })
}

pub(super) fn raw_put_li(
  cluster: &MockCluster,
  codec: &KeyspaceCodec,
  pair_li: Vec<RawPair>,
) -> Result<(), Box<dyn error::Error>> {
  let packed_li: Vec<PackedPair> = pair_li
    .into_iter()
    .map(|(key, value)| (codec.pack_key(&key), Some(value)))
    .collect();
  let start_ts = cluster.tso_one();
  let commit_ts = cluster.tso_one();
  cluster.commit_write(packed_li, start_ts, commit_ts, 0);
  Ok(())
}

pub(super) fn raw_delete_li(
  cluster: &MockCluster,
  codec: &KeyspaceCodec,
  key_li: &[Vec<u8>],
) -> Result<(), Box<dyn error::Error>> {
  let packed_li: Vec<PackedPair> = key_li
    .iter()
    .map(|key| (codec.pack_key(key), None))
    .collect();
  let start_ts = cluster.tso_one();
  let commit_ts = cluster.tso_one();
  cluster.commit_write(packed_li, start_ts, commit_ts, 0);
  Ok(())
}
