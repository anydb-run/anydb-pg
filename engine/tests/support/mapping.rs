use std::error;

use anydb_base::IndexId;
use anydb_index::KvHnsw;
use anydb_mock_kv::spi::MockKvCluster;
use anydb_pg_engine::EmbedSqlSession;
use anydb_spi_kv::{KvStore, KvTxn};
use anydb_spi_type::KeyspaceCodec;

use crate::hnsw::scalar_text;

type RawPair = (Vec<u8>, Vec<u8>);

pub(super) async fn relation_id<B: KvStore + Clone + 'static>(
  session: &mut EmbedSqlSession<B>,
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

pub(super) async fn index_spec<B: KvStore + Clone + 'static>(
  session: &mut EmbedSqlSession<B>,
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
  })
}

pub(super) async fn raw_put_li(
  cluster: &MockKvCluster,
  codec: &KeyspaceCodec,
  pair_li: Vec<RawPair>,
) -> Result<(), Box<dyn error::Error>> {
  let store = cluster.scoped(codec.clone());
  let mut txn = store.begin(None).await?;
  let mut fence_li = Vec::new();
  for (key, value) in pair_li {
    let fence = store.shard_fence(&key)?;
    if !fence_li.contains(&fence) {
      fence_li.push(fence);
    }
    txn.put(key, value)?;
  }
  txn.commit(&fence_li, None).await?;
  Ok(())
}

pub(super) async fn raw_delete_li(
  cluster: &MockKvCluster,
  codec: &KeyspaceCodec,
  key_li: &[Vec<u8>],
) -> Result<(), Box<dyn error::Error>> {
  let store = cluster.scoped(codec.clone());
  let mut txn = store.begin(None).await?;
  let mut fence_li = Vec::new();
  for key in key_li {
    let fence = store.shard_fence(key)?;
    if !fence_li.contains(&fence) {
      fence_li.push(fence);
    }
    txn.delete(key.clone())?;
  }
  txn.commit(&fence_li, None).await?;
  Ok(())
}
