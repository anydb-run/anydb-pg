//! Static `EngineAdapterSpi` implementation for the PostgreSQL engine.

use core::str::from_utf8;

use anydb_pg_proto::{SCRAM_DEFAULT_ITERATION, ServerSecret, random_salt};
use anydb_spi_tenant::{
  CredentialMode, CredentialPayload, EngineAdapterSpi, ProvisionReq, ProvisionRes, RetireReq,
  TenantErr as Error, TenantResult as Result,
};
use anydb_spi_type::EngineId;

const PG_MAX_IDENT_LEN: usize = 63;
const MAX_PG_RESOURCE_CFG_BYTES: usize = 64 * 1024;

/// PostgreSQL engine adapter registered into the static `EngineHub`.
#[derive(Debug, Clone, Copy, Default)]
pub struct PgEngineAdapter;

impl EngineAdapterSpi for PgEngineAdapter {
  const ENGINE_ID: EngineId = EngineId::PG;
  const ENGINE_NAME: &'static str = "pg";

  fn credential_mode() -> CredentialMode {
    CredentialMode::Optional
  }

  fn validate_resource_name(name: &str) -> Result<()> {
    let trimmed = name.trim();
    if trimmed.is_empty()
      || trimmed.len() != name.len()
      || name.len() > PG_MAX_IDENT_LEN
      || name.bytes().any(|byte| byte == 0)
    {
      return Err(Error::InvalidResourceName(name.into()));
    }
    Ok(())
  }

  fn parse_config(bytes: &[u8]) -> Result<Vec<u8>> {
    if bytes.len() > MAX_PG_RESOURCE_CFG_BYTES {
      return Err(Error::InvalidConfig(
        "pg resource config exceeds 64 KiB".into(),
      ));
    }
    Ok(bytes.to_vec())
  }

  fn encode_credential(kind: u8, bytes: &[u8]) -> Result<CredentialPayload> {
    let text = from_utf8(bytes).map_err(|_| Error::InvalidCredential)?;
    if text.is_empty() {
      return Err(Error::InvalidCredential);
    }
    if let Ok(secret) = ServerSecret::parse(text) {
      if secret.iteration_count() < SCRAM_DEFAULT_ITERATION {
        return Err(Error::InvalidCredential);
      }
      return Ok(CredentialPayload::new(kind, secret.encode().into_bytes()));
    }
    let salt = random_salt().map_err(|_| Error::InvalidCredential)?;
    let secret = ServerSecret::from_password(text.as_bytes(), &salt, SCRAM_DEFAULT_ITERATION)
      .map_err(|_| Error::InvalidCredential)?;
    Ok(CredentialPayload::new(kind, secret.encode().into_bytes()))
  }

  async fn provision(&self, req: &ProvisionReq<'_>) -> Result<ProvisionRes> {
    Self::validate_resource_name(req.name)?;
    let _ = Self::parse_config(req.config)?;
    Ok(ProvisionRes {
      resource_id: req.resource_id,
      incarnation: req.incarnation,
    })
  }

  async fn retire(&self, _req: &RetireReq) -> Result<()> {
    Ok(())
  }
}
