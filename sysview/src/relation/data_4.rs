use super::*;

/// Control-plane relations exposed under the `anydb` system schema.
pub(super) const RELATION_CHUNK_4: &[RelationSpec] = &[
  rel!(
    9301,
    ANYDB_SCHEMA,
    "org",
    Table,
    RelSource::Admin(AdminKind::Org),
    [
      c!("org_id", Int8),
      c!("source", Int8, null),
      c!("binding", Int8, null),
      c!("name", Text),
      c!("status", Text),
      c!("suspended", Bool),
    ]
  ),
  rel!(
    9302,
    ANYDB_SCHEMA,
    "db",
    Table,
    RelSource::Admin(AdminKind::Db),
    [
      c!("db_id", Int8),
      c!("org_id", Int8),
      c!("namespace", Int8),
      c!("engine", Text),
      c!("name", Text),
      c!("status", Text),
      c!("default_user", Int8, null),
    ]
  ),
  rel!(
    9303,
    ANYDB_SCHEMA,
    "org_user",
    Table,
    RelSource::Admin(AdminKind::OrgUser),
    [
      c!("user_id", Int8),
      c!("org_id", Int8),
      c!("name", Text),
      c!("enabled", Bool),
      c!("effective", Bool),
      c!("dedicated_db", Int8, null),
      c!("role_id", Int8, null),
    ]
  ),
  rel!(
    9304,
    ANYDB_SCHEMA,
    "db_grant",
    Table,
    RelSource::Admin(AdminKind::DbGrant),
    [c!("org_id", Int8), c!("db_id", Int8), c!("user_id", Int8)]
  ),
  rel!(
    9308,
    ANYDB_SCHEMA,
    "account_frozen",
    Table,
    RelSource::Admin(AdminKind::AccountFrozen),
    [c!("login", Text), c!("frozen", Bool), c!("org_id", Int8)]
  ),
  rel!(
    9309,
    ANYDB_SCHEMA,
    "usage",
    Table,
    RelSource::Admin(AdminKind::Usage),
    [
      c!("org_id", Int8),
      c!("month", Int4),
      c!("user_id", Int8, null),
      c!("field", Text),
      c!("value", Text),
    ]
  ),
  rel!(
    9311,
    CRON_SCHEMA,
    "job",
    View,
    RelSource::Admin(AdminKind::CronJob),
    [
      c!("jobid", Int8),
      c!("schedule", Text),
      c!("command", Text),
      c!("nodename", Text),
      c!("nodeport", Int4),
      c!("database", Text),
      c!("username", Text),
      c!("active", Bool),
      c!("jobname", Text),
    ]
  ),
  rel!(
    9312,
    CRON_SCHEMA,
    "job_run_details",
    View,
    RelSource::Admin(AdminKind::CronJobRunDetails),
    [
      c!("jobid", Int8),
      c!("runid", Int8),
      c!("job_pid", Int4),
      c!("database", Text),
      c!("username", Text),
      c!("command", Text),
      c!("status", Text),
      c!("return_message", Text, null),
      c!("start_time", Int8),
      c!("end_time", Int8),
    ]
  ),
];
