//! Issue 15 delta: orgs and logical replication DDL.

use anydb_pg_parser::{
  AlterObject, CreateObject, DropKind, DropStmt, Node, OrgAction, PublicationAction, Stmt,
  SubscriptionAction, parse,
};

mod common;

/// Parses `sql` and returns it, failing the test when rejected.
macro_rules! parsed {
  ($sql:expr) => {
    match parse($sql) {
      Ok(parsed) => parsed,
      Err(error) => {
        unreachable!("{}: {error}", $sql);
      }
    }
  };
}

#[test]
fn org_ddl_and_session() {
  let parsed = parsed!("CREATE ORG IF NOT EXISTS acme WITH (region = 'us', shard = 3)");
  let Stmt::Create(create) = parsed.stmt(parsed.stmt_li[0]) else {
    unreachable!("expected CREATE ORG");
  };
  let CreateObject::Org(org) = &create.object else {
    unreachable!("expected org object");
  };
  assert!(org.if_not_exists);
  assert_eq!(parsed.arena.list_slice(org.name).len(), 1);
  assert_eq!(parsed.arena.list_slice(org.option_li).len(), 2);

  let parsed = parsed!("ALTER ORG IF EXISTS acme SET (region = 'eu')");
  let Stmt::Alter(alter) = parsed.stmt(parsed.stmt_li[0]) else {
    unreachable!("expected ALTER ORG");
  };
  let AlterObject::Org(org) = &alter.object else {
    unreachable!("expected ALTER ORG");
  };
  assert_eq!(org.action, OrgAction::Set);
  assert_eq!(parsed.arena.list_slice(org.option_li).len(), 1);
  let option = parsed.arena.list_slice(org.option_li)[0];
  let Node::Option(option) = parsed.arena.node(option) else {
    unreachable!("expected org option");
  };
  assert_eq!(option.name.as_str(), "region");

  let parsed = parsed!("ALTER ORG acme RENAME TO acme2");
  let Stmt::Alter(alter) = parsed.stmt(parsed.stmt_li[0]) else {
    unreachable!("expected ALTER ORG");
  };
  let AlterObject::Org(org) = &alter.object else {
    unreachable!("expected ALTER ORG");
  };
  assert_eq!(org.action, OrgAction::Rename);
  assert!(org.new_name.is_some());

  let parsed = parsed!("DROP ORG IF EXISTS acme CASCADE");
  let Stmt::Drop(drop) = parsed.stmt(parsed.stmt_li[0]) else {
    unreachable!("expected DROP ORG");
  };
  assert_eq!(drop.kind, DropKind::Org);
  assert!(drop.if_exists);
  assert_eq!(parsed.arena.list_slice(drop.name_li).len(), 1);

  let parsed = parsed!("USE ORG acme");
  let Stmt::UseOrg(use_org) = parsed.stmt(parsed.stmt_li[0]) else {
    unreachable!("expected USE ORG");
  };
  assert_eq!(parsed.arena.list_slice(use_org.name).len(), 1);

  for sql in [
    "SET org = 'acme'",
    "SET search_path TO app, public",
    "SET statement_timeout = 5000",
    "SET lock_timeout = 100",
    "SET transaction_timeout = 1000",
    "SET idle_in_transaction_session_timeout = 1000",
    "SET idle_session_timeout = 1000",
    "SHOW org",
    "RESET org",
  ] {
    let parsed = parsed!(sql);
    assert!(matches!(
      parsed.stmt(parsed.stmt_li[0]),
      Stmt::Set(_) | Stmt::Show(_) | Stmt::Reset(_)
    ));
  }

  let parsed = parsed!("SET org = 'acme'");
  let Stmt::Set(set) = parsed.stmt(parsed.stmt_li[0]) else {
    unreachable!("expected SET");
  };
  let name = parsed.arena.list_slice(set.name)[0];
  let Node::Ident(name) = parsed.arena.node(name) else {
    unreachable!("expected SET name");
  };
  assert_eq!(name.as_str(), "org");
  assert_eq!(parsed.arena.list_slice(set.value_li).len(), 1);
}

#[test]
fn publication_ddl() {
  let parsed = parsed!("CREATE PUBLICATION everything FOR ALL TABLES WITH (publish = 'insert')");
  let Stmt::Create(create) = parsed.stmt(parsed.stmt_li[0]) else {
    unreachable!("expected CREATE PUBLICATION");
  };
  let CreateObject::Publication(publication) = &create.object else {
    unreachable!("expected publication");
  };
  assert!(publication.all_relation);
  assert_eq!(parsed.arena.list_slice(publication.option_li).len(), 1);

  let parsed =
    parsed!("CREATE PUBLICATION p FOR TABLE t (a, b) WHERE (a > 0), u WHERE (b IS NOT NULL)");
  let Stmt::Create(create) = parsed.stmt(parsed.stmt_li[0]) else {
    unreachable!("expected CREATE PUBLICATION");
  };
  let CreateObject::Publication(publication) = &create.object else {
    unreachable!("expected publication");
  };
  assert_eq!(parsed.arena.list_slice(publication.table_li).len(), 2);
  let first = parsed.arena.list_slice(publication.table_li)[0];
  let Node::PublicationTable(table) = parsed.arena.node(first) else {
    unreachable!("expected publication table");
  };
  assert_eq!(parsed.arena.list_slice(table.column_li).len(), 2);
  assert!(table.where_clause.is_some());

  let parsed = parsed!("CREATE PUBLICATION p FOR TABLES IN SCHEMA app, audit");
  let Stmt::Create(create) = parsed.stmt(parsed.stmt_li[0]) else {
    unreachable!("expected CREATE PUBLICATION");
  };
  let CreateObject::Publication(publication) = &create.object else {
    unreachable!("expected publication");
  };
  assert_eq!(parsed.arena.list_slice(publication.schema_li).len(), 2);

  let parsed = parsed!("CREATE PUBLICATION p FOR TABLE t1, TABLES IN SCHEMA s1");
  let Stmt::Create(create) = parsed.stmt(parsed.stmt_li[0]) else {
    unreachable!("expected CREATE PUBLICATION");
  };
  let CreateObject::Publication(publication) = &create.object else {
    unreachable!("expected publication");
  };
  assert_eq!(parsed.arena.list_slice(publication.table_li).len(), 1);
  assert_eq!(parsed.arena.list_slice(publication.schema_li).len(), 1);

  let parsed = parsed!("CREATE PUBLICATION p FOR ALL TABLES EXCEPT (TABLE t1, t2)");
  let Stmt::Create(create) = parsed.stmt(parsed.stmt_li[0]) else {
    unreachable!("expected CREATE PUBLICATION");
  };
  let CreateObject::Publication(publication) = &create.object else {
    unreachable!("expected publication");
  };
  assert!(publication.all_relation);
  assert_eq!(parsed.arena.list_slice(publication.except_li).len(), 2);

  let parsed = parsed!("ALTER PUBLICATION p ADD TABLES IN SCHEMA s1");
  let Stmt::Alter(alter) = parsed.stmt(parsed.stmt_li[0]) else {
    unreachable!("expected ALTER PUBLICATION");
  };
  let AlterObject::Publication(publication) = &alter.object else {
    unreachable!("expected ALTER PUBLICATION");
  };
  assert_eq!(publication.action, PublicationAction::AddTable);
  assert_eq!(parsed.arena.list_slice(publication.schema_li).len(), 1);

  let parsed = parsed!("ALTER PUBLICATION p SET ALL TABLES, ALL SEQUENCES");
  let Stmt::Alter(alter) = parsed.stmt(parsed.stmt_li[0]) else {
    unreachable!("expected ALTER PUBLICATION");
  };
  let AlterObject::Publication(publication) = &alter.object else {
    unreachable!("expected ALTER PUBLICATION");
  };
  assert_eq!(publication.action, PublicationAction::SetTable);
  assert!(publication.all_relation && publication.all_sequence);

  let parsed = parsed!("ALTER PUBLICATION p OWNER TO CURRENT_USER");
  let Stmt::Alter(alter) = parsed.stmt(parsed.stmt_li[0]) else {
    unreachable!("expected ALTER PUBLICATION");
  };
  let AlterObject::Publication(publication) = &alter.object else {
    unreachable!("expected ALTER PUBLICATION");
  };
  assert_eq!(publication.action, PublicationAction::Owner);
  let Some(owner) = publication.owner.as_ref() else {
    unreachable!("expected publication owner");
  };
  let owner = parsed.arena.list_slice(*owner)[0];
  let Node::Ident(owner) = parsed.arena.node(owner) else {
    unreachable!("expected owner name");
  };
  assert_eq!(owner.as_str(), "current_user");

  let parsed = parsed!("ALTER PUBLICATION p ADD TABLE t (a), u");
  let Stmt::Alter(alter) = parsed.stmt(parsed.stmt_li[0]) else {
    unreachable!("expected ALTER PUBLICATION");
  };
  let AlterObject::Publication(publication) = &alter.object else {
    unreachable!("expected ALTER PUBLICATION");
  };
  assert_eq!(publication.action, PublicationAction::AddTable);
  assert_eq!(parsed.arena.list_slice(publication.table_li).len(), 2);

  let parsed = parsed!("ALTER PUBLICATION p SET (publish = 'update')");
  let Stmt::Alter(alter) = parsed.stmt(parsed.stmt_li[0]) else {
    unreachable!("expected ALTER PUBLICATION");
  };
  let AlterObject::Publication(publication) = &alter.object else {
    unreachable!("expected ALTER PUBLICATION");
  };
  assert_eq!(publication.action, PublicationAction::SetOption);
  assert_eq!(parsed.arena.list_slice(publication.option_li).len(), 1);

  let parsed = parsed!("ALTER PUBLICATION p DROP TABLE t, u");
  let Stmt::Alter(alter) = parsed.stmt(parsed.stmt_li[0]) else {
    unreachable!("expected ALTER PUBLICATION");
  };
  let AlterObject::Publication(publication) = &alter.object else {
    unreachable!("expected ALTER PUBLICATION");
  };
  assert_eq!(publication.action, PublicationAction::DropTable);
  assert_eq!(parsed.arena.list_slice(publication.table_li).len(), 2);

  let parsed = parsed!("ALTER PUBLICATION p OWNER TO alice");
  let Stmt::Alter(alter) = parsed.stmt(parsed.stmt_li[0]) else {
    unreachable!("expected ALTER PUBLICATION");
  };
  let AlterObject::Publication(publication) = &alter.object else {
    unreachable!("expected ALTER PUBLICATION");
  };
  assert_eq!(publication.action, PublicationAction::Owner);
  assert!(publication.owner.is_some());

  let parsed = parsed!("ALTER PUBLICATION p RENAME TO p2");
  let Stmt::Alter(alter) = parsed.stmt(parsed.stmt_li[0]) else {
    unreachable!("expected ALTER PUBLICATION");
  };
  let AlterObject::Publication(publication) = &alter.object else {
    unreachable!("expected ALTER PUBLICATION");
  };
  assert_eq!(publication.action, PublicationAction::Rename);
  assert!(publication.new_name.is_some());

  let parsed = parsed!("DROP PUBLICATION IF EXISTS p, q CASCADE");
  let Stmt::Drop(drop) = parsed.stmt(parsed.stmt_li[0]) else {
    unreachable!("expected DROP PUBLICATION");
  };
  assert_eq!(drop.kind, DropKind::Publication);
  assert_eq!(parsed.arena.list_slice(drop.name_li).len(), 2);
}

#[test]
fn subscription_ddl() {
  let parsed = parsed!(
    "CREATE SUBSCRIPTION s CONNECTION 'host=localhost dbname=app' PUBLICATION p, q \
     WITH (copy_data = true)"
  );
  let Stmt::Create(create) = parsed.stmt(parsed.stmt_li[0]) else {
    unreachable!("expected CREATE SUBSCRIPTION");
  };
  let CreateObject::Subscription(subscription) = &create.object else {
    unreachable!("expected subscription");
  };
  assert!(subscription.conninfo.is_some());
  assert_eq!(
    parsed.arena.list_slice(subscription.publication_li).len(),
    2
  );
  assert_eq!(parsed.arena.list_slice(subscription.option_li).len(), 1);

  let parsed = parsed!("ALTER SUBSCRIPTION s CONNECTION 'host=db2'");
  let Stmt::Alter(alter) = parsed.stmt(parsed.stmt_li[0]) else {
    unreachable!("expected ALTER SUBSCRIPTION");
  };
  let AlterObject::Subscription(subscription) = &alter.object else {
    unreachable!("expected ALTER SUBSCRIPTION");
  };
  assert_eq!(subscription.action, SubscriptionAction::Connection);
  assert!(subscription.conninfo.is_some());

  let parsed = parsed!("ALTER SUBSCRIPTION s SET PUBLICATION p, q WITH (refresh = false)");
  let Stmt::Alter(alter) = parsed.stmt(parsed.stmt_li[0]) else {
    unreachable!("expected ALTER SUBSCRIPTION");
  };
  let AlterObject::Subscription(subscription) = &alter.object else {
    unreachable!("expected ALTER SUBSCRIPTION");
  };
  assert_eq!(subscription.action, SubscriptionAction::SetPublication);
  assert_eq!(
    parsed.arena.list_slice(subscription.publication_li).len(),
    2
  );
  assert_eq!(parsed.arena.list_slice(subscription.option_li).len(), 1);

  let parsed = parsed!("ALTER SUBSCRIPTION s REFRESH PUBLICATION WITH (copy_data = false)");
  let Stmt::Alter(alter) = parsed.stmt(parsed.stmt_li[0]) else {
    unreachable!("expected ALTER SUBSCRIPTION");
  };
  let AlterObject::Subscription(subscription) = &alter.object else {
    unreachable!("expected ALTER SUBSCRIPTION");
  };
  assert_eq!(subscription.action, SubscriptionAction::RefreshPublication);
  assert_eq!(parsed.arena.list_slice(subscription.option_li).len(), 1);

  for (sql, action) in [
    ("ALTER SUBSCRIPTION s ENABLE", SubscriptionAction::Enable),
    ("ALTER SUBSCRIPTION s DISABLE", SubscriptionAction::Disable),
  ] {
    let parsed = parsed!(sql);
    let Stmt::Alter(alter) = parsed.stmt(parsed.stmt_li[0]) else {
      unreachable!("expected ALTER SUBSCRIPTION");
    };
    let AlterObject::Subscription(subscription) = &alter.object else {
      unreachable!("expected ALTER SUBSCRIPTION");
    };
    assert_eq!(subscription.action, action);
  }

  let parsed = parsed!("ALTER SUBSCRIPTION s SET (slot_name = 's_slot')");
  let Stmt::Alter(alter) = parsed.stmt(parsed.stmt_li[0]) else {
    unreachable!("expected ALTER SUBSCRIPTION");
  };
  let AlterObject::Subscription(subscription) = &alter.object else {
    unreachable!("expected ALTER SUBSCRIPTION");
  };
  assert_eq!(subscription.action, SubscriptionAction::SetOption);
  assert_eq!(parsed.arena.list_slice(subscription.option_li).len(), 1);

  let parsed = parsed!("ALTER SUBSCRIPTION s OWNER TO alice");
  let Stmt::Alter(alter) = parsed.stmt(parsed.stmt_li[0]) else {
    unreachable!("expected ALTER SUBSCRIPTION");
  };
  let AlterObject::Subscription(subscription) = &alter.object else {
    unreachable!("expected ALTER SUBSCRIPTION");
  };
  assert_eq!(subscription.action, SubscriptionAction::Owner);
  assert!(subscription.owner.is_some());

  let parsed = parsed!("ALTER SUBSCRIPTION s RENAME TO s2");
  let Stmt::Alter(alter) = parsed.stmt(parsed.stmt_li[0]) else {
    unreachable!("expected ALTER SUBSCRIPTION");
  };
  let AlterObject::Subscription(subscription) = &alter.object else {
    unreachable!("expected ALTER SUBSCRIPTION");
  };
  assert_eq!(subscription.action, SubscriptionAction::Rename);
  assert!(subscription.new_name.is_some());

  let parsed = parsed!("DROP SUBSCRIPTION IF EXISTS s RESTRICT");
  let Stmt::Drop(drop) = parsed.stmt(parsed.stmt_li[0]) else {
    unreachable!("expected DROP SUBSCRIPTION");
  };
  assert_eq!(drop.kind, DropKind::Subscription);
  assert!(drop.if_exists);
}

#[test]
fn base0_admin_ddl_parsing() {
  let drop_db = parsed!(r#"DROP DATABASE IF EXISTS "site$1" WITH (FORCE)"#);
  let Stmt::Drop(drop) = drop_db.stmt(drop_db.stmt_li[0]) else {
    unreachable!("expected DROP DATABASE");
  };
  assert_eq!(drop.kind, DropKind::Database);
  assert!(drop.if_exists);
  assert!(drop.force);
  let names = drop_db.arena.list_slice(drop.name_li);
  assert_eq!(names.len(), 1);
  let Node::Name { part_li, .. } = drop_db.arena.node(names[0]) else {
    unreachable!("expected database name node");
  };
  let parts = drop_db.arena.list_slice(*part_li);
  assert_eq!(parts.len(), 1);
  let Node::Ident(ident) = drop_db.arena.node(parts[0]) else {
    unreachable!("expected database ident");
  };
  assert_eq!(ident.name.as_str(), "site$1");

  let drop_owned = parsed!(r#"DROP OWNED BY "site$1$sub""#);
  assert!(matches!(
    drop_owned.stmt(drop_owned.stmt_li[0]),
    Stmt::Drop(DropStmt {
      kind: DropKind::Owned,
      ..
    })
  ));

  let reassign = parsed!(r#"REASSIGN OWNED BY "site$1$sub" TO "site$1""#);
  assert!(matches!(
    reassign.stmt(reassign.stmt_li[0]),
    Stmt::ReassignOwned(_)
  ));

  for sql in [
    r#"CREATE OPERATOR CLASS public.u64_minmax_ops DEFAULT FOR TYPE public.u64 USING brin AS OPERATOR 1 <, FUNCTION 1 brin_minmax_opcinfo(internal)"#,
    r#"ALTER DATABASE "site$tpl" IS_TEMPLATE = true ALLOW_CONNECTIONS = false"#,
    r#"ALTER DATABASE "site$1" OWNER TO "site$1""#,
    r#"ALTER ROLE "site$1$app" SET role = 'site$1'"#,
    r#"ALTER ROLE "site$1$app" NOLOGIN"#,
    r#"ALTER ROLE "site$1$app" WITH PASSWORD 'secret'"#,
    r#"ALTER SCHEMA public OWNER TO "site$1""#,
    r#"ALTER DEFAULT PRIVILEGES FOR ROLE "site$1" IN SCHEMA public GRANT SELECT ON TABLES TO "site$1$ro""#,
    r#"ALTER TABLE public.uid OWNER TO "site$1""#,
    r#"ALTER VIEW public.v OWNER TO "site$1""#,
    r#"ALTER MATERIALIZED VIEW public.mv OWNER TO "site$1""#,
    r#"ALTER SEQUENCE public.uid_id_seq OWNER TO "site$1""#,
    r#"ALTER FUNCTION public.f(u64) OWNER TO "site$1""#,
    r#"ALTER PROCEDURE public.p(u64) OWNER TO "site$1""#,
    r#"ALTER AGGREGATE public.a(u64) OWNER TO "site$1""#,
    r#"GRANT CONNECT, TEMP ON DATABASE "site$1" TO "site$1""#,
    r#"GRANT SELECT ON ALL TABLES IN SCHEMA public TO "site$1$ro""#,
    r#"GRANT "site$1" TO "site$1$app""#,
    r#"REVOKE CREATE ON SCHEMA public FROM PUBLIC"#,
  ] {
    let _ = parsed!(sql);
  }
}

#[test]
fn drop_database_with_options_is_strict() {
  // `WITH` must be followed by a parenthesised option list for DROP DATABASE.
  assert!(parse("DROP DATABASE app WITH").is_err());
  // A bare `WITH (FORCE)` is accepted only for databases.
  assert!(parse("DROP TABLE app WITH (FORCE)").is_err());
  // Unknown options are rejected instead of being skipped silently.
  assert!(parse("DROP DATABASE app WITH (BOGUS)").is_err());

  let parsed = parsed!("DROP DATABASE app WITH (FORCE)");
  let Stmt::Drop(drop) = parsed.stmt(parsed.stmt_li[0]) else {
    unreachable!("expected DROP DATABASE");
  };
  assert!(drop.force);
  assert_eq!(drop.kind, DropKind::Database);
}
