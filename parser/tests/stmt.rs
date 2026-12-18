//! Focused DML, DDL and control-statement coverage.

use anydb_base::LockStrength;
use anydb_pg_parser::{
  AlterObject, ConflictAction, ConflictTarget, CopyDirection, CopyTarget, CreateObject, DropKind,
  ErrorKind, InsertSource, Node, Stmt, TableLockMode, TransactionKind, TriggerTiming, parse,
};
use anydb_sql_ir::{MergeMatch, PolicyCommand};

mod common;

fn only_stmt<'a>(sql: &'a str, parsed: &'a anydb_pg_parser::Parsed<'a>) -> &'a Stmt<'a> {
  assert_eq!(parsed.stmt_li.len(), 1, "{sql}");
  parsed.stmt(parsed.stmt_li[0])
}

#[test]
fn insert_values_select_and_conflict() {
  let sql = "INSERT INTO t (a, b) VALUES (1, DEFAULT), (2, 3) \
             ON CONFLICT (a) WHERE a > 0 DO UPDATE SET b = excluded.b \
             RETURNING WITH (OLD AS o, NEW AS n) o.*, n.b";
  let parsed = parse(sql).unwrap();
  let Stmt::Insert(insert) = only_stmt(sql, &parsed) else {
    panic!("expected INSERT");
  };
  let InsertSource::Values(row_li) = &insert.source else {
    panic!("expected VALUES");
  };
  assert_eq!(parsed.arena.list_slice(*row_li).len(), 2);
  let conflict = insert.on_conflict.as_ref().expect("ON CONFLICT");
  assert!(matches!(conflict.target, ConflictTarget::Column(_)));
  assert!(matches!(conflict.action, ConflictAction::Update { .. }));
  let returning = insert.returning.as_ref().expect("RETURNING WITH");
  assert_eq!(returning.old_alias.as_ref().unwrap().as_str(), "o");
  assert_eq!(returning.new_alias.as_ref().unwrap().as_str(), "n");

  let sql = "INSERT INTO t SELECT * FROM u";
  let parsed = parse(sql).unwrap();
  let Stmt::Insert(insert) = only_stmt(sql, &parsed) else {
    panic!("expected INSERT");
  };
  assert!(matches!(insert.source, InsertSource::Query(_)));

  let sql = "INSERT INTO t DEFAULT VALUES";
  let parsed = parse(sql).unwrap();
  let Stmt::Insert(insert) = only_stmt(sql, &parsed) else {
    panic!("expected INSERT");
  };
  assert!(matches!(insert.source, InsertSource::DefaultValues));
}

#[test]
fn on_conflict_select_keeps_lock_strength_and_gates() {
  let sql = "INSERT INTO t (a) VALUES (1) \
             ON CONFLICT (a) DO SELECT FOR NO KEY UPDATE WHERE a > 0 RETURNING WITH (OLD AS o, NEW AS n) o.a";
  let parsed = parse(sql).unwrap();
  let Stmt::Insert(insert) = only_stmt(sql, &parsed) else {
    panic!("expected INSERT");
  };
  let conflict = insert.on_conflict.as_ref().expect("ON CONFLICT");
  assert!(matches!(
    conflict.action,
    ConflictAction::Select {
      lock_mode: Some(LockStrength::NoKeyUpdate),
      ..
    }
  ));
  let returning = insert.returning.as_ref().expect("RETURNING WITH");
  assert_eq!(
    returning.old_alias.as_ref().map(|alias| alias.as_str()),
    Some("o")
  );
  assert_eq!(
    returning.new_alias.as_ref().map(|alias| alias.as_str()),
    Some("n")
  );

  for (sql, message) in [
    (
      "insert into t values (1) on conflict (a) do select",
      "ON CONFLICT DO SELECT requires a RETURNING clause",
    ),
    (
      "insert into t values (1) on conflict do select returning *",
      "ON CONFLICT DO SELECT requires inference specification or constraint name",
    ),
    (
      "insert into t values (1) on conflict (a) do select returning with (old as x, new as x) *",
      "table name \"x\" specified more than once",
    ),
    (
      "insert into t values (1) on conflict (a) do select returning with (old as x, old as y) *",
      "OLD cannot be specified multiple times",
    ),
    (
      "insert into t values (1) on conflict (a) do select returning with (old as new) *",
      "table name \"new\" specified more than once",
    ),
    (
      "insert into t values (1) on conflict (a) do select returning with (new as old) *",
      "table name \"old\" specified more than once",
    ),
  ] {
    let error = parse(sql).expect_err(sql);
    assert_eq!(error.sqlstate(), "42601", "{sql}");
    assert_eq!(error.message, message, "{sql}");
  }
}

#[test]
fn update_delete_and_merge() {
  let sql = "UPDATE t SET a = a + 1, b[1] = DEFAULT FROM u WHERE t.id = u.id RETURNING *";
  let parsed = parse(sql).unwrap();
  let Stmt::Update(update) = only_stmt(sql, &parsed) else {
    panic!("expected UPDATE");
  };
  assert_eq!(parsed.arena.list_slice(update.set_li).len(), 2);
  assert_eq!(parsed.arena.list_slice(update.from_li).len(), 1);
  assert!(update.where_clause.is_some());

  let sql = "DELETE FROM t USING u WHERE t.id = u.id RETURNING t.*";
  let parsed = parse(sql).unwrap();
  let Stmt::Delete(delete) = only_stmt(sql, &parsed) else {
    panic!("expected DELETE");
  };
  assert_eq!(parsed.arena.list_slice(delete.using_li).len(), 1);
  assert_eq!(parsed.arena.list_slice(delete.returning_li).len(), 1);

  let sql = "MERGE INTO target t USING source s ON t.id = s.id \
             WHEN MATCHED AND s.delta > 0 THEN UPDATE SET v = s.v \
             WHEN NOT MATCHED THEN INSERT (id, v) VALUES (s.id, s.v) \
             WHEN NOT MATCHED BY SOURCE THEN DELETE";
  let parsed = parse(sql).unwrap();
  let Stmt::Merge(merge) = only_stmt(sql, &parsed) else {
    panic!("expected MERGE");
  };
  assert_eq!(parsed.arena.list_slice(merge.when_li).len(), 3);
  let Node::MergeWhen(third) = parsed.arena.node(parsed.arena.list_slice(merge.when_li)[2]) else {
    panic!("expected MERGE WHEN");
  };
  assert_eq!(third.matched, MergeMatch::NotMatchedBySource);
}

#[test]
fn copy_forms() {
  let sql = "COPY t (a, b) FROM STDIN WITH (FORMAT csv, DELIMITER '|', HEADER true)";
  let parsed = parse(sql).unwrap();
  let Stmt::Copy(copy) = only_stmt(sql, &parsed) else {
    panic!("expected COPY");
  };
  assert_eq!(copy.direction, CopyDirection::From);
  assert!(matches!(copy.target, CopyTarget::Stdin));
  assert_eq!(parsed.arena.list_slice(copy.option_li).len(), 3);

  let sql = "COPY (SELECT * FROM t) TO PROGRAM 'gzip' WITH (FORMAT binary)";
  let parsed = parse(sql).unwrap();
  let Stmt::Copy(copy) = only_stmt(sql, &parsed) else {
    panic!("expected COPY");
  };
  assert_eq!(copy.direction, CopyDirection::To);
  assert!(matches!(copy.target, CopyTarget::Program(_)));
  assert!(copy.query.is_some());
}

#[test]
fn ddl_objects() {
  let sql = "CREATE TABLE t (id int PRIMARY KEY, v int GENERATED ALWAYS AS (id + 1) VIRTUAL, \
             CONSTRAINT uq UNIQUE (v), CHECK (v > 0))";
  let parsed = parse(sql).unwrap();
  let Stmt::Create(create) = only_stmt(sql, &parsed) else {
    panic!("expected CREATE");
  };
  assert!(matches!(create.object, CreateObject::Table(_)));

  let sql = "CREATE UNIQUE INDEX CONCURRENTLY IF NOT EXISTS i ON t USING btree (lower(v)) \
             INCLUDE (id) WHERE v > 0";
  let parsed = parse(sql).unwrap();
  let Stmt::Create(create) = only_stmt(sql, &parsed) else {
    panic!("expected CREATE INDEX");
  };
  let CreateObject::Index(ref index) = create.object else {
    panic!("expected index");
  };
  assert!(index.unique && index.concurrently);
  assert!(index.where_clause.is_some());

  let sql = "CREATE MATERIALIZED VIEW mv AS SELECT 1 WITH NO DATA";
  let parsed = parse(sql).unwrap();
  let Stmt::Create(create) = only_stmt(sql, &parsed) else {
    panic!("expected CREATE VIEW");
  };
  let CreateObject::View(ref view) = create.object else {
    panic!("expected view");
  };
  assert!(view.materialized);
  assert!(view.query.is_some());

  let sql = "CREATE TYPE mood AS ENUM ('sad', 'ok', 'happy')";
  let parsed = parse(sql).unwrap();
  let Stmt::Create(create) = only_stmt(sql, &parsed) else {
    panic!("expected CREATE TYPE");
  };
  let CreateObject::Type(ref ty) = create.object else {
    panic!("expected type");
  };
  assert_eq!(parsed.arena.list_slice(ty.element_li).len(), 3);

  let sql = "CREATE DATABASE app TEMPLATE template0 OWNER alice ENCODING 'UTF8'";
  let parsed = parse(sql).unwrap();
  let Stmt::Create(create) = only_stmt(sql, &parsed) else {
    panic!("expected CREATE DATABASE");
  };
  assert!(matches!(create.object, CreateObject::Database(_)));
}

#[test]
fn security_and_utility_ddl() {
  let sql =
    "CREATE POLICY p ON t AS RESTRICTIVE FOR SELECT TO alice USING (true) WITH CHECK (a > 0)";
  let parsed = parse(sql).unwrap();
  let Stmt::Create(create) = only_stmt(sql, &parsed) else {
    panic!("expected CREATE POLICY");
  };
  let CreateObject::Policy(ref policy) = create.object else {
    panic!("expected policy");
  };
  assert_eq!(policy.command, Some(PolicyCommand::Select));
  assert!(policy.using.is_some() && policy.check.is_some());

  let sql = "CREATE TRIGGER trg BEFORE INSERT OR UPDATE OF a ON t FOR EACH ROW WHEN (true) \
             EXECUTE FUNCTION f()";
  let parsed = parse(sql).unwrap();
  let Stmt::Create(create) = only_stmt(sql, &parsed) else {
    panic!("expected CREATE TRIGGER");
  };
  let CreateObject::Trigger(ref trigger) = create.object else {
    panic!("expected trigger");
  };
  assert_eq!(trigger.timing, Some(TriggerTiming::Before));
  assert!(trigger.for_each_row);

  let sql = "ALTER TABLE t ENABLE ROW LEVEL SECURITY, ADD COLUMN c int DEFAULT 1";
  let parsed = parse(sql).unwrap();
  let Stmt::Alter(alter) = only_stmt(sql, &parsed) else {
    panic!("expected ALTER TABLE");
  };
  let AlterObject::Table(ref table) = alter.object else {
    panic!("expected ALTER TABLE");
  };
  assert_eq!(parsed.arena.list_slice(table.action_li).len(), 2);

  let sql = "DROP TABLE IF EXISTS a, b CASCADE";
  let parsed = parse(sql).unwrap();
  let Stmt::Drop(drop) = only_stmt(sql, &parsed) else {
    panic!("expected DROP");
  };
  assert_eq!(drop.kind, DropKind::Table);
  assert!(drop.if_exists);
  assert_eq!(parsed.arena.list_slice(drop.name_li).len(), 2);

  let sql = "GRANT SELECT, INSERT ON TABLE t TO alice WITH GRANT OPTION";
  let parsed = parse(sql).unwrap();
  let Stmt::Grant(grant) = only_stmt(sql, &parsed) else {
    panic!("expected GRANT");
  };
  assert!(!grant.revoke && grant.grant_option);
  assert_eq!(parsed.arena.list_slice(grant.privilege_li).len(), 2);

  let sql = "TRUNCATE TABLE ONLY a, b RESTART IDENTITY CASCADE";
  let parsed = parse(sql).unwrap();
  let Stmt::Truncate(truncate) = only_stmt(sql, &parsed) else {
    panic!("expected TRUNCATE");
  };
  assert!(truncate.restart_identity && truncate.cascade);
  let table_li = parsed.arena.list_slice(truncate.table_li);
  assert_eq!(table_li.len(), 2);
  assert_eq!(parsed.arena.list_slice(truncate.only_li), &table_li[..1]);

  let sql = "TRUNCATE a, ONLY b";
  let parsed = parse(sql).unwrap();
  let Stmt::Truncate(truncate) = only_stmt(sql, &parsed) else {
    panic!("expected TRUNCATE");
  };
  let table_li = parsed.arena.list_slice(truncate.table_li);
  assert_eq!(parsed.arena.list_slice(truncate.only_li), &table_li[1..]);
}

#[test]
fn transactions_prepare_and_settings() {
  let sql = "BEGIN ISOLATION LEVEL REPEATABLE READ, READ WRITE, DEFERRABLE";
  let parsed = parse(sql).unwrap();
  let Stmt::Transaction(begin) = only_stmt(sql, &parsed) else {
    panic!("expected BEGIN");
  };
  assert_eq!(begin.kind, TransactionKind::Begin);
  assert!(!parsed.arena.list_slice(begin.mode_li).is_empty());

  let sql = "SAVEPOINT s1";
  let parsed = parse(sql).unwrap();
  assert!(matches!(
    only_stmt(sql, &parsed),
    Stmt::Transaction(txn) if txn.kind == TransactionKind::Savepoint
  ));

  let sql = "PREPARE q (int, text) AS SELECT $1, $2";
  let parsed = parse(sql).unwrap();
  let Stmt::Prepare(prepare) = only_stmt(sql, &parsed) else {
    panic!("expected PREPARE");
  };
  assert_eq!(parsed.arena.list_slice(prepare.type_li).len(), 2);

  let sql = "EXECUTE q (1, 'x')";
  let parsed = parse(sql).unwrap();
  let Stmt::Execute(execute) = only_stmt(sql, &parsed) else {
    panic!("expected EXECUTE");
  };
  assert_eq!(parsed.arena.list_slice(execute.arg_li).len(), 2);

  let sql = "SET LOCAL search_path TO app, public";
  let parsed = parse(sql).unwrap();
  let Stmt::Set(set) = only_stmt(sql, &parsed) else {
    panic!("expected SET");
  };
  assert!(set.local);
  assert_eq!(parsed.arena.list_slice(set.value_li).len(), 2);

  let sql = "SHOW TIME ZONE";
  let parsed = parse(sql).unwrap();
  let Stmt::Show(show) = only_stmt(sql, &parsed) else {
    panic!("expected SHOW");
  };
  assert_eq!(parsed.arena.list_slice(show.name).len(), 2);

  let sql = "RESET ALL";
  let parsed = parse(sql).unwrap();
  assert!(matches!(only_stmt(sql, &parsed), Stmt::Reset(_)));
}

#[test]
fn explain_do_listen_and_notify() {
  let sql = "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) SELECT * FROM t";
  let parsed = parse(sql).unwrap();
  let Stmt::Explain(explain) = only_stmt(sql, &parsed) else {
    panic!("expected EXPLAIN");
  };
  assert_eq!(parsed.arena.list_slice(explain.option_li).len(), 3);

  let sql = "DO $$ BEGIN NULL; END $$ LANGUAGE plpgsql";
  let parsed = parse(sql).unwrap();
  let Stmt::Do(do_stmt) = only_stmt(sql, &parsed) else {
    panic!("expected DO");
  };
  assert!(!parsed.arena.list_slice(do_stmt.language).is_empty());

  let sql = "DO $body$ BEGIN NULL; END $body$ LANGUAGE 'plpgsql';";
  let parsed = parse(sql).unwrap();
  let Stmt::Do(do_stmt) = only_stmt(sql, &parsed) else {
    panic!("expected DO");
  };
  assert_eq!(parsed.arena.list_slice(do_stmt.language).len(), 1);

  let sql = "LISTEN channel1; NOTIFY channel1, 'payload'";
  let parsed = parse(sql).unwrap();
  assert_eq!(parsed.stmt_li.len(), 2);
  assert!(matches!(parsed.stmt(parsed.stmt_li[0]), Stmt::Listen(_)));
  let Stmt::Notify(notify) = parsed.stmt(parsed.stmt_li[1]) else {
    panic!("expected NOTIFY");
  };
  assert!(notify.payload.is_some());
}

#[test]
fn create_guards_schema_authorization_and_atomic_body() {
  let sql = "CREATE TABLE IF NOT EXISTS t (a int)";
  let parsed = parse(sql).unwrap();
  let Stmt::Create(create) = only_stmt(sql, &parsed) else {
    panic!("expected CREATE");
  };
  assert!(create.if_not_exists);
  assert!(matches!(create.object, CreateObject::Table(_)));

  let sql = "CREATE SCHEMA AUTHORIZATION joe";
  let parsed = parse(sql).unwrap();
  let Stmt::Create(create) = only_stmt(sql, &parsed) else {
    panic!("expected CREATE SCHEMA");
  };
  let CreateObject::Schema(ref schema) = create.object else {
    panic!("expected schema");
  };
  assert!(parsed.arena.list_slice(schema.name).is_empty());
  assert_eq!(parsed.arena.list_slice(schema.authorization).len(), 1);

  let sql = "CREATE INDEX IF NOT EXISTS i ON t (a)";
  let parsed = parse(sql).unwrap();
  let Stmt::Create(create) = only_stmt(sql, &parsed) else {
    panic!("expected CREATE INDEX");
  };
  assert!(create.if_not_exists);

  // Joins may carry nested ON clauses; `ON CONFLICT` must stay with INSERT.
  let sql =
    "INSERT INTO t SELECT * FROM u JOIN v ON u.id = v.id              ON CONFLICT (id) DO NOTHING";
  let parsed = parse(sql).unwrap();
  assert!(matches!(only_stmt(sql, &parsed), Stmt::Insert(_)));

  // `BEGIN ATOMIC ... END` is one statement even though the body has semicolons.
  let sql = "CREATE FUNCTION f() RETURNS int LANGUAGE sql BEGIN ATOMIC SELECT 1; END";
  let parsed = parse(sql).unwrap();
  assert_eq!(parsed.stmt_li.len(), 1);
  assert!(matches!(only_stmt(sql, &parsed), Stmt::Create(_)));
}

#[test]
fn syntax_errors_are_reported_for_dml_and_ddl() {
  for sql in [
    "INSERT INTO",
    "UPDATE t SET",
    "CREATE TABLE",
    "MERGE INTO t USING s",
  ] {
    let error = parse(sql).unwrap_err();
    assert_eq!(error.kind, ErrorKind::Syntax, "{sql}");
  }
}

#[test]
fn create_table_resolves_multi_word_types() {
  use anydb_base::SqlType;

  let sql = "CREATE TABLE t (\
             a DOUBLE PRECISION, \
             b CHARACTER VARYING(8), \
             c TIMESTAMP WITH TIME ZONE, \
             d BIT VARYING(4))";
  let parsed = parse(sql).unwrap();
  let Stmt::Create(create) = only_stmt(sql, &parsed) else {
    panic!("expected CREATE");
  };
  let CreateObject::Table(def) = &create.object else {
    panic!("expected CREATE TABLE");
  };
  let mut builtin_li = Vec::new();
  for id in parsed.arena.list_slice(def.element_li) {
    let Node::Column(column) = parsed.arena.node(*id) else {
      continue;
    };
    let Node::Type(ty) = parsed.arena.node(column.type_name) else {
      panic!("type node expected");
    };
    builtin_li.push(ty.builtin.expect("built-in type"));
  }
  assert_eq!(
    builtin_li,
    vec![
      SqlType::Float8,
      SqlType::Varchar,
      SqlType::TimestampTz,
      SqlType::VarBit,
    ]
  );
}

#[test]
fn do_block_with_quoted_language_and_multiline_body() {
  let sql = "DO\n$body$\nBEGIN\n  IF (SELECT to_regclass('public.river_migration') IS NOT NULL) THEN\n    DROP TABLE public.river_migration_old;\n  END IF;\nEND;\n$body$\nLANGUAGE 'plpgsql';";
  let parsed = parse(sql).unwrap();
  let Stmt::Do(do_stmt) = only_stmt(sql, &parsed) else {
    panic!("expected DO");
  };
  assert_eq!(parsed.arena.list_slice(do_stmt.language).len(), 1);
}

#[test]
fn lock_table_modes_and_nowait_are_typed() {
  let cases = [
    (
      "LOCK TABLE t",
      TableLockMode::AccessExclusive,
      false,
      vec!["t"],
    ),
    ("LOCK t", TableLockMode::AccessExclusive, false, vec!["t"]),
    (
      "LOCK TABLE t IN ACCESS SHARE MODE",
      TableLockMode::AccessShare,
      false,
      vec!["t"],
    ),
    (
      "LOCK TABLE t IN ROW SHARE MODE",
      TableLockMode::RowShare,
      false,
      vec!["t"],
    ),
    (
      "LOCK TABLE t IN ROW EXCLUSIVE MODE",
      TableLockMode::RowExclusive,
      false,
      vec!["t"],
    ),
    (
      "LOCK TABLE t IN SHARE UPDATE EXCLUSIVE MODE",
      TableLockMode::ShareUpdateExclusive,
      false,
      vec!["t"],
    ),
    (
      "LOCK TABLE t IN SHARE MODE",
      TableLockMode::Share,
      false,
      vec!["t"],
    ),
    (
      "LOCK TABLE t IN SHARE ROW EXCLUSIVE MODE",
      TableLockMode::ShareRowExclusive,
      false,
      vec!["t"],
    ),
    (
      "LOCK TABLE t IN EXCLUSIVE MODE",
      TableLockMode::Exclusive,
      false,
      vec!["t"],
    ),
    (
      "LOCK TABLE t IN ACCESS EXCLUSIVE MODE NOWAIT",
      TableLockMode::AccessExclusive,
      true,
      vec!["t"],
    ),
    (
      "LOCK TABLE ONLY s.a, b NOWAIT",
      TableLockMode::AccessExclusive,
      true,
      vec!["s.a", "b"],
    ),
  ];
  for (sql, mode, nowait, names) in cases {
    let parsed = parse(sql).unwrap_or_else(|err| panic!("{sql}: {err}"));
    let Stmt::Lock(lock) = only_stmt(sql, &parsed) else {
      panic!("expected LOCK for {sql}");
    };
    assert_eq!(lock.mode, mode, "{sql}");
    assert_eq!(lock.nowait, nowait, "{sql}");
    let got: Vec<String> = parsed
      .arena
      .list_slice(lock.table_li)
      .iter()
      .map(|&id| match parsed.arena.node(id) {
        Node::Ident(ident) => ident.as_str().to_owned(),
        Node::Name { part_li, .. } => parsed
          .arena
          .list_slice(*part_li)
          .iter()
          .filter_map(|&part| match parsed.arena.node(part) {
            Node::Ident(ident) => Some(ident.as_str().to_owned()),
            _ => None,
          })
          .collect::<Vec<_>>()
          .join("."),
        _ => panic!("unexpected relation node for {sql}"),
      })
      .collect();
    assert_eq!(got, names, "{sql}");
  }
  assert_eq!(
    parse("LOCK TABLE t IN BOGUS MODE").unwrap_err().kind,
    ErrorKind::Syntax
  );
}
