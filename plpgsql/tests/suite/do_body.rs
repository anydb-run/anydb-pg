//! `DO` blocks keep their conditional statement bodies.

use anydb_pg_plpgsql::{Stmt, compile_do_block, parse_do};

#[test]
fn if_body_keeps_its_statements() {
  let src = r"DO
$body$
BEGIN
    -- Tolerate users who may be using their own migration system rather than
    -- River's. If they are, they will have skipped version 001 containing
    -- `CREATE TABLE river_migration`, so this table won't exist.
    IF (SELECT to_regclass('public.river_migration') IS NOT NULL) THEN
        ALTER TABLE public.river_migration
            RENAME TO river_migration_old;

        CREATE TABLE public.river_migration(
            line TEXT NOT NULL,
            version bigint NOT NULL,
            created_at timestamptz NOT NULL DEFAULT NOW(),
            CONSTRAINT line_length CHECK (char_length(line) > 0 AND char_length(line) < 128),
            CONSTRAINT version_gte_1 CHECK (version >= 1),
            PRIMARY KEY (line, version)
        );

        INSERT INTO public.river_migration
            (created_at, line, version)
        SELECT created_at, 'main', version
        FROM public.river_migration_old;

        DROP TABLE public.river_migration_old;
    END IF;
END;
$body$
LANGUAGE 'plpgsql';";
  let func = parse_do(src).expect("parse DO");
  let Stmt::If { branch_li, .. } = &func.body.stmt_li[0] else {
    panic!("expected IF");
  };
  assert_eq!(branch_li.len(), 1);
  assert_eq!(branch_li[0].1.len(), 4, "body={:#?}", branch_li[0].1);
}

#[test]
fn if_body_sql_pieces_are_non_empty() {
  let src = "DO $body$ BEGIN IF (SELECT true) THEN CREATE TABLE public.t_sql_piece(x int); END IF; END; $body$ LANGUAGE 'plpgsql';";
  let func = parse_do(src).expect("parse DO");
  let Stmt::If { branch_li, .. } = &func.body.stmt_li[0] else {
    panic!("expected IF");
  };
  let body = &branch_li[0].1;
  assert_eq!(body.len(), 1);
  let Stmt::Sql(sql) = &body[0] else {
    panic!("expected SQL statement, got {:#?}", body[0]);
  };
  assert!(!sql.piece_li.is_empty(), "pieces={:#?}", sql.piece_li);
}

#[test]
fn if_not_exists_subquery_condition_compiles() {
  let src = "DO $body$ BEGIN \
    IF NOT EXISTS (SELECT 1 FROM pg_type WHERE typname = 'twofa_type') THEN \
      CREATE TABLE public.t_probe(x int); \
    END IF; \
  END; $body$ LANGUAGE 'plpgsql';";
  let func = compile_do_block(src).expect("compile DO");
  let _ = func;
}
