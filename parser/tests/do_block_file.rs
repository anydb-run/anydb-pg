//! Regression: a full `DO $body$ ... $body$ LANGUAGE 'plpgsql'` block from a
//! real migration must parse as one statement, including its comments.

use anydb_pg_parser::{Stmt, parse};

#[test]
fn migration_do_block_parses_as_one_statement() {
  let sql = r"--
-- Rebuild the migration table so it's based on `(line, version)`.
--

DO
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
  let parsed = parse(sql).expect("parse DO block");
  assert_eq!(parsed.stmt_li.len(), 1);
  assert!(matches!(parsed.stmt(parsed.stmt_li[0]), Stmt::Do(_)));
}
