//! Compiler diagnostics and anonymous `DO` blocks.

use anydb_base::OwnedDatum;
use anydb_pg_plpgsql::{CallCfg, compile_create, compile_do_block};

use crate::support::{MockHost, invoke, invoke_do};

#[test]
fn compile_create_rejections_report_sqlstates() {
  struct Case {
    name: &'static str,
    sql: &'static str,
    sqlstate: &'static str,
  }

  let cases = [
    Case {
      name: "unknown_variable_is_a_compile_error",
      sql: "CREATE FUNCTION f() RETURNS int LANGUAGE plpgsql AS $$ BEGIN missing := 1; RETURN 1; END; $$;",
      sqlstate: "42703",
    },
    Case {
      name: "duplicate_declaration_is_rejected",
      sql: "CREATE FUNCTION f() RETURNS int LANGUAGE plpgsql AS $$ DECLARE a int; a int; BEGIN RETURN 1; END; $$;",
      sqlstate: "42701",
    },
    Case {
      name: "non_plpgsql_language_is_rejected",
      sql: "CREATE FUNCTION f() RETURNS int LANGUAGE sql AS $$ SELECT 1; $$;",
      sqlstate: "0A000",
    },
    Case {
      name: "malformed_body_is_rejected",
      sql: "CREATE FUNCTION f() RETURNS int LANGUAGE plpgsql AS $$ BEGIN IF THEN END IF; END; $$;",
      sqlstate: "42601",
    },
    Case {
      name: "missing_end_is_rejected",
      sql: "CREATE FUNCTION f() RETURNS int LANGUAGE plpgsql AS $$ BEGIN RETURN 1; $$;",
      sqlstate: "42601",
    },
    Case {
      name: "unknown_exception_condition_is_rejected",
      sql: "CREATE FUNCTION f() RETURNS int LANGUAGE plpgsql AS $$ BEGIN NULL; EXCEPTION WHEN no_such_condition THEN NULL; END; $$;",
      sqlstate: "42704",
    },
    Case {
      name: "invalid_raise_sqlstate_length_is_rejected",
      sql: "CREATE FUNCTION f() RETURNS int LANGUAGE plpgsql AS $$ BEGIN RAISE SQLSTATE '123'; END; $$;",
      sqlstate: "22023",
    },
    Case {
      name: "return_next_requires_a_set_function",
      sql: "CREATE FUNCTION f() RETURNS int LANGUAGE plpgsql AS $$ BEGIN RETURN NEXT 1; END; $$;",
      sqlstate: "42804",
    },
    Case {
      name: "explicit_cursor_is_not_supported",
      sql: "CREATE FUNCTION f() RETURNS int LANGUAGE plpgsql AS $$ DECLARE c CURSOR FOR SELECT 1; BEGIN RETURN 1; END; $$;",
      sqlstate: "0A000",
    },
    Case {
      name: "constant_requires_an_initial_value",
      sql: "CREATE FUNCTION f() RETURNS int LANGUAGE plpgsql AS $$ DECLARE k CONSTANT int; BEGIN RETURN 0; END; $$;",
      sqlstate: "42601",
    },
    Case {
      name: "assignment_to_a_constant_is_rejected",
      sql: "CREATE FUNCTION f() RETURNS int LANGUAGE plpgsql AS $$ DECLARE k CONSTANT int := 1; BEGIN k := 2; RETURN k; END; $$;",
      sqlstate: "42601",
    },
    Case {
      name: "field_assignment_to_a_constant_record_is_rejected",
      sql: "CREATE FUNCTION f() RETURNS int LANGUAGE plpgsql AS $$ DECLARE r CONSTANT record := NULL; BEGIN r.x := 1; RETURN 1; END; $$;",
      sqlstate: "42601",
    },
    Case {
      name: "stacked_diagnostics_rejects_row_count",
      sql: "CREATE FUNCTION f() RETURNS int LANGUAGE plpgsql AS $$ DECLARE n int; BEGIN NULL; EXCEPTION WHEN OTHERS THEN GET STACKED DIAGNOSTICS n = ROW_COUNT; END; $$;",
      sqlstate: "42601",
    },
    Case {
      name: "current_diagnostics_rejects_exception_item",
      sql: "CREATE FUNCTION f() RETURNS int LANGUAGE plpgsql AS $$ DECLARE m text; BEGIN GET CURRENT DIAGNOSTICS m = MESSAGE_TEXT; RETURN 0; END; $$;",
      sqlstate: "42601",
    },
    Case {
      name: "end_if_rejects_trailing_token",
      sql: "CREATE FUNCTION f() RETURNS int LANGUAGE plpgsql AS $$ BEGIN IF true THEN NULL; END IF foo; RETURN 0; END; $$;",
      sqlstate: "42601",
    },
    Case {
      name: "end_label_must_match_the_block_label",
      sql: "CREATE FUNCTION f() RETURNS int LANGUAGE plpgsql AS $$ BEGIN <<a>> BEGIN NULL; END b; RETURN 1; END; $$;",
      sqlstate: "42601",
    },
    Case {
      name: "end_label_must_match_the_loop_label",
      sql: "CREATE FUNCTION f() RETURNS int LANGUAGE plpgsql AS $$ BEGIN <<lp>> LOOP NULL; END LOOP wrong; RETURN 1; END; $$;",
      sqlstate: "42601",
    },
    Case {
      name: "nested_block_requires_a_semicolon",
      sql: "CREATE FUNCTION f() RETURNS int LANGUAGE plpgsql AS $$ BEGIN BEGIN NULL; END RETURN 1; END; $$;",
      sqlstate: "42601",
    },
    Case {
      name: "end_if_cannot_close_a_block",
      sql: "CREATE FUNCTION f() RETURNS int LANGUAGE plpgsql AS $$ BEGIN NULL; END IF; $$;",
      sqlstate: "42601",
    },
    Case {
      name: "trailing_token_after_create_is_rejected",
      sql: "CREATE FUNCTION f() RETURNS int LANGUAGE plpgsql AS $$ BEGIN RETURN 1; END; $$; garbage",
      sqlstate: "42601",
    },
    Case {
      name: "into_target_list_rejects_trailing_token",
      sql: "CREATE FUNCTION f() RETURNS int LANGUAGE plpgsql AS $$ DECLARE a int; BEGIN SELECT v INTO a b FROM t; RETURN a; END; $$;",
      sqlstate: "42601",
    },
    Case {
      name: "assignment_to_a_staged_constant_is_rejected",
      sql: "CREATE FUNCTION f(x text) RETURNS text LANGUAGE plpgsql AS $$ DECLARE k CONSTANT text := upper(x); BEGIN k := 'y'; RETURN k; END; $$;",
      sqlstate: "42601",
    },
  ];

  for case in cases {
    let error = compile_create(case.sql).expect_err(case.name);
    assert_eq!(error.sqlstate(), case.sqlstate, "{}", case.name);
  }
}

#[test]
fn anonymous_do_block_runs() {
  let func = compile_do_block("DO $$ DECLARE value int := 0; BEGIN value := value + 1; END $$;")
    .expect("compiles");
  let mut host = MockHost::new();
  let result = invoke_do(&func, &mut host).expect("runs");
  assert!(result.scalar.is_none());
  assert!(result.row_li.is_empty());
}

#[test]
fn create_or_replace_is_accepted() {
  let func = compile_create(
    "CREATE OR REPLACE FUNCTION f() RETURNS int LANGUAGE plpgsql AS $$ BEGIN RETURN 1; END; $$;",
  )
  .expect("compiles");
  let mut host = MockHost::new();
  let result = invoke(&func, &mut host, &[], CallCfg::nested()).expect("runs");
  assert_eq!(result.scalar, Some(OwnedDatum::Int4(1)));
}

#[test]
fn assigning_null_to_a_not_null_variable_is_rejected() {
  let func = compile_create(
    "CREATE FUNCTION f() RETURNS int LANGUAGE plpgsql AS $$ DECLARE k int NOT NULL := 1; BEGIN k := NULL; RETURN 0; END; $$;",
  )
  .expect("compiles");
  let mut host = MockHost::new();
  let error = invoke(&func, &mut host, &[], CallCfg::nested()).expect_err("null assignment");
  assert_eq!(error.sqlstate(), "22004");
}

#[test]
fn not_null_declaration_without_default_is_rejected() {
  let func = compile_create(
    "CREATE FUNCTION f() RETURNS int LANGUAGE plpgsql AS $$ DECLARE k int NOT NULL; BEGIN RETURN 0; END; $$;",
  )
  .expect("compiles");
  let mut host = MockHost::new();
  let error = invoke(&func, &mut host, &[], CallCfg::nested()).expect_err("implicit null");
  assert_eq!(error.sqlstate(), "22004");
}

#[test]
fn trailing_token_after_do_is_rejected() {
  let error = compile_do_block("DO $$ BEGIN NULL; END $$; garbage").expect_err("trailing do token");
  assert_eq!(error.sqlstate(), "42601");
}

#[test]
fn quoted_do_language_with_subquery_condition_compiles() {
  let sql = "DO\n$body$\nBEGIN\n  IF (SELECT to_regclass('public.river_migration') IS NOT NULL) THEN\n    DROP TABLE public.river_migration_old;\n  END IF;\nEND;\n$body$\nLANGUAGE 'plpgsql';";
  compile_do_block(sql).expect("quoted DO language");
}

#[test]
fn migration_do_block_compiles() {
  let sql = r"DO
$body$
BEGIN
    IF (SELECT to_regclass('public.river_migration') IS NOT NULL) THEN
        ALTER TABLE public.river_migration
            RENAME TO river_migration_old;

        CREATE TABLE public.river_migration(
            line TEXT NOT NULL,
            version bigint NOT NULL,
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
  compile_do_block(sql).expect("migration DO block");
}
