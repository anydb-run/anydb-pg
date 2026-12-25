//! Regression tests for PL/pgSQL static type classification (`R3L9_02`).

use anydb_pg_plpgsql::{Error, RetKind, compile_create};

#[test]
fn record_array_is_classified_as_array_not_record() {
  let func = compile_create(
    r#"
    CREATE FUNCTION push_rec(p record[]) RETURNS void LANGUAGE plpgsql AS $$
    DECLARE
      x record[];
    BEGIN
      x[1] := p[1];
    END;
    $$;
    "#,
  )
  .expect("record[] parameter and local variable must compile as arrays");
  assert_eq!(func.ret, RetKind::Void);

  let err = compile_create(
    r#"
    CREATE FUNCTION bad_field_on_rec_arr() RETURNS void LANGUAGE plpgsql AS $$
    DECLARE
      x record[];
    BEGIN
      x.id := 1;
    END;
    $$;
    "#,
  )
  .expect_err("record[] must not be misclassified as Ty::Record");
  assert!(
    matches!(err, Error::TypeMismatch(ref msg) if msg.contains("is not a record variable")),
    "unexpected error: {err:?}"
  );
}

#[test]
fn exact_record_and_rowtype_variants_are_classified_as_record() {
  for type_name in ["record", "pg_catalog.record", "public.orders%ROWTYPE"] {
    let assign_src = format!(
      r#"
      CREATE FUNCTION rec_field_{tag}() RETURNS void LANGUAGE plpgsql AS $$
      DECLARE
        r {type_name};
      BEGIN
        r.id := 1;
      END;
      $$;
      "#,
      tag = if type_name.contains('%') {
        "rowtype"
      } else if type_name.contains('.') {
        "catalog"
      } else {
        "plain"
      }
    );
    compile_create(&assign_src).expect("record/rowtype variable must allow field assignment");

    let ret_one = compile_create(&format!(
      "CREATE FUNCTION f_one() RETURNS {type_name} LANGUAGE plpgsql AS $$ BEGIN RETURN; END; $$;"
    ))
    .expect("record/rowtype return type must compile");
    assert_eq!(ret_one.ret, RetKind::Record, "type={type_name}");

    let ret_set = compile_create(&format!(
      "CREATE FUNCTION f_set() RETURNS SETOF {type_name} LANGUAGE plpgsql AS $$ BEGIN RETURN; END; $$;"
    ))
    .expect("SETOF record/rowtype return type must compile");
    assert_eq!(ret_set.ret, RetKind::Table, "type={type_name}");
  }
}

#[test]
fn user_types_containing_record_or_ending_with_array_are_not_misclassified() {
  for type_name in ["record_id", "audit_record", "billing_record"] {
    let scalar_ret = compile_create(&format!(
      "CREATE FUNCTION ret_scalar() RETURNS {type_name} LANGUAGE plpgsql AS $$ BEGIN RETURN NULL; END; $$;"
    ))
    .expect("user scalar type containing 'record' must compile");
    assert_eq!(scalar_ret.ret, RetKind::Scalar, "type={type_name}");

    let setof_ret = compile_create(&format!(
      "CREATE FUNCTION ret_setof() RETURNS SETOF {type_name} LANGUAGE plpgsql AS $$ BEGIN RETURN; END; $$;"
    ))
    .expect("SETOF user scalar type containing 'record' must compile");
    assert_eq!(
      setof_ret.ret,
      RetKind::SetOfScalar,
      "RETURNS SETOF {type_name} must not compile as RetKind::Table"
    );

    compile_create(&format!(
      r#"
      CREATE FUNCTION assign_whole(v {type_name}) RETURNS {type_name} LANGUAGE plpgsql AS $$
      DECLARE
        x {type_name};
      BEGIN
        x := v;
        RETURN x;
      END;
      $$;
      "#
    ))
    .expect("user type containing 'record' must allow whole-variable assignment");

    let field_err = compile_create(&format!(
      r#"
      CREATE FUNCTION reject_field() RETURNS void LANGUAGE plpgsql AS $$
      DECLARE
        x {type_name};
      BEGIN
        x.id := 1;
      END;
      $$;
      "#
    ))
    .expect_err("user type containing 'record' must not be misclassified as Ty::Record");
    assert!(
      matches!(field_err, Error::TypeMismatch(ref msg) if msg.contains("is not a record variable")),
      "unexpected error for {type_name}: {field_err:?}"
    );
  }

  for non_array in ["my_array", "bytearray_t"] {
    let arr_err = compile_create(&format!(
      r#"
      CREATE FUNCTION reject_idx() RETURNS void LANGUAGE plpgsql AS $$
      DECLARE
        x {non_array};
      BEGIN
        x[1] := 1;
      END;
      $$;
      "#
    ))
    .expect_err("user type ending with 'array' must not be misclassified as Ty::Array");
    assert!(
      matches!(arr_err, Error::TypeMismatch(ref msg) if msg.contains("is not an array variable")),
      "unexpected error for {non_array}: {arr_err:?}"
    );
  }

  let sql_array_kw = compile_create(
    r#"
    CREATE FUNCTION accept_sql_array_kw() RETURNS void LANGUAGE plpgsql AS $$
    DECLARE
      x integer array;
      y text ARRAY[4];
    BEGIN
      x[1] := 1;
      y[1] := 'ok';
    END;
    $$;
    "#,
  )
  .expect("standard SQL whitespace ARRAY modifier must still classify as Ty::Array");
  assert_eq!(sql_array_kw.ret, RetKind::Void);
}

#[test]
fn returns_setof_record_array_is_not_table() {
  let func = compile_create(
    "CREATE FUNCTION f_rec_arr() RETURNS SETOF record[] LANGUAGE plpgsql AS $$ BEGIN RETURN; END; $$;",
  )
  .expect("RETURNS SETOF record[] must compile");
  assert_eq!(func.ret, RetKind::SetOfScalar);
}
