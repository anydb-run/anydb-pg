use super::*;

#[test]
fn dml_from_using_pk_returning_constraints_and_binary_portal() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (_engine, mut session) = new_session().await?;
    exec_ok(
      &mut session,
      "CREATE TABLE parent_ref (pid int8 PRIMARY KEY)",
    )
    .await?;
    exec_ok(&mut session, "INSERT INTO parent_ref VALUES (1), (2)").await?;
    exec_ok(
      &mut session,
      "CREATE TABLE items (id int8 PRIMARY KEY, p_id int8 REFERENCES parent_ref (pid), qty int8 NOT NULL CHECK (qty >= 0), tag text UNIQUE)",
    )
    .await?;
    exec_ok(
      &mut session,
      "CREATE TABLE staging (id int8 PRIMARY KEY, delta int8)",
    )
    .await?;
    exec_ok(&mut session, "INSERT INTO items VALUES (1, 1, 10, 't1'), (2, 1, 20, 't2')").await?;
    exec_ok(&mut session, "INSERT INTO staging VALUES (1, 5)").await?;

    // UPDATE ... FROM and RETURNING WITH (OLD AS ..., NEW AS ...).
    let upd_from_ret = run_rows(
      &mut session,
      "UPDATE items SET qty = items.qty + s.delta FROM staging s WHERE items.id = s.id RETURNING items.id, items.qty",
    )
    .await?;
    assert_eq!(
      upd_from_ret,
      vec![vec![Some(b"1".to_vec()), Some(b"15".to_vec())]]
    );
    let upd_old_new = run_rows(
      &mut session,
      "UPDATE items SET qty = qty + 1 WHERE id = 1 RETURNING WITH (OLD AS o, NEW AS n) o.qty, n.qty",
    )
    .await?;
    assert_eq!(
      upd_old_new,
      vec![vec![Some(b"15".to_vec()), Some(b"16".to_vec())]]
    );

    // PK update: delete old handle + insert new handle.
    exec_ok(&mut session, "UPDATE items SET id = 99 WHERE id = 2").await?;
    let after_pk = run_rows(&mut session, "SELECT id, tag FROM items ORDER BY id").await?;
    assert_eq!(
      after_pk,
      vec![
        vec![Some(b"1".to_vec()), Some(b"t1".to_vec())],
        vec![Some(b"99".to_vec()), Some(b"t2".to_vec())],
      ]
    );

    // DELETE ... USING.
    let del_ret = run_rows(
      &mut session,
      "DELETE FROM items USING staging s WHERE items.id = s.id RETURNING items.id",
    )
    .await?;
    assert_eq!(del_ret, vec![vec![Some(b"1".to_vec())]]);

    // Constraint enforcement: NOT NULL (23502), CHECK (23514), UNIQUE (23505), FK (23503).
    assert_eq!(
      diag_code(
        exec_err(
          &mut session,
          "INSERT INTO items VALUES (3, 1, NULL, 't3')"
        )
        .await
      ),
      "23502"
    );
    assert_eq!(
      diag_code(exec_err(&mut session, "INSERT INTO items VALUES (3, 1, -1, 't3')").await),
      "23514"
    );
    assert_eq!(
      diag_code(
        exec_err(
          &mut session,
          "INSERT INTO items VALUES (4, 1, 1, 't2')"
        )
        .await
      ),
      "23505"
    );
    assert_eq!(
      diag_code(
        exec_err(
          &mut session,
          "INSERT INTO items VALUES (5, 777, 1, 't5')"
        )
        .await
      ),
      "23503"
    );

    // Extended query protocol: binary parameter and binary result format codes.
    session
      .parse("q_bin", "SELECT id, tag FROM items WHERE id = $1", &[Oid::new(20)], TimeoutBudget::empty(), &AbortSource::new().token())
      .await
      .map_err(diag)?;
    let bin_param = 99_i64.to_be_bytes();
    session
      .bind(BindReq { portal: "p_bin", stmt: "q_bin", param_format_li: &[FormatCode::Binary], param_val_li: &[Some(bin_param.as_slice())], result_format_li: &[FormatCode::Binary, FormatCode::Text] })
      .await
      .map_err(diag)?;
    let abort = AbortSource::new();
    let out = session
      .execute_portal("p_bin", 0, TimeoutBudget::empty(), &abort.token())
      .await
      .map_err(diag)?;
    match out {
      ExecOutput::RowSet(batch) => {
        assert_eq!(batch.row_li.len(), 1);
        assert_eq!(batch.row_li[0][0], Some(99_i64.to_be_bytes().as_slice()));
        assert_eq!(batch.row_li[0][1], Some(b"t2".as_slice()));
      }
      ExecOutput::Command { .. }
      | ExecOutput::CopyIn { .. }
      | ExecOutput::CopyOut { .. } => {
        panic!("expected row set for extended binary portal")
      }
    }
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
