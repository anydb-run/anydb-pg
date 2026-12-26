//! Regression coverage for `r7e26`: autocommit view `INSTEAD OF` DML must
//! release the durable table locks taken by the statement on both success and
//! error paths so another session can lock the referenced table immediately.

use std::{error, rc::Rc};

use anydb_base::TimeoutCeiling;
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, auth::try_auth_lookup};
use ddl_error::run_err;
use ddl_query::run;
use hio::MockRuntime;
use support::SimEngine;

use crate::{ddl_error, ddl_query, support};

type TestResult = Result<(), Box<dyn error::Error>>;

const VIEW_SETUP: &str = r#"
CREATE TABLE public.src_t (id int8 PRIMARY KEY, v int8);
CREATE TABLE public.base_t (id int8 PRIMARY KEY, v int8);
INSERT INTO public.src_t VALUES (1, 10), (2, 20);
CREATE FUNCTION public.v_io_fn() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF TG_OP = 'INSERT' THEN
    IF NEW.id = 999 THEN
      RAISE EXCEPTION 'boom';
    END IF;
    INSERT INTO public.base_t VALUES (NEW.id, NEW.v);
    RETURN NEW;
  ELSIF TG_OP = 'UPDATE' THEN
    IF NEW.v = 999 THEN
      RAISE EXCEPTION 'boom';
    END IF;
    UPDATE public.base_t SET v = NEW.v WHERE id = OLD.id;
    RETURN NEW;
  ELSE
    IF OLD.id = 2 THEN
      RAISE EXCEPTION 'boom';
    END IF;
    DELETE FROM public.base_t WHERE id = OLD.id;
    RETURN OLD;
  END IF;
END $$;
CREATE VIEW public.v AS SELECT id, v FROM public.base_t;
CREATE TRIGGER v_io INSTEAD OF INSERT OR UPDATE OR DELETE ON public.v
  FOR EACH ROW EXECUTE FUNCTION public.v_io_fn();
"#;

async fn assert_table_free(
  session: &mut EmbedSqlSession<ScopedMemKvStore>,
  label: &str,
) -> TestResult {
  run(session, "BEGIN").await?;
  if let Err(err) = run(
    session,
    "LOCK TABLE public.src_t IN ACCESS EXCLUSIVE MODE NOWAIT",
  )
  .await
  {
    return Err(format!("{label}: durable lock was not released: {err}").into());
  }
  run(session, "ROLLBACK").await?;
  Ok(())
}

#[test]
fn view_instead_of_autocommit_releases_table_locks() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let core_a = Rc::new(support::mock_engine(&cfg)?);
    let core_b = Rc::new(core_a.clone_core(&cfg)?);
    let (org, db, role) = core_a
      .seed("r7e26_org", "r7e26_db", "alice", TimeoutCeiling::default())
      .await?;
    let auth = try_auth_lookup(org, db, role)
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity
      .clone();
    let mut s1 = EmbedSqlSession::new(Rc::clone(&core_a), auth.clone());
    let mut s2 = EmbedSqlSession::new(core_b, auth);

    run(&mut s1, VIEW_SETUP).await?;

    // INSERT success and failure.
    run(
      &mut s1,
      "INSERT INTO public.v SELECT id, v FROM public.src_t WHERE id = 1",
    )
    .await?;
    assert_table_free(&mut s2, "insert success").await?;
    assert_eq!(
      run_err(
        &mut s1,
        "INSERT INTO public.v SELECT 999, v FROM public.src_t WHERE id = 1",
      )
      .await?
      .sqlstate,
      "P0001"
    );
    assert_table_free(&mut s2, "insert error").await?;

    // Seed row 2 without referencing src_t for the DELETE failure trigger.
    run(&mut s1, "INSERT INTO public.v VALUES (2, 20)").await?;

    // UPDATE success and failure.
    run(
      &mut s1,
      "UPDATE public.v SET v = 21 WHERE id IN (SELECT id FROM public.src_t WHERE id = 1)",
    )
    .await?;
    assert_table_free(&mut s2, "update success").await?;
    assert_eq!(
      run_err(
        &mut s1,
        "UPDATE public.v SET v = 999 WHERE id IN (SELECT id FROM public.src_t WHERE id = 1)",
      )
      .await?
      .sqlstate,
      "P0001"
    );
    assert_table_free(&mut s2, "update error").await?;

    // DELETE success and failure.
    run(
      &mut s1,
      "DELETE FROM public.v WHERE id = 1 AND id IN (SELECT id FROM public.src_t WHERE id = 1)",
    )
    .await?;
    assert_table_free(&mut s2, "delete success").await?;
    assert_eq!(
      run_err(
        &mut s1,
        "DELETE FROM public.v WHERE id = 2 AND id IN (SELECT id FROM public.src_t WHERE id = 2)",
      )
      .await?
      .sqlstate,
      "P0001"
    );
    assert_table_free(&mut s2, "delete error").await?;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
