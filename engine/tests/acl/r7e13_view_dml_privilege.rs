//! INSTEAD OF view DML must enforce the view's own INSERT/UPDATE/DELETE ACL
//! before firing any trigger (`r7e13`).

use hio::MockRuntime;
use owner::{build, session};
use pl_sql::{cell_str, exec_all, exec_err};

use crate::{owner, pl_sql};

type TestResult = Result<(), String>;

const ROLE_SETUP: &str = r#"
CREATE ROLE alice LOGIN PASSWORD 'p' NOSUPERUSER NOCREATEDB NOCREATEROLE;
CREATE ROLE bob LOGIN PASSWORD 'p' NOSUPERUSER NOCREATEDB NOCREATEROLE;
CREATE ROLE grp NOLOGIN;
GRANT CONNECT ON DATABASE main_db TO alice, bob, grp;
GRANT USAGE ON SCHEMA public TO alice, bob, grp;
"#;

const VIEW_SETUP: &str = r#"
CREATE TABLE public.base_t (id int8 PRIMARY KEY, v int8);
CREATE TABLE public.trace_t (id int8, op text);
CREATE FUNCTION public.v_io_fn() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF TG_OP = 'INSERT' THEN
    INSERT INTO trace_t VALUES (NEW.id, TG_OP);
    INSERT INTO base_t VALUES (NEW.id, NEW.v);
    RETURN NEW;
  ELSIF TG_OP = 'UPDATE' THEN
    INSERT INTO trace_t VALUES (NEW.id, TG_OP);
    UPDATE base_t SET v = NEW.v WHERE id = OLD.id;
    RETURN NEW;
  ELSE
    INSERT INTO trace_t VALUES (OLD.id, TG_OP);
    DELETE FROM base_t WHERE id = OLD.id;
    RETURN OLD;
  END IF;
END $$;
CREATE VIEW public.v AS SELECT id, v FROM public.base_t;
CREATE TRIGGER v_io INSTEAD OF INSERT OR UPDATE OR DELETE ON public.v
  FOR EACH ROW EXECUTE FUNCTION public.v_io_fn();
GRANT SELECT, INSERT, UPDATE, DELETE ON public.base_t TO alice, bob;
GRANT INSERT ON public.trace_t TO alice, bob;
"#;

#[test]
fn view_instead_of_dml_checks_view_privileges() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let org = "r7e13_view_dml";
    let f = build(org).await?;
    let mut admin = f.admin;
    exec_all(&mut admin, &format!("{ROLE_SETUP}{VIEW_SETUP}"))
      .await
      .map_err(|e| format!("setup: {e}"))?;
    let mut alice = session(&f.engine, &f.auth, org, "alice").await?;

    assert_eq!(
      exec_err(&mut alice, "INSERT INTO public.v VALUES (1, 10)").await?,
      "42501"
    );
    assert_eq!(
      cell_str(&mut admin, "SELECT count(*)::text FROM public.trace_t")
        .await?
        .as_deref(),
      Some("0")
    );

    // UPDATE and DELETE need SELECT plus their own view privilege.
    exec_all(&mut admin, "GRANT SELECT ON public.v TO alice")
      .await
      .map_err(|e| format!("grant select: {e}"))?;
    assert_eq!(
      exec_err(&mut alice, "UPDATE public.v SET v = 20 WHERE id = 1").await?,
      "42501"
    );
    assert_eq!(
      exec_err(&mut alice, "DELETE FROM public.v WHERE id = 1").await?,
      "42501"
    );
    assert_eq!(
      cell_str(&mut admin, "SELECT count(*)::text FROM public.trace_t")
        .await?
        .as_deref(),
      Some("0")
    );

    exec_all(
      &mut admin,
      "GRANT INSERT, UPDATE, DELETE ON public.v TO alice",
    )
    .await?;
    exec_all(&mut alice, "INSERT INTO public.v VALUES (1, 10)")
      .await
      .map_err(|e| format!("insert: {e}"))?;
    exec_all(&mut alice, "UPDATE public.v SET v = 20 WHERE id = 1")
      .await
      .map_err(|e| format!("update: {e}"))?;
    exec_all(&mut alice, "DELETE FROM public.v WHERE id = 1")
      .await
      .map_err(|e| format!("delete: {e}"))?;
    assert_eq!(
      cell_str(&mut admin, "SELECT count(*)::text FROM public.trace_t")
        .await?
        .as_deref(),
      Some("3")
    );

    // Inherited role grants satisfy the view check for a member role.
    exec_all(
      &mut admin,
      "GRANT INSERT ON public.v TO grp; GRANT grp TO bob;",
    )
    .await?;
    let mut bob = session(&f.engine, &f.auth, org, "bob").await?;
    exec_all(&mut bob, "INSERT INTO public.v VALUES (7, 70)")
      .await
      .map_err(|e| format!("bob insert: {e}"))?;
    assert_eq!(
      cell_str(&mut admin, "SELECT count(*)::text FROM public.trace_t")
        .await?
        .as_deref(),
      Some("4")
    );

    // RETURNING requires SELECT on the view alongside INSERT.
    exec_all(&mut admin, "REVOKE SELECT ON public.v FROM alice").await?;
    assert_eq!(
      exec_err(
        &mut alice,
        "INSERT INTO public.v VALUES (2, 20) RETURNING id"
      )
      .await?,
      "42501"
    );
    Ok::<(), String>(())
  })?;
  Ok(())
}
