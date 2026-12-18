//! View INSTEAD OF UPDATE must require SELECT for columns actually read in
//! `SET` expressions, `WHERE` and `RETURNING`, matching the table path
//! (`r7e20`).

use hio::MockRuntime;
use owner::{build, session};
use pl_sql::{cell_str, exec_all, exec_err};

use crate::{owner, pl_sql};

type TestResult = Result<(), String>;

const ROLE_SETUP: &str = r#"
CREATE ROLE alice LOGIN PASSWORD 'p' NOSUPERUSER NOCREATEDB NOCREATEROLE;
GRANT CONNECT ON DATABASE main_db TO alice;
GRANT USAGE ON SCHEMA public TO alice;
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
GRANT SELECT, INSERT, UPDATE, DELETE ON public.base_t TO alice;
GRANT INSERT ON public.trace_t TO alice;
INSERT INTO public.base_t VALUES (1, 10);
"#;

#[test]
fn view_update_requires_select_for_read_columns_only() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let org = "r7e20_view_read_priv";
    let f = build(org).await?;
    let mut admin = f.admin;
    exec_all(&mut admin, &format!("{ROLE_SETUP}{VIEW_SETUP}"))
      .await
      .map_err(|e| format!("setup: {e}"))?;
    exec_all(&mut admin, "GRANT UPDATE ON public.v TO alice").await?;
    let mut alice = session(&f.engine, &f.auth, org, "alice").await?;

    // Expressions that read a view column need SELECT on the view.
    assert_eq!(
      exec_err(&mut alice, "UPDATE public.v SET v = v + 1").await?,
      "42501"
    );
    assert_eq!(
      exec_err(&mut alice, "UPDATE public.v AS x SET v = x.v + 1").await?,
      "42501"
    );
    assert_eq!(
      exec_err(&mut alice, "UPDATE public.v SET v = 20 WHERE id = 1").await?,
      "42501"
    );
    assert_eq!(
      exec_err(&mut alice, "UPDATE public.v SET v = 20 RETURNING id").await?,
      "42501"
    );
    assert_eq!(
      cell_str(&mut admin, "SELECT count(*)::text FROM public.trace_t")
        .await?
        .as_deref(),
      Some("0")
    );

    // No read column means UPDATE alone is sufficient.
    exec_all(&mut alice, "UPDATE public.v SET v = 20")
      .await
      .map_err(|e| format!("literal update: {e}"))?;
    assert_eq!(
      cell_str(&mut admin, "SELECT count(*)::text FROM public.trace_t")
        .await?
        .as_deref(),
      Some("1")
    );
    assert_eq!(
      cell_str(&mut admin, "SELECT v::text FROM public.base_t WHERE id = 1")
        .await?
        .as_deref(),
      Some("20")
    );

    // Granting SELECT on the view enables read-column updates.
    exec_all(&mut admin, "GRANT SELECT ON public.v TO alice").await?;
    exec_all(&mut alice, "UPDATE public.v SET v = v + 1")
      .await
      .map_err(|e| format!("read update: {e}"))?;
    assert_eq!(
      cell_str(&mut admin, "SELECT count(*)::text FROM public.trace_t")
        .await?
        .as_deref(),
      Some("2")
    );
    assert_eq!(
      cell_str(&mut admin, "SELECT v::text FROM public.base_t WHERE id = 1")
        .await?
        .as_deref(),
      Some("21")
    );
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn table_update_requires_select_for_read_columns_only() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let org = "r7e20_table_read_priv";
    let f = build(org).await?;
    let mut admin = f.admin;
    exec_all(
      &mut admin,
      &format!(
        "{ROLE_SETUP}
CREATE TABLE public.tbl (id int8 PRIMARY KEY, v int8);
INSERT INTO public.tbl VALUES (1, 10);
GRANT UPDATE ON public.tbl TO alice;"
      ),
    )
    .await
    .map_err(|e| format!("setup: {e}"))?;
    let mut alice = session(&f.engine, &f.auth, org, "alice").await?;

    exec_all(&mut alice, "UPDATE public.tbl SET v = 20")
      .await
      .map_err(|e| format!("literal update: {e}"))?;
    assert_eq!(
      cell_str(&mut admin, "SELECT v::text FROM public.tbl WHERE id = 1")
        .await?
        .as_deref(),
      Some("20")
    );

    assert_eq!(
      exec_err(&mut alice, "UPDATE public.tbl SET v = v + 1").await?,
      "42501"
    );
    assert_eq!(
      cell_str(&mut admin, "SELECT v::text FROM public.tbl WHERE id = 1")
        .await?
        .as_deref(),
      Some("20")
    );

    exec_all(&mut admin, "GRANT SELECT ON public.tbl TO alice").await?;
    exec_all(&mut alice, "UPDATE public.tbl SET v = v + 1")
      .await
      .map_err(|e| format!("read update: {e}"))?;
    assert_eq!(
      cell_str(&mut admin, "SELECT v::text FROM public.tbl WHERE id = 1")
        .await?
        .as_deref(),
      Some("21")
    );
    Ok::<(), String>(())
  })?;
  Ok(())
}
