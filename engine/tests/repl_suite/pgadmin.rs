use super::*;
use crate::support;

#[test]
fn pgadmin_catalog_surfaces_publication_subscription_and_trigger() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, database, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let auth = try_auth_lookup(org.clone(), database.clone(), role).expect("auth lookup requires non-zero tenant and role ids").identity.clone();
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth);

    for sql in [
      "CREATE TYPE public.mood AS ENUM ('low', 'high')",
      "CREATE TABLE public.trg_t (id int8 PRIMARY KEY, label text)",
      "CREATE FUNCTION public.trg_f() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END $$",
      "CREATE TRIGGER trg_one BEFORE INSERT ON public.trg_t FOR EACH ROW EXECUTE FUNCTION public.trg_f()",
      "CREATE PUBLICATION pub_a FOR TABLE public.trg_t",
      "CREATE SUBSCRIPTION sub_a CONNECTION 'host=127.0.0.1 port=1 dbname=x' PUBLICATION pub_a WITH (connect = false, create_slot = false, enabled = false)",
    ] {
      run_sql(&mut session, sql).await?;
    }

    let pub_row_li = run_sql(
      &mut session,
      "SELECT pubname FROM pg_catalog.pg_publication WHERE pubname = 'pub_a'",
    )
    .await?;
    assert_eq!(pub_row_li.len(), 1);
    assert_eq!(cell_txt(&pub_row_li[0], 0), "pub_a");

    let pub_table_li = run_sql(
      &mut session,
      "SELECT schemaname, tablename FROM pg_catalog.pg_publication_tables WHERE pubname = 'pub_a'",
    )
    .await?;
    assert_eq!(pub_table_li.len(), 1);
    assert_eq!(cell_txt(&pub_table_li[0], 1), "trg_t");

    let sub_row_li = run_sql(
      &mut session,
      "SELECT subname, subenabled::text, subpublications FROM pg_catalog.pg_subscription",
    )
    .await?;
    assert_eq!(sub_row_li.len(), 1);
    assert_eq!(cell_txt(&sub_row_li[0], 0), "sub_a");
    assert_eq!(cell_txt(&sub_row_li[0], 1), "false");
    assert!(cell_txt(&sub_row_li[0], 2).contains("pub_a"));

    let trigger_li = run_sql(
      &mut session,
      "SELECT tgname, pg_catalog.pg_get_triggerdef(oid) FROM pg_catalog.pg_trigger WHERE NOT tgisinternal",
    )
    .await?;
    assert_eq!(trigger_li.len(), 1);
    assert_eq!(cell_txt(&trigger_li[0], 0), "trg_one");
    assert!(cell_txt(&trigger_li[0], 1).contains("CREATE TRIGGER trg_one"));

    let tableoid_li = run_sql(
      &mut session,
      "SELECT con.tableoid FROM pg_catalog.pg_constraint con WHERE con.conrelid = 'public.trg_t'::regclass AND con.contype = 'p'",
    )
    .await?;
    assert_eq!(tableoid_li.len(), 1);
    assert_eq!(cell_txt(&tableoid_li[0], 0), "2606");

    let enum_li = run_sql(
      &mut session,
      "SELECT e.enumlabel FROM pg_catalog.pg_enum e JOIN pg_catalog.pg_type t ON t.oid = e.enumtypid WHERE t.typname = 'mood' ORDER BY e.enumsortorder",
    )
    .await?;
    assert_eq!(enum_li.len(), 2);
    assert_eq!(cell_txt(&enum_li[0], 0), "low");
    assert_eq!(cell_txt(&enum_li[1], 0), "high");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
