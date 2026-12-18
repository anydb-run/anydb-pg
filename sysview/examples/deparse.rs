//! Deparse a view and a stored expression.

use anydb_base::SqlType;
use anydb_pg_sysview::deparse::{deparse_expr_sql, deparse_sql, format_type, quote_ident};

fn main() -> Result<(), String> {
  let view =
    deparse_sql("CREATE VIEW public.v AS SELECT a, b + 1 AS c FROM public.t WHERE a IS NOT NULL")
      .map_err(|err| err.to_string())?;
  assert!(view.contains("public"));

  let expr =
    deparse_expr_sql("lower(name) LIKE 'a%' OR amount > 10").map_err(|err| err.to_string())?;
  assert!(expr.contains("pg_catalog.lower"));

  let ident = quote_ident("Order");
  let ty = format_type(SqlType::Varchar, 14);
  assert_eq!(ident, "\"Order\"");
  assert_eq!(ty, "character varying(10)");
  Ok(())
}
