//! Descriptor types and renderers for functions, triggers, rules and
//! partition bounds.
//!
//! These descriptors are plain owned values the catalog hands over; the
//! renderers spell the exact PostgreSQL 19 `pg_get_*` output.

use super::{FunctionMeta, PartitionBound, PartitionStrategy, RuleAction, RuleMeta, TriggerMeta};
use crate::deparse::writer::{SqlWriter, format_type, wrap_pretty, write_format_type};

/// `pg_get_partkeydef(strategy, column names)`.
pub fn pg_get_partkeydef(strategy: PartitionStrategy, col_li: &[&str]) -> String {
  let mut out = SqlWriter::with_capacity(32);
  out.push_str("PARTITION BY ");
  out.push_str(strategy.keyword());
  out.push_str(" (");
  let mut first = true;
  for name in col_li {
    if !first {
      out.push_str(", ");
    }
    first = false;
    out.ident(name);
  }
  out.push_char(')');
  out.finish()
}

/// `pg_get_partbounddef(bound)`.
pub fn pg_get_partbounddef(bound: &PartitionBound) -> String {
  let mut out = SqlWriter::new();
  match bound {
    PartitionBound::Range { low, high } => {
      out.push_str("FOR VALUES FROM (");
      out.push_str(low);
      out.push_str(") TO (");
      out.push_str(high);
      out.push_char(')');
    }
    PartitionBound::List(value_li) => {
      out.push_str("FOR VALUES IN (");
      let mut first = true;
      for value in value_li {
        if !first {
          out.push_str(", ");
        }
        first = false;
        out.push_str(value);
      }
      out.push_char(')');
    }
    PartitionBound::Hash { modulus, remainder } => {
      out.push_str("FOR VALUES WITH (MODULUS ");
      out.int(*modulus);
      out.push_str(", REMAINDER ");
      out.int(*remainder);
      out.push_char(')');
    }
    PartitionBound::Default => out.push_str("DEFAULT"),
  }
  out.finish()
}

/// `pg_get_triggerdef(trigger, pretty)`.
pub fn pg_get_triggerdef(trigger: &TriggerMeta, pretty: bool) -> String {
  let mut out = SqlWriter::with_capacity(128);
  out.push_str(if trigger.is_constraint {
    "CREATE CONSTRAINT TRIGGER "
  } else {
    "CREATE TRIGGER "
  });
  out.ident(&trigger.name);
  out.push_char(' ');
  out.push_str(trigger.timing.keyword());
  out.push_char(' ');
  let mut first = true;
  for event in &trigger.event_li {
    if !first {
      out.push_str(" OR ");
    }
    first = false;
    out.push_str(event.keyword());
    if *event == super::TriggerEvent::Update && !trigger.update_col_li.is_empty() {
      out.push_str(" OF ");
      let mut col_first = true;
      for col in &trigger.update_col_li {
        if !col_first {
          out.push_str(", ");
        }
        col_first = false;
        out.ident(col);
      }
    }
  }
  out.push_str(" ON ");
  out.ident(&trigger.schema);
  out.push_char('.');
  out.ident(&trigger.table);
  if trigger.is_constraint {
    if let Some(ref_table) = &trigger.constr_rel_table {
      out.push_str(" FROM ");
      if let Some(ref_schema) = &trigger.constr_rel_schema {
        out.ident(ref_schema);
        out.push_char('.');
      }
      out.ident(ref_table);
    }
    if !trigger.deferrable {
      out.push_str(" NOT");
    }
    out.push_str(" DEFERRABLE INITIALLY ");
    out.push_str(if trigger.initially_deferred {
      "DEFERRED"
    } else {
      "IMMEDIATE"
    });
  }
  if trigger.old_table.is_some() || trigger.new_table.is_some() {
    out.push_str(" REFERENCING");
    if let Some(old_table) = &trigger.old_table {
      out.push_str(" OLD TABLE AS ");
      out.ident(old_table);
    }
    if let Some(new_table) = &trigger.new_table {
      out.push_str(" NEW TABLE AS ");
      out.ident(new_table);
    }
  }
  out.push_str(if trigger.for_each_row {
    " FOR EACH ROW"
  } else {
    " FOR EACH STATEMENT"
  });
  if let Some(when_expr) = &trigger.when_expr {
    out.push_str(" WHEN (");
    out.push_str(when_expr);
    out.push_char(')');
  }
  out.push_str(" EXECUTE FUNCTION ");
  let fn_name = trigger
    .function
    .strip_suffix("()")
    .unwrap_or(&trigger.function);
  out.push_str(fn_name);
  out.push_char('(');
  let mut first = true;
  for arg in &trigger.arg_li {
    if !first {
      out.push_str(", ");
    }
    first = false;
    out.push_str(arg);
  }
  out.push_char(')');
  let text = out.finish();
  if pretty { wrap_pretty(&text) } else { text }
}

/// `pg_get_functiondef(function, pretty)`.
pub fn pg_get_functiondef(func: &FunctionMeta, pretty: bool) -> String {
  let mut out = SqlWriter::with_capacity(128);
  out.push_str("CREATE OR REPLACE FUNCTION ");
  out.ident(&func.schema);
  out.push_char('.');
  out.ident(&func.name);
  out.push_char('(');
  write_function_arg_li(&mut out, func, false);
  out.push_str(") RETURNS ");
  write_format_type(&mut out, func.return_type, -1);
  out.push_str(" LANGUAGE ");
  out.ident(&func.language);
  out.push_str(" AS ");
  out.literal(&func.body);
  let text = out.finish();
  if pretty { wrap_pretty(&text) } else { text }
}

/// `pg_get_function_arguments(function)`.
pub fn pg_get_function_arguments(func: &FunctionMeta) -> String {
  let mut out = SqlWriter::new();
  write_function_arg_li(&mut out, func, true);
  out.finish()
}

/// `pg_get_function_identity_arguments(function)`.
///
/// Output-only parameters identify no call site, so PostgreSQL restricts the
/// identity signature to the input modes.
pub fn pg_get_function_identity_arguments(func: &FunctionMeta) -> String {
  let mut out = SqlWriter::new();
  let mut first = true;
  for arg in &func.arg_li {
    if !arg.mode.is_input() {
      continue;
    }
    if !first {
      out.push_str(", ");
    }
    first = false;
    if let Some(name) = &arg.name {
      out.ident(name);
      out.push_char(' ');
    }
    write_format_type(&mut out, arg.sql_type, arg.typmod);
  }
  out.finish()
}

/// `pg_get_function_result(function)`.
pub fn pg_get_function_result(func: &FunctionMeta) -> String {
  format_type(func.return_type, -1)
}

fn write_function_arg_li(out: &mut SqlWriter, func: &FunctionMeta, with_default: bool) {
  let mut first = true;
  for arg in &func.arg_li {
    if !first {
      out.push_str(", ");
    }
    first = false;
    if let Some(mode) = arg.mode.keyword() {
      out.push_str(mode);
      out.push_char(' ');
    }
    if let Some(name) = &arg.name {
      out.ident(name);
      out.push_char(' ');
    }
    write_format_type(out, arg.sql_type, arg.typmod);
    if with_default && let Some(default) = &arg.default_expr {
      out.push_str(" DEFAULT ");
      out.push_str(default);
    }
  }
}

/// `pg_get_ruledef(rule, pretty)`.
pub fn pg_get_ruledef(rule: &RuleMeta, pretty: bool) -> String {
  let mut out = SqlWriter::with_capacity(96);
  out.push_str("CREATE RULE ");
  out.ident(&rule.name);
  out.push_str(" AS ON ");
  out.push_str(&rule.event);
  out.push_str(" TO ");
  out.ident(&rule.schema);
  out.push_char('.');
  out.ident(&rule.table);
  if let Some(where_expr) = &rule.where_expr {
    out.push_str(" WHERE ");
    out.push_str(where_expr);
  }
  out.push_str(" DO ");
  if rule.instead {
    out.push_str("INSTEAD ");
  } else {
    out.push_str("ALSO ");
  }
  match &rule.action {
    RuleAction::Nothing => out.push_str("NOTHING"),
    RuleAction::Query(query) => out.push_str(query),
  }
  let text = out.finish();
  if pretty { wrap_pretty(&text) } else { text }
}
