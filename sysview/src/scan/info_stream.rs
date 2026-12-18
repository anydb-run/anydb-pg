//! Streaming cursors for the `information_schema` views.
//!
//! Every cursor reads one catalog object at a time and emits at most one row
//! per call, so a schema with millions of tables or columns never builds a
//! whole `Vec<Row>`.

use super::*;

impl<S: MetaSource> VirtualSysTableScan<'_, S> {
  pub(super) fn step_info_table(
    &self,
    scope: usize,
    index: usize,
    phase: u8,
  ) -> (Option<Row>, State) {
    let Some(pos) = self.scope_li.get(scope).copied() else {
      return (None, State::Done);
    };
    if phase == 0 {
      return match self.source.table_at(pos.org, pos.db, index) {
        Some(table) => {
          let schema = self.schema_name(pos, table.meta.schema_id);
          let row = named_row(
            INFORMATION_SCHEMA,
            "tables",
            &[
              ("table_catalog", datum::text(&self.ctx.session.db_name)),
              ("table_schema", datum::text(schema)),
              ("table_name", datum::text(table.meta.name.as_str())),
              ("table_type", datum::text("BASE TABLE")),
              ("is_insertable_into", datum::text("YES")),
            ],
          );
          (
            Some(row),
            State::InfoTable {
              scope,
              index: index + 1,
              phase,
            },
          )
        }
        None => (
          None,
          State::InfoTable {
            scope,
            index: 0,
            phase: 1,
          },
        ),
      };
    }
    match self.source.view_at(pos.org, pos.db, index) {
      Some(view) => {
        let schema = self.schema_name(pos, view.schema_id);
        let row = named_row(
          INFORMATION_SCHEMA,
          "tables",
          &[
            ("table_catalog", datum::text(&self.ctx.session.db_name)),
            ("table_schema", datum::text(schema)),
            ("table_name", datum::text(view.name.as_str())),
            ("table_type", datum::text("VIEW")),
            ("is_insertable_into", datum::text("NO")),
          ],
        );
        (
          Some(row),
          State::InfoTable {
            scope,
            index: index + 1,
            phase,
          },
        )
      }
      None => self.advance_scope(
        scope,
        State::InfoTable {
          scope,
          index: 0,
          phase: 0,
        },
      ),
    }
  }

  pub(super) fn step_info_column(
    &self,
    scope: usize,
    index: usize,
    phase: u8,
    table: Option<Box<TableSnapshot>>,
    inner: usize,
  ) -> (Option<Row>, State) {
    let Some(pos) = self.scope_li.get(scope).copied() else {
      return (None, State::Done);
    };
    if phase == 0 {
      let Some(table) = table else {
        return match self.source.table_at(pos.org, pos.db, index) {
          Some(table) => (
            None,
            State::InfoColumn {
              scope,
              index,
              phase,
              table: Some(Box::new(table)),
              inner: 0,
            },
          ),
          None => (
            None,
            State::InfoColumn {
              scope,
              index: 0,
              phase: 1,
              table: None,
              inner: 0,
            },
          ),
        };
      };
      return match active_col_from(&table, inner) {
        Some((column, next)) => {
          let schema = self.schema_name(pos, table.meta.schema_id);
          let identity = table.auto_id_col_li.contains(&column.col_id)
            && !column
              .default_val
              .as_ref()
              .and_then(datum::to_text)
              .is_some_and(|text| text.contains("nextval"));
          let row = info_column_row(
            self.source,
            self.ctx,
            pos,
            &schema,
            table.meta.name.as_str(),
            ColumnInfo {
              name: column.name.as_str(),
              ordinal: i64::from(column.col_id.get()),
              nullable: !column.not_null,
              sql_type: column.pg_type,
              typmod: column.typmod,
              default: column.default_val.as_ref(),
              generated: column.attgenerated,
              identity,
              enum_type_oid: column.enum_type_oid,
            },
          );
          (
            Some(row),
            State::InfoColumn {
              scope,
              index,
              phase,
              table: Some(table),
              inner: next,
            },
          )
        }
        None => (
          None,
          State::InfoColumn {
            scope,
            index: index + 1,
            phase,
            table: None,
            inner: 0,
          },
        ),
      };
    }
    match self.source.view_at(pos.org, pos.db, index) {
      Some(view) => match view.col_li.get(inner) {
        Some(column) => {
          let schema = self.schema_name(pos, view.schema_id);
          let row = info_column_row(
            self.source,
            self.ctx,
            pos,
            &schema,
            view.name.as_str(),
            ColumnInfo {
              name: column.name.as_str(),
              ordinal: (inner + 1) as i64,
              nullable: column.nullable,
              sql_type: column.sql_type,
              typmod: -1,
              default: None,
              generated: GeneratedKind::None,
              identity: false,
              enum_type_oid: None,
            },
          );
          (
            Some(row),
            State::InfoColumn {
              scope,
              index,
              phase,
              table: None,
              inner: inner + 1,
            },
          )
        }
        None => (
          None,
          State::InfoColumn {
            scope,
            index: index + 1,
            phase,
            table: None,
            inner: 0,
          },
        ),
      },
      None => self.advance_scope(
        scope,
        State::InfoColumn {
          scope,
          index: 0,
          phase: 0,
          table: None,
          inner: 0,
        },
      ),
    }
  }

  pub(super) fn step_info_key_column(
    &self,
    scope: usize,
    index: usize,
    table: Option<Box<TableSnapshot>>,
    constraint: usize,
    column: usize,
  ) -> (Option<Row>, State) {
    let Some(pos) = self.scope_li.get(scope).copied() else {
      return (None, State::Done);
    };
    let Some(table) = table else {
      return match self.source.table_at(pos.org, pos.db, index) {
        Some(table) => (
          None,
          State::InfoKeyColumn {
            scope,
            index,
            table: Some(Box::new(table)),
            constraint: 0,
            column: 0,
          },
        ),
        None => self.advance_scope(
          scope,
          State::InfoKeyColumn {
            scope,
            index: 0,
            table: None,
            constraint: 0,
            column: 0,
          },
        ),
      };
    };
    let schema = self.schema_name(pos, table.meta.schema_id);
    for (slot, item) in table.meta.constraint_li.iter().enumerate().skip(constraint) {
      if !matches!(
        item.kind,
        ConstraintKind::PrimaryKey | ConstraintKind::Unique | ConstraintKind::ForeignKey
      ) {
        continue;
      }
      for (ordinal, col_id) in item.col_li.iter().enumerate().skip(column) {
        let Some(col) = table.meta.column(*col_id) else {
          continue;
        };
        let row = info_key_column_row(self.ctx, &schema, &table, item, col, ordinal);
        return (
          Some(row),
          State::InfoKeyColumn {
            scope,
            index,
            table: Some(table),
            constraint: slot,
            column: ordinal + 1,
          },
        );
      }
      return (
        None,
        State::InfoKeyColumn {
          scope,
          index,
          table: Some(table),
          constraint: slot + 1,
          column: 0,
        },
      );
    }
    (
      None,
      State::InfoKeyColumn {
        scope,
        index: index + 1,
        table: None,
        constraint: 0,
        column: 0,
      },
    )
  }

  pub(super) fn step_info_referential(
    &self,
    scope: usize,
    index: usize,
    table: Option<Box<TableSnapshot>>,
    fk: usize,
  ) -> (Option<Row>, State) {
    let Some(pos) = self.scope_li.get(scope).copied() else {
      return (None, State::Done);
    };
    let Some(table) = table else {
      return match self.source.table_at(pos.org, pos.db, index) {
        Some(table) => (
          None,
          State::InfoReferential {
            scope,
            index,
            table: Some(Box::new(table)),
            fk: 0,
          },
        ),
        None => self.advance_scope(
          scope,
          State::InfoReferential {
            scope,
            index: 0,
            table: None,
            fk: 0,
          },
        ),
      };
    };
    let Some(item) = table.fk_li.get(fk) else {
      return (
        None,
        State::InfoReferential {
          scope,
          index: index + 1,
          table: None,
          fk: 0,
        },
      );
    };
    match info_referential_row(self.source, self.ctx, pos, &table, item) {
      Some(row) => (
        Some(row),
        State::InfoReferential {
          scope,
          index,
          table: Some(table),
          fk: fk + 1,
        },
      ),
      None => (
        None,
        State::InfoReferential {
          scope,
          index,
          table: Some(table),
          fk: fk + 1,
        },
      ),
    }
  }
}
