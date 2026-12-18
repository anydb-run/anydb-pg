//! Streaming cursors for triggers, sequences, routines and grant views.

use anydb_base::RoleId;

use super::*;
use crate::source::{
  PRIV_DELETE, PRIV_INSERT, PRIV_REFERENCES, PRIV_SELECT, PRIV_TRIGGER, PRIV_TRUNCATE, PRIV_UPDATE,
};

/// `(privilege bit, SQL name)` in PostgreSQL's display order.
const TABLE_PRIV_LI: [(u16, &str); 7] = [
  (PRIV_SELECT, "SELECT"),
  (PRIV_INSERT, "INSERT"),
  (PRIV_UPDATE, "UPDATE"),
  (PRIV_DELETE, "DELETE"),
  (PRIV_TRUNCATE, "TRUNCATE"),
  (PRIV_REFERENCES, "REFERENCES"),
  (PRIV_TRIGGER, "TRIGGER"),
];

impl<S: MetaSource> VirtualSysTableScan<'_, S> {
  pub(super) fn step_info_trigger(&self, cursor: InfoTriggerCursor) -> (Option<Row>, State) {
    let InfoTriggerCursor {
      scope,
      index,
      table,
      fk,
      event,
      phase,
      triggers,
      trigger,
      trigger_event,
    } = cursor;
    let Some(pos) = self.scope_li.get(scope).copied() else {
      return (None, State::Done);
    };
    if phase == 0 {
      let Some(table) = table else {
        return match self.source.table_at(pos.org, pos.db, index) {
          Some(table) => (
            None,
            State::InfoTrigger(Box::new(InfoTriggerCursor {
              scope,
              index,
              table: Some(Box::new(table)),
              fk: 0,
              event: 0,
              phase,
              triggers: None,
              trigger: 0,
              trigger_event: 0,
            })),
          ),
          None => {
            let trigger_li = Rc::new(self.source.trigger_li(pos.org, pos.db));
            return (
              None,
              State::InfoTrigger(Box::new(InfoTriggerCursor {
                scope,
                index: 0,
                table: None,
                fk: 0,
                event: 0,
                phase: 1,
                triggers: Some(trigger_li),
                trigger: 0,
                trigger_event: 0,
              })),
            );
          }
        };
      };
      if let Some(item) = table.fk_li.get(fk) {
        let schema = self.schema_name(pos, table.meta.schema_id);
        let event_name = match event {
          0 => "INSERT",
          1 => "UPDATE",
          _ => "DELETE",
        };
        let row = info_fk_trigger_row(
          self.ctx,
          &schema,
          table.meta.name.as_str(),
          item.name.as_str(),
          event_name,
          (event + 1) as i64,
        );
        let (fk, event) = if event == 2 {
          (fk + 1, 0)
        } else {
          (fk, event + 1)
        };
        return (
          Some(row),
          State::InfoTrigger(Box::new(InfoTriggerCursor {
            scope,
            index,
            table: Some(table),
            fk,
            event,
            phase,
            triggers: None,
            trigger: 0,
            trigger_event: 0,
          })),
        );
      }
      return (
        None,
        State::InfoTrigger(Box::new(InfoTriggerCursor {
          scope,
          index: index + 1,
          table: None,
          fk: 0,
          event: 0,
          phase,
          triggers: None,
          trigger: 0,
          trigger_event: 0,
        })),
      );
    }
    let Some(trigger_li) = triggers else {
      return (None, State::Done);
    };
    let Some(item) = trigger_li.get(trigger) else {
      return self.advance_scope(
        scope,
        State::InfoTrigger(Box::new(InfoTriggerCursor {
          scope,
          index: 0,
          table: None,
          fk: 0,
          event: 0,
          phase: 0,
          triggers: None,
          trigger: 0,
          trigger_event: 0,
        })),
      );
    };
    let rel_info = self
      .source
      .table_by_oid(pos.org, pos.db, item.table_oid)
      .map(|table| (table.meta.schema_id, table.meta.name.to_string()))
      .or_else(|| {
        self
          .source
          .view_by_oid(pos.org, pos.db, item.table_oid)
          .map(|view| (view.schema_id, view.name.to_string()))
      });
    let Some((rel_schema_id, rel_name)) = rel_info else {
      return (
        None,
        State::InfoTrigger(Box::new(InfoTriggerCursor {
          scope,
          index,
          table: None,
          fk: 0,
          event: 0,
          phase,
          triggers: Some(trigger_li),
          trigger: trigger + 1,
          trigger_event: 0,
        })),
      );
    };
    let mut next_event = trigger_event;
    while let Some(event_char) = item.event_li.get(next_event) {
      next_event += 1;
      let Some(event_name) = trigger_event_name(*event_char) else {
        continue;
      };
      let schema = self.schema_name(pos, rel_schema_id);
      let row = info_user_trigger_row(self.ctx, &schema, &rel_name, item, event_name);
      return (
        Some(row),
        State::InfoTrigger(Box::new(InfoTriggerCursor {
          scope,
          index,
          table: None,
          fk: 0,
          event: 0,
          phase,
          triggers: Some(trigger_li),
          trigger,
          trigger_event: next_event,
        })),
      );
    }
    (
      None,
      State::InfoTrigger(Box::new(InfoTriggerCursor {
        scope,
        index,
        table: None,
        fk: 0,
        event: 0,
        phase,
        triggers: Some(trigger_li),
        trigger: trigger + 1,
        trigger_event: 0,
      })),
    )
  }

  pub(super) fn step_info_sequence(&self, scope: usize, index: usize) -> (Option<Row>, State) {
    let Some(pos) = self.scope_li.get(scope).copied() else {
      return (None, State::Done);
    };
    match self.source.sequence_at(pos.org, pos.db, index) {
      Some(sequence) => (
        Some(info_sequence_row(self.source, self.ctx, pos, &sequence)),
        State::InfoSequence {
          scope,
          index: index + 1,
        },
      ),
      None => self.advance_scope(scope, State::InfoSequence { scope, index: 0 }),
    }
  }

  pub(super) fn step_info_routine(
    &self,
    scope: usize,
    index: usize,
    phase: u8,
    routines: Option<Rc<Vec<RoutineMeta>>>,
  ) -> (Option<Row>, State) {
    let Some(pos) = self.scope_li.get(scope).copied() else {
      return (None, State::Done);
    };
    if phase == 0 {
      let mut slot = index;
      while let Some(row) = PROC_LI.get(slot) {
        slot += 1;
        if row.kind == 'a' {
          continue;
        }
        let row = routine_info_row(RoutineInfo {
          db_name: &self.ctx.session.db_name,
          schema: PG_CATALOG,
          oid: row.oid,
          name: row.name,
          kind: row.kind,
          data_type: "text",
          src: row.src,
          language: "internal",
          volatile: row.volatile,
          is_null_call: true,
        });
        return (
          Some(row),
          State::InfoRoutine {
            scope,
            index: slot,
            phase,
            routines: None,
          },
        );
      }
      let routine_li = Rc::new(self.source.routine_li(pos.org, pos.db));
      return (
        None,
        State::InfoRoutine {
          scope,
          index: 0,
          phase: 1,
          routines: Some(routine_li),
        },
      );
    }
    let Some(routine_li) = routines else {
      return (None, State::Done);
    };
    match routine_li.get(index) {
      Some(routine) => {
        let schema = schema_name_by_pg_oid(self.source, pos, routine.namespace_oid);
        let data_type = type_by_oid(routine.rettype)
          .map_or_else(|| String::from("text"), |ty| String::from(ty.name));
        let language = dict::LANGUAGE_LI
          .iter()
          .find(|lang| lang.oid == routine.lang)
          .map_or("sql", |lang| lang.name);
        let row = routine_info_row(RoutineInfo {
          db_name: &self.ctx.session.db_name,
          schema: &schema,
          oid: routine.oid,
          name: routine.name.as_str(),
          kind: routine.kind,
          data_type: &data_type,
          src: routine.src.as_str(),
          language,
          volatile: routine.volatile,
          is_null_call: routine.strict,
        });
        (
          Some(row),
          State::InfoRoutine {
            scope,
            index: index + 1,
            phase,
            routines: Some(routine_li),
          },
        )
      }
      None => self.advance_scope(
        scope,
        State::InfoRoutine {
          scope,
          index: 0,
          phase: 0,
          routines: None,
        },
      ),
    }
  }

  pub(super) fn step_info_parameter(
    &self,
    scope: usize,
    index: usize,
    arg: usize,
    phase: u8,
    routines: Option<Rc<Vec<RoutineMeta>>>,
  ) -> (Option<Row>, State) {
    let Some(pos) = self.scope_li.get(scope).copied() else {
      return (None, State::Done);
    };
    if phase == 0 {
      let mut slot = index;
      while let Some(row) = PROC_LI.get(slot) {
        slot += 1;
        if row.kind == 'a' {
          continue;
        }
        let Some(oid) = row.arg_li.get(arg) else {
          return (
            None,
            State::InfoParameter {
              scope,
              index: slot,
              arg: 0,
              phase,
              routines: None,
            },
          );
        };
        let data_type =
          type_by_oid(*oid).map_or_else(|| String::from("text"), |ty| String::from(ty.name));
        let out = parameter_info_row(
          &self.ctx.session.db_name,
          PG_CATALOG,
          row.oid,
          arg + 1,
          None,
          &data_type,
        );
        return (
          Some(out),
          State::InfoParameter {
            scope,
            index,
            arg: arg + 1,
            phase,
            routines: None,
          },
        );
      }
      let routine_li = Rc::new(self.source.routine_li(pos.org, pos.db));
      return (
        None,
        State::InfoParameter {
          scope,
          index: 0,
          arg: 0,
          phase: 1,
          routines: Some(routine_li),
        },
      );
    }
    let Some(routine_li) = routines else {
      return (None, State::Done);
    };
    let Some(routine) = routine_li.get(index) else {
      return self.advance_scope(
        scope,
        State::InfoParameter {
          scope,
          index: 0,
          arg: 0,
          phase: 0,
          routines: None,
        },
      );
    };
    let Some(oid) = routine.arg_ty_li.get(arg) else {
      return (
        None,
        State::InfoParameter {
          scope,
          index: index + 1,
          arg: 0,
          phase,
          routines: Some(routine_li),
        },
      );
    };
    let schema = schema_name_by_pg_oid(self.source, pos, routine.namespace_oid);
    let data_type =
      type_by_oid(*oid).map_or_else(|| String::from("text"), |ty| String::from(ty.name));
    let name = routine.arg_name_li.get(arg).map(String::as_str);
    let out = parameter_info_row(
      &self.ctx.session.db_name,
      &schema,
      routine.oid,
      arg + 1,
      name,
      &data_type,
    );
    (
      Some(out),
      State::InfoParameter {
        scope,
        index,
        arg: arg + 1,
        phase,
        routines: Some(routine_li),
      },
    )
  }

  pub(super) fn step_info_role_grant(&self, cursor: InfoRoleGrantCursor) -> (Option<Row>, State) {
    let InfoRoleGrantCursor {
      scope,
      index,
      table,
      phase,
      entry,
      privilege,
    } = cursor;
    let Some(pos) = self.scope_li.get(scope).copied() else {
      return (None, State::Done);
    };
    let Some(table) = table else {
      return match self.source.table_at(pos.org, pos.db, index) {
        Some(table) => (
          None,
          State::InfoRoleGrant(Box::new(InfoRoleGrantCursor {
            scope,
            index,
            table: Some(Box::new(table)),
            phase: 0,
            entry: 0,
            privilege: 0,
          })),
        ),
        None => self.advance_scope(
          scope,
          State::InfoRoleGrant(Box::new(InfoRoleGrantCursor {
            scope,
            index: 0,
            table: None,
            phase: 0,
            entry: 0,
            privilege: 0,
          })),
        ),
      };
    };
    let owner = table.meta.owner;
    if phase == 0 {
      let Some(&(bit, name)) = TABLE_PRIV_LI.get(privilege) else {
        return (
          None,
          State::InfoRoleGrant(Box::new(InfoRoleGrantCursor {
            scope,
            index,
            table: Some(table),
            phase: 1,
            entry: 0,
            privilege: 0,
          })),
        );
      };
      let row = self.role_grant_row(pos, &table, (owner, bit, name));
      return (
        Some(row),
        State::InfoRoleGrant(Box::new(InfoRoleGrantCursor {
          scope,
          index,
          table: Some(table),
          phase,
          entry,
          privilege: privilege + 1,
        })),
      );
    }
    let acl = self
      .source
      .table_acl_li(pos.org, pos.db, table.meta.table_id);
    let Some((grantee, bits)) = acl.get(entry) else {
      return (
        None,
        State::InfoRoleGrant(Box::new(InfoRoleGrantCursor {
          scope,
          index: index + 1,
          table: None,
          phase: 0,
          entry: 0,
          privilege: 0,
        })),
      );
    };
    let mut slot = privilege;
    while let Some(&(bit, name)) = TABLE_PRIV_LI.get(slot) {
      slot += 1;
      if bits & bit == 0 {
        continue;
      }
      let row = self.role_grant_row(pos, &table, (*grantee, bit, name));
      return (
        Some(row),
        State::InfoRoleGrant(Box::new(InfoRoleGrantCursor {
          scope,
          index,
          table: Some(table),
          phase,
          entry,
          privilege: slot,
        })),
      );
    }
    (
      None,
      State::InfoRoleGrant(Box::new(InfoRoleGrantCursor {
        scope,
        index,
        table: Some(table),
        phase,
        entry: entry + 1,
        privilege: 0,
      })),
    )
  }

  fn role_grant_row(&self, scope: Scope, table: &TableSnapshot, grant: (RoleId, u16, &str)) -> Row {
    let (grantee, bits, privilege) = grant;
    let schema = self.schema_name(scope, table.meta.schema_id);
    let grantor = self.role_name(scope, table.meta.owner);
    let grantee = if grantee.get() == 0 {
      String::from("PUBLIC")
    } else {
      self.role_name(scope, grantee)
    };
    vec![
      datum::text(grantor),
      datum::text(grantee),
      datum::text(&self.ctx.session.db_name),
      datum::text(schema),
      datum::text(table.meta.name.as_str()),
      datum::text(privilege),
      datum::text("NO"),
      datum::text(if bits == PRIV_SELECT { "YES" } else { "NO" }),
    ]
  }

  fn role_name(&self, scope: Scope, role_id: RoleId) -> String {
    self
      .source
      .role_by_id(scope.org, role_id)
      .map_or_else(|| role_id.get().to_string(), |role| role.name.to_string())
  }
}

fn trigger_event_name(event: char) -> Option<&'static str> {
  match event {
    'I' => Some("INSERT"),
    'U' => Some("UPDATE"),
    'D' => Some("DELETE"),
    'T' => Some("TRUNCATE"),
    _ => None,
  }
}
