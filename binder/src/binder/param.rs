//! Statement parameters.

use anydb_base::SqlType;
use anydb_expr::{CastContext, can_cast};
use anydb_plan::{
  Error, Result,
  catalog::CatalogView,
  ir::{ParamInfo, Slot},
};

use super::{Binder, MAX_PARAM};

impl<C: CatalogView> Binder<'_, C> {
  // --- parameters ---------------------------------------------------------

  pub(super) fn ensure_param(&mut self, index: u32, name: Option<&str>) -> Result<()> {
    while self.plan.param_li.len() <= index as usize {
      let id = self.plan.param_li.len() as u32;
      self.plan.param_li.push(ParamInfo {
        id,
        name_id: None,
        sql_type: SqlType::Unknown,
        nullable: true,
      });
    }
    if let Some(name) = name {
      let needs_name = self
        .plan
        .param_li
        .get(index as usize)
        .is_some_and(|info| info.name_id.is_none());
      if needs_name {
        let name_id = self.plan.push_name(name)?;
        let info = self
          .plan
          .param_li
          .get_mut(index as usize)
          .ok_or(Error::Internal("parameter slot vanished"))?;
        info.name_id = Some(name_id);
      }
    }
    Ok(())
  }

  pub(crate) fn positional_param(&mut self, id: u32) -> Result<u32> {
    let index = id
      .checked_sub(1)
      .ok_or(Error::InvalidParameter("parameter number starts at one"))?;
    if index >= MAX_PARAM {
      return Err(Error::InvalidParameter(
        "parameter number exceeds the protocol limit",
      ));
    }
    self.ensure_param(index, None)?;
    self.next_param = self.next_param.max(index.saturating_add(1));
    self.make_slot(Slot::Param(index))
  }

  pub(crate) fn named_param(&mut self, name: &str) -> Result<u32> {
    let index = if let Some(&index) = self.param_name.get(name) {
      index
    } else {
      let index = self.next_param;
      if index >= MAX_PARAM {
        return Err(Error::InvalidParameter(
          "parameter number exceeds the protocol limit",
        ));
      }
      self.next_param = self.next_param.saturating_add(1);
      self.param_name.insert(String::from(name), index);
      self.ensure_param(index, Some(name))?;
      index
    };
    self.make_slot(Slot::Param(index))
  }

  /// Type already inferred for the parameter behind one slot.
  ///
  /// A repeated `$1` must see the type the first occurrence established, so
  /// later uses do not fall back to `unknown`.
  pub(crate) fn param_type_of_slot(&self, slot: u32) -> Option<SqlType> {
    let Some(Slot::Param(index)) = self.plan.slot_li.get(slot as usize) else {
      return None;
    };
    self
      .plan
      .param_li
      .get(*index as usize)
      .map(|info| info.sql_type)
      .filter(|ty| *ty != SqlType::Unknown)
  }

  pub(crate) fn constrain_param(&mut self, index: u32, sql_type: SqlType) {
    let Some(info) = self.plan.param_li.get_mut(index as usize) else {
      return;
    };
    if info.sql_type == SqlType::Unknown
      || info.sql_type == sql_type
      || can_cast(info.sql_type, sql_type, CastContext::Implicit)
    {
      info.sql_type = sql_type;
    }
  }
}
