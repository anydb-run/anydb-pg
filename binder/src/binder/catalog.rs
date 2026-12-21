//! Four-level namespace resolution.

use anydb_base::{DatabaseId, SchemaId};
use anydb_pg_sysview::{
  ANYDB_SCHEMA, ANYDB_SCHEMA_ID, CRON_SCHEMA, CRON_SCHEMA_ID, INFORMATION_SCHEMA,
  INFORMATION_SCHEMA_ID, PG_CATALOG, PG_CATALOG_SCHEMA_ID, is_system_schema, system_schema_of,
  virtual_relation,
};
use anydb_plan::{Error, Result, catalog::CatalogView};

use super::{Binder, RelationRef, ResolvedRelation};

impl<'c, C: CatalogView> Binder<'c, C> {
  pub(super) fn schema_id_in(&self, db_id: DatabaseId, name: &str) -> Result<SchemaId> {
    let catalog = self.catalog;
    catalog
      .schema_by_name(db_id, name)
      .map(|schema| schema.schema_id)
      .ok_or_else(|| Error::UndefinedSchema {
        schema: String::from(name).into(),
      })
  }

  /// Locates a catalog relation through the four-level namespace rules.
  pub(crate) fn resolve_relation(&self, part_li: &[&str]) -> Result<RelationRef> {
    if part_li.is_empty() {
      return Err(Error::UndefinedTable {
        name: String::new().into(),
      });
    }
    let (db_id, schema_name, name) = match part_li {
      [name] => {
        if let Some(schema_id) = self.pg_catalog_relation(name) {
          return Ok(RelationRef {
            db_id: self.ctx.db_id,
            schema_id,
            name: String::from(*name),
          });
        }
        if let Some((schema_id, name)) = self.search_path_relation(name) {
          return Ok(RelationRef {
            db_id: self.ctx.db_id,
            schema_id,
            name,
          });
        }
        return Err(Error::UndefinedTable {
          name: String::from(*name).into(),
        });
      }
      [schema, name] => (self.ctx.db_id, *schema, *name),
      [db_name, schema, name] => {
        // The database qualifier is validated before the schema is inspected,
        // so `missing_db.pg_catalog.pg_class` reports `3D000` instead of
        // silently resolving against the current database.
        let db_id = if db_name.eq_ignore_ascii_case(self.ctx.current_db_name.as_str()) {
          self.ctx.db_id
        } else {
          if !self.ctx.allow_cross_db {
            return Err(Error::CrossDatabase {
              name: part_li.join(".").into(),
            });
          }
          self
            .catalog
            .database_by_name(db_name)
            .ok_or_else(|| Error::UndefinedDatabase {
              name: String::from(*db_name).into(),
            })?
            .db_id
        };
        (db_id, *schema, *name)
      }
      _ => {
        return Err(Error::Unsupported(
          "qualified name with more than three parts",
        ));
      }
    };
    if is_system_schema(schema_name) {
      if virtual_relation(schema_name, name).is_some()
        && let Some(schema_id) = system_schema_of(schema_name)
      {
        return Ok(RelationRef {
          db_id,
          schema_id,
          name: String::from(name),
        });
      }
      return Err(Error::UndefinedTable {
        name: String::from(name).into(),
      });
    }
    let schema_id = self.schema_id_in(db_id, schema_name)?;
    Ok(RelationRef {
      db_id,
      schema_id,
      name: String::from(name),
    })
  }

  /// Resolves one relation reference to a table, virtual catalog or view.
  pub(crate) fn relation_of(&self, relation: &RelationRef) -> Result<ResolvedRelation<'c>> {
    if relation.schema_id == PG_CATALOG_SCHEMA_ID
      || relation.schema_id == INFORMATION_SCHEMA_ID
      || relation.schema_id == ANYDB_SCHEMA_ID
      || relation.schema_id == CRON_SCHEMA_ID
      || is_system_schema(
        self
          .catalog
          .schema_by_id(relation.schema_id)
          .map(|schema| schema.name.as_str())
          .unwrap_or_default(),
      )
    {
      let schema_name = if relation.schema_id == PG_CATALOG_SCHEMA_ID {
        PG_CATALOG
      } else if relation.schema_id == INFORMATION_SCHEMA_ID {
        INFORMATION_SCHEMA
      } else if relation.schema_id == CRON_SCHEMA_ID {
        CRON_SCHEMA
      } else {
        ANYDB_SCHEMA
      };
      let table =
        virtual_relation(schema_name, &relation.name).ok_or_else(|| Error::UndefinedTable {
          name: relation.name.clone().into(),
        })?;
      return Ok(ResolvedRelation::Virtual(Box::new(table)));
    }
    if let Some(schema) = self.catalog.schema_by_id(relation.schema_id)
      && schema.db_id != relation.db_id
    {
      return Err(Error::UndefinedTable {
        name: relation.name.clone().into(),
      });
    }
    if let Some(table) = self
      .catalog
      .table_by_name(relation.schema_id, &relation.name)
    {
      return Ok(ResolvedRelation::Table(table));
    }
    if let Some(view) = self
      .catalog
      .view_by_name(relation.schema_id, &relation.name)
    {
      return Ok(ResolvedRelation::View(view));
    }
    Err(Error::UndefinedTable {
      name: relation.name.clone().into(),
    })
  }

  /// Implicit `pg_catalog` lookup for a one-part name.
  pub(super) fn pg_catalog_relation(&self, name: &str) -> Option<SchemaId> {
    if virtual_relation(PG_CATALOG, name).is_some() {
      Some(PG_CATALOG_SCHEMA_ID)
    } else {
      None
    }
  }

  /// Walks the effective `search_path` for a one-part name.
  pub(super) fn search_path_relation(&self, name: &str) -> Option<(SchemaId, String)> {
    for entry in &self.ctx.search_path {
      let raw = entry.as_str();
      let schema_name = if raw == "\"$user\"" || raw == "$user" {
        self.ctx.user_name.as_str()
      } else {
        raw
      };
      let Some(schema) = self.catalog.schema_by_name(self.ctx.db_id, schema_name) else {
        continue;
      };
      if self.catalog.table_by_name(schema.schema_id, name).is_some()
        || self.catalog.view_by_name(schema.schema_id, name).is_some()
      {
        return Some((schema.schema_id, String::from(name)));
      }
    }
    None
  }
}
