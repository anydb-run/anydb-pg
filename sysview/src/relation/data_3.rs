use super::*;

/// Relation rows of chunk 3.
pub(super) const RELATION_CHUNK_3: &[RelationSpec] = &[
  rel!(
    2607,
    PG_CATALOG,
    "pg_conversion",
    Table,
    RelSource::Catalog(CatalogKind::Conversion),
    [
      c!("oid", Oid),
      c!("conname", Name),
      c!("connamespace", Oid),
      c!("conowner", Oid),
      c!("conforencoding", Int4),
      c!("contoencoding", Int4),
      c!("conproc", Regproc),
      c!("condefault", Bool),
    ]
  ),
  rel!(
    3466,
    PG_CATALOG,
    "pg_event_trigger",
    Table,
    RelSource::Catalog(CatalogKind::EventTrigger),
    [
      c!("oid", Oid),
      c!("evtname", Name),
      c!("evtevent", Name),
      c!("evtowner", Oid),
      c!("evtfoid", Oid),
      c!("evtenabled", Char),
      c!("evttags", Text, null),
    ]
  ),
  rel!(
    3456,
    PG_CATALOG,
    "pg_collation",
    Table,
    RelSource::Dictionary(DictKind::Collation),
    [
      c!("oid", Oid),
      c!("collname", Name),
      c!("collnamespace", Oid),
      c!("collowner", Oid),
      c!("collprovider", Char),
      c!("collisdeterministic", Bool),
      c!("collencoding", Int4),
      c!("collcollate", Text, null),
      c!("collctype", Text, null),
      c!("colllocale", Text, null),
      c!("collicurules", Text, null),
      c!("collversion", Text, null),
    ]
  ),
  rel!(
    1213,
    PG_CATALOG,
    "pg_tablespace",
    Table,
    RelSource::Dictionary(DictKind::TableSpace),
    [
      c!("oid", Oid),
      c!("spcname", Name),
      c!("spcowner", Oid),
      c!("spcacl", AclItemArray, null),
      c!("spcoptions", TextArray, null),
    ]
  ),
];
