//! ALTER, DROP and privilege statement nodes.

use super::{
  ExprAstId, NodeId, NodeList,
  ddl::{DatabaseDef, FunctionDef, PartitionBound, PolicyDef, RoleDef, SchemaDef},
  stmt::GenericDef,
};
use crate::span::Span;

/// `ALTER` statement.
#[derive(Debug, Clone)]
pub struct AlterStmt {
  /// Altered object.
  pub object: AlterObject,
  /// Whether `IF EXISTS` was present.
  pub if_exists: bool,
  /// Source span.
  pub span: Span,
}

/// Altered object.
#[derive(Debug, Clone)]
pub enum AlterObject {
  /// Org.
  Org(AlterOrg),
  /// Database.
  Database(DatabaseDef),
  /// Schema.
  Schema(SchemaDef),
  /// Table.
  Table(AlterTable),
  /// Index.
  Index(AlterTable),
  /// View.
  View(AlterTable),
  /// Sequence.
  Sequence(AlterTable),
  /// Type.
  Type(AlterTable),
  /// Role.
  Role(RoleDef),
  /// Policy.
  Policy(PolicyDef),
  /// Trigger.
  Trigger(AlterTrigger),
  /// Function.
  Function(FunctionDef),
  /// Publication.
  Publication(AlterPublication),
  /// Subscription.
  Subscription(AlterSubscription),
  /// Extension.
  Extension(AlterExtensionDef),
  /// `ALTER DEFAULT PRIVILEGES`.
  DefaultPrivileges(AlterDefaultPrivileges),
  /// Object kind outside the modelled grammar.
  Generic(GenericDef),
}

/// `ALTER DEFAULT PRIVILEGES` statement body.
#[derive(Debug, Clone)]
pub struct AlterDefaultPrivileges {
  /// `FOR ROLE` target role.
  pub owner_role: Option<NodeList>,
  /// `IN SCHEMA` schema name.
  pub schema: Option<NodeList>,
  /// Whether this is a `REVOKE`.
  pub revoke: bool,
  /// Privilege names.
  pub privilege_li: NodeList,
  /// Object family after `ON`.
  pub object: DefaultPrivilegeObject,
  /// Grantee role names.
  pub grantee_li: NodeList,
  /// Source span.
  pub span: Span,
}

/// Object family of `ALTER DEFAULT PRIVILEGES ... ON`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DefaultPrivilegeObject {
  /// `TABLES`.
  Table,
  /// `SEQUENCES`.
  Sequence,
  /// `FUNCTIONS` or `ROUTINES`.
  Routine,
}

/// `ALTER TRIGGER` body.
#[derive(Debug, Clone)]
pub struct AlterTrigger {
  /// Trigger name.
  pub name: NodeList,
  /// Target table or view.
  pub table: NodeList,
  /// `ALTER TRIGGER` action.
  pub action: AlterTriggerAction,
  /// Source span.
  pub span: Span,
}

/// `ALTER TRIGGER` action.
#[derive(Debug, Clone)]
pub enum AlterTriggerAction {
  /// `RENAME TO new_name`.
  Rename(NodeList),
  /// Unmodelled `ALTER TRIGGER` action.
  Generic,
}

/// `ALTER EXTENSION` action.
#[derive(Debug, Clone)]
pub enum AlterExtensionAction {
  /// `UPDATE [TO version]`.
  Update(Option<ExprAstId>),
  /// `SET SCHEMA new_schema`.
  SetSchema(NodeList),
  /// Unmodelled `ALTER EXTENSION` action.
  Generic,
}

/// `ALTER EXTENSION` body.
#[derive(Debug, Clone)]
pub struct AlterExtensionDef {
  /// Extension name.
  pub name: NodeList,
  /// Alteration action.
  pub action: AlterExtensionAction,
  /// Source span.
  pub span: Span,
}

/// `ALTER ORG` body.
#[derive(Debug, Clone)]
pub struct AlterOrg {
  /// Org name.
  pub name: NodeList,
  /// Action family.
  pub action: OrgAction,
  /// Option nodes of `SET (...)`.
  pub option_li: NodeList,
  /// New name of `RENAME TO`.
  pub new_name: Option<NodeList>,
  /// Source span.
  pub span: Span,
}

/// `ALTER ORG` action family.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OrgAction {
  /// `SET (...)`.
  Set,
  /// `RENAME TO`.
  Rename,
  /// Unmodelled action.
  Generic,
}

/// `ALTER PUBLICATION` body.
#[derive(Debug, Clone)]
pub struct AlterPublication {
  /// Publication name.
  pub name: NodeList,
  /// Action family.
  pub action: PublicationAction,
  /// Whether `ALL TABLES` was present.
  pub all_relation: bool,
  /// Whether `ALL SEQUENCES` was present.
  pub all_sequence: bool,
  /// Table entries added, replaced or dropped.
  pub table_li: NodeList,
  /// Schema entries added, replaced or dropped.
  pub schema_li: NodeList,
  /// Tables excluded by `EXCEPT (TABLE ...)`.
  pub except_li: NodeList,
  /// Option nodes of `SET (...)`.
  pub option_li: NodeList,
  /// New owner of `OWNER TO`.
  pub owner: Option<NodeList>,
  /// New name of `RENAME TO`.
  pub new_name: Option<NodeList>,
  /// Source span.
  pub span: Span,
}

/// `ALTER PUBLICATION` action family.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PublicationAction {
  /// `ADD TABLE`.
  AddTable,
  /// `SET TABLE`.
  SetTable,
  /// `DROP TABLE`.
  DropTable,
  /// `SET (...)`.
  SetOption,
  /// `OWNER TO`.
  Owner,
  /// `RENAME TO`.
  Rename,
  /// Unmodelled action.
  Generic,
}

/// `ALTER SUBSCRIPTION` body.
#[derive(Debug, Clone)]
pub struct AlterSubscription {
  /// Subscription name.
  pub name: NodeList,
  /// Action family.
  pub action: SubscriptionAction,
  /// New connection string of `CONNECTION`.
  pub conninfo: Option<ExprAstId>,
  /// Publication names of `SET PUBLICATION`.
  pub publication_li: NodeList,
  /// Option nodes.
  pub option_li: NodeList,
  /// New owner of `OWNER TO`.
  pub owner: Option<NodeList>,
  /// New name of `RENAME TO`.
  pub new_name: Option<NodeList>,
  /// Source span.
  pub span: Span,
}

/// `ALTER SUBSCRIPTION` action family.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SubscriptionAction {
  /// `CONNECTION`.
  Connection,
  /// `SET PUBLICATION`.
  SetPublication,
  /// `REFRESH PUBLICATION`.
  RefreshPublication,
  /// `ENABLE`.
  Enable,
  /// `DISABLE`.
  Disable,
  /// `SET (...)`.
  SetOption,
  /// `OWNER TO`.
  Owner,
  /// `RENAME TO`.
  Rename,
  /// Unmodelled action.
  Generic,
}

/// `ALTER TABLE` body.
#[derive(Debug, Clone)]
pub struct AlterTable {
  /// Relation name.
  pub name: NodeList,
  /// Actions.
  pub action_li: NodeList,
  /// Source span.
  pub span: Span,
}

/// One `ALTER TABLE` action.
#[derive(Debug, Clone)]
pub struct AlterAction {
  /// Action family.
  pub kind: AlterActionKind,
  /// Affected column or constraint name.
  pub name: NodeList,
  /// Parsed column or constraint definition, when available.
  pub definition: Option<NodeId>,
  /// Structured payload of the modelled action forms.
  pub detail: AlterActionDetail,
  /// Verbatim action tail for forms the parser does not model structurally.
  pub tail: String,
  /// Source span.
  pub span: Span,
}

/// Structured body of one `ALTER TABLE`/`ALTER TYPE` action.
///
/// Every variant reproduces a clause the parser consumed in full, so the
/// remaining `tail` text keeps holding only the unmodelled remainder.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AlterActionDetail {
  /// The action form carries no extra structure beyond `kind`.
  None,
  /// `ENABLE`/`DISABLE`/`FORCE`/`NO FORCE ROW LEVEL SECURITY`.
  RowLevelSecurity(RlsToggle),
  /// `ALTER COLUMN c SET DEFAULT expr`.
  SetDefault(ExprAstId),
  /// `ALTER COLUMN c SET NOT NULL`.
  SetNotNull,
  /// `ALTER COLUMN c DROP DEFAULT`.
  DropDefault,
  /// `ALTER COLUMN c DROP NOT NULL`.
  DropNotNull,
  /// `ALTER TYPE t ADD VALUE [IF NOT EXISTS] 'label' [BEFORE|AFTER 'anchor']`.
  AddEnumValue {
    /// Whether `IF NOT EXISTS` guarded the addition.
    if_not_exists: bool,
    /// New enum label.
    label: Option<ExprAstId>,
    /// `BEFORE`/`AFTER` anchor of the insertion point.
    anchor: Option<EnumAnchor>,
  },
  /// `ALTER TYPE t RENAME VALUE 'old' TO 'new'`.
  RenameEnumValue {
    /// Renamed label.
    old: Option<ExprAstId>,
    /// Replacement label.
    new: Option<ExprAstId>,
  },
  /// `OWNER TO role`.
  Owner(NodeList),
  /// `ATTACH PARTITION child [FOR VALUES ...]`.
  AttachPartition {
    /// Child relation name.
    child: NodeList,
    /// Partition bound; `None` for `ALTER INDEX ... ATTACH PARTITION`.
    bound: Option<PartitionBound>,
  },
  /// `DETACH PARTITION child`.
  DetachPartition {
    /// Child relation name.
    child: NodeList,
  },
  /// `INCREMENT [BY] value`.
  SequenceIncrement(ExprAstId),
  /// `MINVALUE value`.
  SequenceMinValue(ExprAstId),
  /// `NO MINVALUE`.
  SequenceNoMinValue,
  /// `MAXVALUE value`.
  SequenceMaxValue(ExprAstId),
  /// `NO MAXVALUE`.
  SequenceNoMaxValue,
  /// `START [WITH] value`.
  SequenceStart(ExprAstId),
  /// `CACHE value`.
  SequenceCache(ExprAstId),
  /// `CYCLE` (`true`) or `NO CYCLE` (`false`).
  SequenceCycle(bool),
  /// `RESTART [WITH] value`.
  SequenceRestart(Option<ExprAstId>),
  /// `OWNED BY table.column` or `OWNED BY NONE`.
  SequenceOwnedBy(Option<NodeList>),
  /// `ENABLE [REPLICA | ALWAYS] TRIGGER <name | ALL | USER>` or
  /// `DISABLE TRIGGER <name | ALL | USER>`.
  TriggerState {
    /// Target firing mode.
    enable: TriggerEnable,
    /// Target trigger selector.
    target: TriggerTarget,
  },
}

/// Firing mode set by `ALTER TABLE ... ENABLE/DISABLE [...] TRIGGER`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TriggerEnable {
  /// `ENABLE TRIGGER` (`O`).
  Origin,
  /// `ENABLE REPLICA TRIGGER` (`R`).
  Replica,
  /// `ENABLE ALWAYS TRIGGER` (`A`).
  Always,
  /// `DISABLE TRIGGER` (`D`).
  Disabled,
}

/// Target selector of `ALTER TABLE ... ENABLE/DISABLE [...] TRIGGER`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TriggerTarget {
  /// Specific trigger name stored in `AlterAction::name`.
  Named,
  /// `ALL` triggers on the relation.
  All,
  /// `USER` triggers on the relation.
  User,
}

/// Row-level security toggle of one `ALTER TABLE` action.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RlsToggle {
  /// `ENABLE ROW LEVEL SECURITY`.
  Enable,
  /// `DISABLE ROW LEVEL SECURITY`.
  Disable,
  /// `FORCE ROW LEVEL SECURITY`.
  Force,
  /// `NO FORCE ROW LEVEL SECURITY`.
  NoForce,
}

/// `BEFORE`/`AFTER` anchor of an `ADD VALUE` enum action.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EnumAnchor {
  /// Neighbor label the new value is placed against.
  pub label: Option<ExprAstId>,
  /// `true` for `AFTER`, `false` for `BEFORE`.
  pub after: bool,
}

/// `ALTER TABLE` action family.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AlterActionKind {
  /// `ADD COLUMN`.
  AddColumn,
  /// `DROP COLUMN`.
  DropColumn,
  /// `ALTER COLUMN`.
  AlterColumn,
  /// `ADD` table constraint.
  AddConstraint,
  /// `DROP CONSTRAINT`.
  DropConstraint,
  /// `VALIDATE CONSTRAINT`.
  ValidateConstraint,
  /// `ENABLE`/`FORCE`/`DISABLE ROW LEVEL SECURITY`.
  RowLevelSecurity,
  /// Trigger or rule state change.
  TriggerState,
  /// `OWNER TO`.
  Owner,
  /// `RENAME`.
  Rename,
  /// `SET`.
  Set,
  /// `RESET`.
  Reset,
  /// `ATTACH PARTITION`.
  AttachPartition,
  /// `DETACH PARTITION`.
  DetachPartition,
  /// Unmodelled action.
  Generic,
}

/// `REASSIGN OWNED` statement.
#[derive(Debug, Clone)]
pub struct ReassignOwnedStmt {
  /// Roles whose owned objects are reassigned.
  pub old_role_li: NodeList,
  /// New owner role.
  pub new_role: NodeList,
  /// Source span.
  pub span: Span,
}

/// `DROP` statement.
#[derive(Debug, Clone)]
pub struct DropStmt {
  /// Object kind.
  pub kind: DropKind,
  /// Whether `IF EXISTS` was present.
  pub if_exists: bool,
  /// Dropped object names.
  pub name_li: NodeList,
  /// `CASCADE`/`RESTRICT`.
  pub behavior: Option<DropBehavior>,
  /// `DROP DATABASE ... WITH (FORCE)`.
  pub force: bool,
  /// Source span.
  pub span: Span,
}

/// Dropped object kind.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DropKind {
  /// `ORG`.
  Org,
  /// `DATABASE`.
  Database,
  /// `SCHEMA`.
  Schema,
  /// `TABLE`.
  Table,
  /// `INDEX`.
  Index,
  /// `VIEW`.
  View,
  /// `MATERIALIZED VIEW`.
  MaterializedView,
  /// `SEQUENCE`.
  Sequence,
  /// `TYPE`.
  Type,
  /// `DOMAIN`.
  Domain,
  /// `ROLE`/`USER`.
  Role,
  /// `POLICY`.
  Policy,
  /// `TRIGGER`.
  Trigger,
  /// `FUNCTION`.
  Function,
  /// `PUBLICATION`.
  Publication,
  /// `SUBSCRIPTION`.
  Subscription,
  /// `EXTENSION`.
  Extension,
  /// `OWNED`.
  Owned,
  /// Unmodelled kind.
  Generic,
}

/// Drop behavior.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DropBehavior {
  /// `CASCADE`.
  Cascade,
  /// `RESTRICT`.
  Restrict,
}
