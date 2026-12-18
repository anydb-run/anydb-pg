//! Parser-relevant keyword spellings.

/// `all`.
pub const ALL: &str = "all";
/// `and`.
pub const AND: &str = "and";
/// `array`.
pub const ARRAY: &str = "array";
/// `as`.
pub const AS: &str = "as";
/// `asc`.
pub const ASC: &str = "asc";
/// `asymmetric` (accepted spelling of the default BETWEEN mode).
pub const ASYMMETRIC: &str = "asymmetric";
/// `at`.
pub const AT: &str = "at";
/// `between`.
pub const BETWEEN: &str = "between";
/// `by`.
pub const BY: &str = "by";
/// `case`.
pub const CASE: &str = "case";
/// `cast`.
pub const CAST: &str = "cast";
/// `collate`.
pub const COLLATE: &str = "collate";
/// `cross`.
pub const CROSS: &str = "cross";
/// `cube`.
pub const CUBE: &str = "cube";
/// `current`.
pub const CURRENT: &str = "current";
/// `desc`.
pub const DESC: &str = "desc";
/// `distinct`.
pub const DISTINCT: &str = "distinct";
/// `else`.
pub const ELSE: &str = "else";
/// `end`.
pub const END: &str = "end";
/// `escape`.
pub const ESCAPE: &str = "escape";
/// `except`.
pub const EXCEPT: &str = "except";
/// `exclude`.
pub const EXCLUDE: &str = "exclude";
/// `exists`.
pub const EXISTS: &str = "exists";
/// `false`.
pub const FALSE: &str = "false";
/// `fetch`.
pub const FETCH: &str = "fetch";
/// `filter`.
pub const FILTER: &str = "filter";
/// `first`.
pub const FIRST: &str = "first";
/// `following`.
pub const FOLLOWING: &str = "following";
/// `for`.
pub const FOR: &str = "for";
/// `from`.
pub const FROM: &str = "from";
/// `full`.
pub const FULL: &str = "full";
/// `group`.
pub const GROUP: &str = "group";
/// `grouping`.
pub const GROUPING: &str = "grouping";
/// `groups`.
pub const GROUPS: &str = "groups";
/// `having`.
pub const HAVING: &str = "having";
/// `ilike`.
pub const ILIKE: &str = "ilike";
/// `in`.
pub const IN: &str = "in";
/// `inner`.
pub const INNER: &str = "inner";
/// `intersect`.
pub const INTERSECT: &str = "intersect";
/// `interval`.
pub const INTERVAL: &str = "interval";
/// `is`.
pub const IS: &str = "is";
/// `isnull`.
pub const ISNULL: &str = "isnull";
/// `join`.
pub const JOIN: &str = "join";
/// `key`.
pub const KEY: &str = "key";
/// `last`.
pub const LAST: &str = "last";
/// `lateral`.
pub const LATERAL: &str = "lateral";
/// `left`.
pub const LEFT: &str = "left";
/// `like`.
pub const LIKE: &str = "like";
/// `limit`.
pub const LIMIT: &str = "limit";
/// `local`.
pub const LOCAL: &str = "local";
/// `locked`.
pub const LOCKED: &str = "locked";
/// `materialized`.
pub const MATERIALIZED: &str = "materialized";
/// `natural`.
pub const NATURAL: &str = "natural";
/// `nchar`.
pub const NCHAR: &str = "nchar";
/// `next`.
pub const NEXT: &str = "next";
/// `no`.
pub const NO: &str = "no";
/// `not`.
pub const NOT: &str = "not";
/// `nowait`.
pub const NOWAIT: &str = "nowait";
/// `null`.
pub const NULL: &str = "null";
/// `nulls`.
pub const NULLS: &str = "nulls";
/// `notnull`.
pub const NOTNULL: &str = "notnull";
/// `of`.
pub const OF: &str = "of";
/// `offset`.
pub const OFFSET: &str = "offset";
/// `on`.
pub const ON: &str = "on";
/// `only`.
pub const ONLY: &str = "only";
/// `or`.
pub const OR: &str = "or";
/// `order`.
pub const ORDER: &str = "order";
/// `others`.
pub const OTHERS: &str = "others";
/// `outer`.
pub const OUTER: &str = "outer";
/// `over`.
pub const OVER: &str = "over";
/// `partition`.
pub const PARTITION: &str = "partition";
/// `preceding`.
pub const PRECEDING: &str = "preceding";
/// `qualify` (anydb extension, not a PostgreSQL keyword).
pub const QUALIFY: &str = "qualify";
/// `range`.
pub const RANGE: &str = "range";
/// `recursive`.
pub const RECURSIVE: &str = "recursive";
/// `right`.
pub const RIGHT: &str = "right";
/// `rollup`.
pub const ROLLUP: &str = "rollup";
/// `row`.
pub const ROW: &str = "row";
/// `rows`.
pub const ROWS: &str = "rows";
/// `select`.
pub const SELECT: &str = "select";
/// `sets`.
pub const SETS: &str = "sets";
/// `share`.
pub const SHARE: &str = "share";
/// `similar`.
pub const SIMILAR: &str = "similar";
/// `skip`.
pub const SKIP: &str = "skip";
/// `symmetric`.
pub const SYMMETRIC: &str = "symmetric";
/// `then`.
pub const THEN: &str = "then";
/// `ties`.
pub const TIES: &str = "ties";
/// `time`.
pub const TIME: &str = "time";
/// `to`.
pub const TO: &str = "to";
/// `true`.
pub const TRUE: &str = "true";
/// `unbounded`.
pub const UNBOUNDED: &str = "unbounded";
/// `union`.
pub const UNION: &str = "union";
/// `unknown`.
pub const UNKNOWN: &str = "unknown";
/// `update`.
pub const UPDATE: &str = "update";
/// `using`.
pub const USING: &str = "using";
/// `values`.
pub const VALUES: &str = "values";
/// `variadic`.
pub const VARIADIC: &str = "variadic";
/// `when`.
pub const WHEN: &str = "when";
/// `where`.
pub const WHERE: &str = "where";
/// `window`.
pub const WINDOW: &str = "window";
/// `with`.
pub const WITH: &str = "with";
/// `without`.
pub const WITHOUT: &str = "without";
/// `zone`.
pub const ZONE: &str = "zone";
/// `insert` keyword.
pub const INSERT: &str = "insert";
/// `into` keyword.
pub const INTO: &str = "into";
/// `default` keyword.
pub const DEFAULT: &str = "default";
/// `conflict` keyword.
pub const CONFLICT: &str = "conflict";
/// `nothing` keyword.
pub const NOTHING: &str = "nothing";
/// `constraint` keyword.
pub const CONSTRAINT: &str = "constraint";
/// `merge` keyword.
pub const MERGE: &str = "merge";
/// `matched` keyword.
pub const MATCHED: &str = "matched";
/// `source` keyword.
pub const SOURCE: &str = "source";
/// `target` keyword.
pub const TARGET: &str = "target";
/// `copy` keyword.
pub const COPY: &str = "copy";
/// `stdin` keyword.
pub const STDIN: &str = "stdin";
/// `stdout` keyword.
pub const STDOUT: &str = "stdout";
/// `program` keyword.
pub const PROGRAM: &str = "program";
/// `format` keyword.
pub const FORMAT: &str = "format";
/// `delimiter` keyword.
pub const DELIMITER: &str = "delimiter";
/// `header` keyword.
pub const HEADER: &str = "header";
/// `quote` keyword.
pub const QUOTE: &str = "quote";
/// `force` keyword.
pub const FORCE: &str = "force";
/// `csv` keyword.
pub const CSV: &str = "csv";
/// `binary` keyword.
pub const BINARY: &str = "binary";
/// `freeze` keyword.
pub const FREEZE: &str = "freeze";
/// `encoding` keyword.
pub const ENCODING: &str = "encoding";
/// `template` keyword.
pub const TEMPLATE: &str = "template";
/// `owner` keyword.
pub const OWNER: &str = "owner";
/// `connection` keyword.
pub const CONNECTION: &str = "connection";
/// `database` keyword.
pub const DATABASE: &str = "database";
/// `schema` keyword.
pub const SCHEMA: &str = "schema";
/// `table` keyword.
pub const TABLE: &str = "table";
/// `temp` keyword.
pub const TEMP: &str = "temp";
/// `temporary` keyword.
pub const TEMPORARY: &str = "temporary";
/// `unlogged` keyword.
pub const UNLOGGED: &str = "unlogged";
/// `if` keyword.
pub const IF: &str = "if";
/// `generated` keyword.
pub const GENERATED: &str = "generated";
/// `always` keyword.
pub const ALWAYS: &str = "always";
/// `stored` keyword.
pub const STORED: &str = "stored";
/// `virtual` keyword.
pub const VIRTUAL: &str = "virtual";
/// `identity` keyword.
pub const IDENTITY: &str = "identity";
/// `increment` keyword.
pub const INCREMENT: &str = "increment";
/// `minvalue` keyword.
pub const MINVALUE: &str = "minvalue";
/// `maxvalue` keyword.
pub const MAXVALUE: &str = "maxvalue";
/// `start` keyword.
pub const START: &str = "start";
/// `cache` keyword.
pub const CACHE: &str = "cache";
/// `cycle` keyword.
pub const CYCLE: &str = "cycle";
/// `owned` keyword.
pub const OWNED: &str = "owned";
/// `none` keyword.
pub const NONE: &str = "none";
/// `index` keyword.
pub const INDEX: &str = "index";
/// `concurrently` keyword.
pub const CONCURRENTLY: &str = "concurrently";
/// `include` keyword.
pub const INCLUDE: &str = "include";
/// `view` keyword.
pub const VIEW: &str = "view";
/// `sequence` keyword.
pub const SEQUENCE: &str = "sequence";
/// `type` keyword.
pub const TYPE: &str = "type";
/// `enum` keyword.
pub const ENUM: &str = "enum";
/// `domain` keyword.
pub const DOMAIN: &str = "domain";
/// `role` keyword.
pub const ROLE: &str = "role";
/// `user` keyword.
pub const USER: &str = "user";
/// `password` keyword.
pub const PASSWORD: &str = "password";
/// `login` keyword.
pub const LOGIN: &str = "login";
/// `nologin` keyword.
pub const NOLOGIN: &str = "nologin";
/// `superuser` keyword.
pub const SUPERUSER: &str = "superuser";
/// `createdb` keyword.
pub const CREATEDB: &str = "createdb";
/// `createrole` keyword.
pub const CREATEROLE: &str = "createrole";
/// `inherit` keyword.
pub const INHERIT: &str = "inherit";
/// `replication` keyword.
pub const REPLICATION: &str = "replication";
/// `bypassrls` keyword.
pub const BYPASSRLS: &str = "bypassrls";
/// `valid` keyword.
pub const VALID: &str = "valid";
/// `until` keyword.
pub const UNTIL: &str = "until";
/// `policy` keyword.
pub const POLICY: &str = "policy";
/// `permissive` keyword.
pub const PERMISSIVE: &str = "permissive";
/// `restrictive` keyword.
pub const RESTRICTIVE: &str = "restrictive";
/// `public` keyword.
pub const PUBLIC: &str = "public";
/// `check` keyword.
pub const CHECK: &str = "check";
/// `trigger` keyword.
pub const TRIGGER: &str = "trigger";
/// `before` keyword.
pub const BEFORE: &str = "before";
/// `after` keyword.
pub const AFTER: &str = "after";
/// `instead` keyword.
pub const INSTEAD: &str = "instead";
/// `each` keyword.
pub const EACH: &str = "each";
/// `statement` keyword.
pub const STATEMENT: &str = "statement";
/// `execute` keyword.
pub const EXECUTE: &str = "execute";
/// `function` keyword.
pub const FUNCTION: &str = "function";
/// `procedure` keyword.
pub const PROCEDURE: &str = "procedure";
/// `returns` keyword.
pub const RETURNS: &str = "returns";
/// `language` keyword.
pub const LANGUAGE: &str = "language";
/// `immutable` keyword.
pub const IMMUTABLE: &str = "immutable";
/// `stable` keyword.
pub const STABLE: &str = "stable";
/// `volatile` keyword.
pub const VOLATILE: &str = "volatile";
/// `strict` keyword.
pub const STRICT: &str = "strict";
/// `security` keyword.
pub const SECURITY: &str = "security";
/// `definer` keyword.
pub const DEFINER: &str = "definer";
/// `invoker` keyword.
pub const INVOKER: &str = "invoker";
/// `cost` keyword.
pub const COST: &str = "cost";
/// `grant` keyword.
pub const GRANT: &str = "grant";
/// `revoke` keyword.
pub const REVOKE: &str = "revoke";
/// `privileges` keyword.
pub const PRIVILEGES: &str = "privileges";
/// `option` keyword.
pub const OPTION: &str = "option";
/// `cascade` keyword.
pub const CASCADE: &str = "cascade";
/// `restrict` keyword.
pub const RESTRICT: &str = "restrict";
/// `truncate` keyword.
pub const TRUNCATE: &str = "truncate";
/// `restart` keyword.
pub const RESTART: &str = "restart";
/// `continue` keyword.
pub const CONTINUE: &str = "continue";
/// `comment` keyword.
pub const COMMENT: &str = "comment";
/// `listen` keyword.
pub const LISTEN: &str = "listen";
/// `notify` keyword.
pub const NOTIFY: &str = "notify";
/// `unlisten` keyword.
pub const UNLISTEN: &str = "unlisten";
/// `begin` keyword.
pub const BEGIN: &str = "begin";
/// `transaction` keyword.
pub const TRANSACTION: &str = "transaction";
/// `work` keyword.
pub const WORK: &str = "work";
/// `isolation` keyword.
pub const ISOLATION: &str = "isolation";
/// `level` keyword.
pub const LEVEL: &str = "level";
/// `read` keyword.
pub const READ: &str = "read";
/// `write` keyword.
pub const WRITE: &str = "write";
/// `committed` keyword.
pub const COMMITTED: &str = "committed";
/// `uncommitted` keyword.
pub const UNCOMMITTED: &str = "uncommitted";
/// `repeatable` keyword.
pub const REPEATABLE: &str = "repeatable";
/// `serializable` keyword.
pub const SERIALIZABLE: &str = "serializable";
/// `deferrable` keyword.
pub const DEFERRABLE: &str = "deferrable";
/// `savepoint` keyword.
pub const SAVEPOINT: &str = "savepoint";
/// `release` keyword.
pub const RELEASE: &str = "release";
/// `rollback` keyword.
pub const ROLLBACK: &str = "rollback";
/// `commit` keyword.
pub const COMMIT: &str = "commit";
/// `prepare` keyword.
pub const PREPARE: &str = "prepare";
/// `deallocate` keyword.
pub const DEALLOCATE: &str = "deallocate";
/// `show` keyword.
pub const SHOW: &str = "show";
/// `reset` keyword.
pub const RESET: &str = "reset";
/// `explain` keyword.
pub const EXPLAIN: &str = "explain";
/// `analyze` keyword.
pub const ANALYZE: &str = "analyze";
/// `verbose` keyword.
pub const VERBOSE: &str = "verbose";
/// `buffers` keyword.
pub const BUFFERS: &str = "buffers";
/// `alter` keyword.
pub const ALTER: &str = "alter";
/// `add` keyword.
pub const ADD: &str = "add";
/// `drop` keyword.
pub const DROP: &str = "drop";
/// `column` keyword.
pub const COLUMN: &str = "column";
/// `enable` keyword.
pub const ENABLE: &str = "enable";
/// `disable` keyword.
pub const DISABLE: &str = "disable";
/// `rename` keyword.
pub const RENAME: &str = "rename";
/// `validate` keyword.
pub const VALIDATE: &str = "validate";
/// `cluster` keyword.
pub const CLUSTER: &str = "cluster";
/// `vacuum` keyword.
pub const VACUUM: &str = "vacuum";
/// `reindex` keyword.
pub const REINDEX: &str = "reindex";
/// `repack` keyword.
pub const REPACK: &str = "repack";
/// `storage` keyword.
pub const STORAGE: &str = "storage";
/// `compression` keyword.
pub const COMPRESSION: &str = "compression";
/// `reassign` keyword.
pub const REASSIGN: &str = "reassign";
/// `lock` keyword.
pub const LOCK: &str = "lock";
/// `refresh` keyword.
pub const REFRESH: &str = "refresh";
/// `discard` keyword.
pub const DISCARD: &str = "discard";
/// `checkpoint` keyword.
pub const CHECKPOINT: &str = "checkpoint";
/// `call` keyword.
pub const CALL: &str = "call";
/// `load` keyword.
pub const LOAD: &str = "load";
/// `declare` keyword.
pub const DECLARE: &str = "declare";
/// `cursor` keyword.
pub const CURSOR: &str = "cursor";
/// `move` keyword.
pub const MOVE: &str = "move";
/// `close` keyword.
pub const CLOSE: &str = "close";
/// `label` keyword.
pub const LABEL: &str = "label";
/// `import` keyword.
pub const IMPORT: &str = "import";
/// `foreign` keyword.
pub const FOREIGN: &str = "foreign";
/// `data` keyword.
pub const DATA: &str = "data";
/// `wrapper` keyword.
pub const WRAPPER: &str = "wrapper";
/// `server` keyword.
pub const SERVER: &str = "server";
/// `mapping` keyword.
pub const MAPPING: &str = "mapping";
/// `publication` keyword.
pub const PUBLICATION: &str = "publication";
/// `subscription` keyword.
pub const SUBSCRIPTION: &str = "subscription";
/// `statistics` keyword.
pub const STATISTICS: &str = "statistics";
/// `collation` keyword.
pub const COLLATION: &str = "collation";
/// `conversion` keyword.
pub const CONVERSION: &str = "conversion";
/// `operator` keyword.
pub const OPERATOR: &str = "operator";
/// `aggregate` keyword.
pub const AGGREGATE: &str = "aggregate";
/// `access` keyword.
pub const ACCESS: &str = "access";
/// `method` keyword.
pub const METHOD: &str = "method";
/// `extension` keyword.
pub const EXTENSION: &str = "extension";
/// `transform` keyword.
pub const TRANSFORM: &str = "transform";
/// `text` keyword.
pub const TEXT: &str = "text";
/// `search` keyword.
pub const SEARCH: &str = "search";
/// `configuration` keyword.
pub const CONFIGURATION: &str = "configuration";
/// `dictionary` keyword.
pub const DICTIONARY: &str = "dictionary";
/// `parser` keyword.
pub const PARSER: &str = "parser";
/// `rule` keyword.
pub const RULE: &str = "rule";
/// `tablespace` keyword.
pub const TABLESPACE: &str = "tablespace";
/// `member` keyword.
pub const MEMBER: &str = "member";
/// `admin` keyword.
pub const ADMIN: &str = "admin";
/// `granted` keyword.
pub const GRANTED: &str = "granted";
/// `session` keyword.
pub const SESSION: &str = "session";
/// `snapshot` keyword.
pub const SNAPSHOT: &str = "snapshot";
/// `characteristics` keyword.
pub const CHARACTERISTICS: &str = "characteristics";
/// `precision` keyword.
pub const PRECISION: &str = "precision";
/// `varying` keyword.
pub const VARYING: &str = "varying";
/// `national` keyword.
pub const NATIONAL: &str = "national";
/// `json` keyword.
pub const JSON: &str = "json";
/// `normalized` keyword.
pub const NORMALIZED: &str = "normalized";
/// `document` keyword.
pub const DOCUMENT: &str = "document";
/// `value` keyword.
pub const VALUE: &str = "value";
/// `object` keyword.
pub const OBJECT: &str = "object";
/// `scalar` keyword.
pub const SCALAR: &str = "scalar";
/// `unique` keyword.
pub const UNIQUE: &str = "unique";
/// `keys` keyword.
pub const KEYS: &str = "keys";
/// `within` keyword.
pub const WITHIN: &str = "within";
/// `ordinality` keyword.
pub const ORDINALITY: &str = "ordinality";
/// `tablesample` keyword.
pub const TABLESAMPLE: &str = "tablesample";
/// `system` keyword.
pub const SYSTEM: &str = "system";
/// `authorization` keyword.
pub const AUTHORIZATION: &str = "authorization";
/// `inherits` keyword.
pub const INHERITS: &str = "inherits";
/// `preserve` keyword.
pub const PRESERVE: &str = "preserve";
/// `delete` keyword.
pub const DELETE: &str = "delete";
/// `oids` keyword.
pub const OIDS: &str = "oids";
/// `overlaps` keyword.
pub const OVERLAPS: &str = "overlaps";
/// `costs` keyword.
pub const COSTS: &str = "costs";
/// `settings` keyword.
pub const SETTINGS: &str = "settings";
/// `wal` keyword.
pub const WAL: &str = "wal";
/// `timing` keyword.
pub const TIMING: &str = "timing";
/// `summary` keyword.
pub const SUMMARY: &str = "summary";
/// `memory` keyword.
pub const MEMORY: &str = "memory";
/// `serialize` keyword.
pub const SERIALIZE: &str = "serialize";
/// `generic_plan` keyword.
pub const GENERIC_PLAN: &str = "generic_plan";
/// `analyse` keyword.
pub const ANALYSE: &str = "analyse";
/// `out` keyword.
pub const OUT: &str = "out";
/// `inout` keyword.
pub const INOUT: &str = "inout";
/// `leakproof` keyword.
pub const LEAKPROOF: &str = "leakproof";
/// `called` keyword.
pub const CALLED: &str = "called";
/// `input` keyword.
pub const INPUT: &str = "input";
/// `parallel` keyword.
pub const PARALLEL: &str = "parallel";
/// `safe` keyword.
pub const SAFE: &str = "safe";
/// `unsafe` keyword.
pub const UNSAFE: &str = "unsafe";
/// `restricted` keyword.
pub const RESTRICTED: &str = "restricted";
/// `support` keyword.
pub const SUPPORT: &str = "support";
/// `return` keyword.
pub const RETURN: &str = "return";
/// `create` keyword.
pub const CREATE: &str = "create";
/// `abort` keyword.
pub const ABORT: &str = "abort";
/// `prepared` keyword.
pub const PREPARED: &str = "prepared";
/// `chain` keyword.
pub const CHAIN: &str = "chain";
/// `set` keyword.
pub const SET: &str = "set";
/// `do` keyword.
pub const DO_KW: &str = "do";
/// `old` keyword.
pub const OLD: &str = "old";
/// `new` keyword.
pub const NEW: &str = "new";
/// `returning` keyword.
pub const RETURNING: &str = "returning";
/// `global` keyword.
pub const GLOBAL: &str = "global";
/// `replace` keyword.
pub const REPLACE: &str = "replace";
/// `primary` keyword.
pub const PRIMARY: &str = "primary";
/// `references` keyword.
pub const REFERENCES: &str = "references";
/// `initially` keyword.
pub const INITIALLY: &str = "initially";
/// `match` keyword.
pub const MATCH: &str = "match";
/// `partial` keyword.
pub const PARTIAL: &str = "partial";
/// `simple` keyword.
pub const SIMPLE: &str = "simple";
/// `cascaded` keyword.
pub const CASCADED: &str = "cascaded";
/// `referencing` keyword.
pub const REFERENCING: &str = "referencing";
/// `setof` keyword.
pub const SETOF: &str = "setof";
/// `routine` keyword.
pub const ROUTINE: &str = "routine";
/// `routines` keyword.
pub const ROUTINES: &str = "routines";
/// `functions` keyword.
pub const FUNCTIONS: &str = "functions";
/// `usage` keyword.
pub const USAGE: &str = "usage";
/// `connect` keyword.
pub const CONNECT: &str = "connect";
/// `deferred` keyword.
pub const DEFERRED: &str = "deferred";
/// `immediate` keyword.
pub const IMMEDIATE: &str = "immediate";
/// `event` keyword.
pub const EVENT: &str = "event";
/// `also` keyword.
pub const ALSO: &str = "also";
/// `tables` keyword.
pub const TABLES: &str = "tables";
/// `org` (anydb extension, a soft keyword).
pub const ORG: &str = "org";
/// `use` (anydb extension, a soft keyword).
pub const USE: &str = "use";
/// `plans` keyword.
pub const PLANS: &str = "plans";
/// `sequences` keyword.
pub const SEQUENCES: &str = "sequences";
/// `constraints` keyword.
pub const CONSTRAINTS: &str = "constraints";
/// `enforced` keyword.
pub const ENFORCED: &str = "enforced";
/// `overriding` keyword.
pub const OVERRIDING: &str = "overriding";
/// `any` keyword.
pub const ANY: &str = "any";
/// `some` keyword.
pub const SOME: &str = "some";
/// `placing` keyword.
pub const PLACING: &str = "placing";
/// `both` keyword.
pub const BOTH: &str = "both";
/// `leading` keyword.
pub const LEADING: &str = "leading";
/// `trailing` keyword.
pub const TRAILING: &str = "trailing";
/// `depth` keyword.
pub const DEPTH: &str = "depth";
/// `breadth` keyword.
pub const BREADTH: &str = "breadth";
/// `xml` keyword.
pub const XML: &str = "xml";
/// `respect` keyword.
pub const RESPECT: &str = "respect";
/// `ignore` keyword.
pub const IGNORE: &str = "ignore";
/// `uescape` keyword.
pub const UESCAPE: &str = "uescape";
/// `period` keyword.
pub const PERIOD: &str = "period";
/// `current_date` keyword.
pub const CURRENT_DATE: &str = "current_date";
/// `current_time` keyword.
pub const CURRENT_TIME: &str = "current_time";
/// `current_timestamp` keyword.
pub const CURRENT_TIMESTAMP: &str = "current_timestamp";
/// `localtime` keyword.
pub const LOCALTIME: &str = "localtime";
/// `localtimestamp` keyword.
pub const LOCALTIMESTAMP: &str = "localtimestamp";
/// `date` keyword.
pub const DATE: &str = "date";
/// `timestamp` keyword.
pub const TIMESTAMP: &str = "timestamp";
/// `action` keyword.
pub const ACTION: &str = "action";
/// `current_catalog` keyword.
pub const CURRENT_CATALOG: &str = "current_catalog";
/// `current_role` keyword.
pub const CURRENT_ROLE: &str = "current_role";
/// `current_schema` keyword.
pub const CURRENT_SCHEMA: &str = "current_schema";
/// `current_user` keyword.
pub const CURRENT_USER: &str = "current_user";
/// `session_user` keyword.
pub const SESSION_USER: &str = "session_user";
/// `system_user` keyword.
pub const SYSTEM_USER: &str = "system_user";
/// `replica` keyword.
pub const REPLICA: &str = "replica";
