//! Regression coverage for the `07f3d` review fixes.

use anydb_base::{
  DatabaseId, OrgId, OwnedDatum, RoleId, SQLSTATE_UNDEFINED_OBJECT, SqlArray, TimeoutCeiling,
};
use anydb_pg_binder::SchemaSnapshotExt;
use anydb_pg_sysview::{
  PROC_LI, PgRoleMeta, SessionAuth, SnapshotSource, SysContext, SysFuncEval, proc_by_name,
  proc_by_oid,
};
use anydb_plan::SchemaSnapshot;
use anydb_spi_tenant::CapMask;
use ihash::{HashSet, HashSetExt};

fn setup() -> (SnapshotSource, SysContext) {
  let snapshot =
    SchemaSnapshot::from_ddl("CREATE TABLE public.orders (id bigint);").expect("snapshot");
  let source = SnapshotSource::from_snapshot(&snapshot);
  let session = SessionAuth::database_scoped(
    OrgId::new(1),
    DatabaseId::new(1),
    RoleId::new(10),
    "anydb",
    "org_a",
    "alice",
  );
  (source, SysContext::new(session, 1_700_000_000, 4242))
}

fn text(value: &str) -> OwnedDatum {
  OwnedDatum::Text(value.into())
}

fn int(value: i64) -> OwnedDatum {
  OwnedDatum::Int8(value)
}

fn role(id: u64, name: &str, cap_mask: CapMask) -> PgRoleMeta {
  PgRoleMeta {
    org_id: OrgId::new(1),
    role_id: RoleId::new(id),
    pg_oid: 9_000 + id as u32,
    name: name.into(),
    superuser: false,
    cap_mask,
    allowed_db_id: Some(DatabaseId::new(1)),
    can_login: true,
    can_create_db: false,
    can_create_role: false,
    bypass_rls: false,
    can_replicate: false,
    conn_limit: -1,
    valid_until_us: None,
    timeout_ceiling: TimeoutCeiling::default(),
  }
}

#[test]
fn format_handles_temporal_and_binary_datums() {
  let (source, ctx) = setup();
  let mut eval = SysFuncEval::new(&ctx, &source);
  let cases = [
    (OwnedDatum::Date(0), "1970-01-01"),
    (OwnedDatum::Time(3_600_000_000), "01:00:00"),
    (OwnedDatum::TimeTz(0, 3_600), "00:00:00+01:00"),
    (OwnedDatum::Bytea(vec![0xde_u8, 0xad].into()), "\\xdead"),
    (
      OwnedDatum::Array(SqlArray::from_text_slice(&["a", "b"]).expect("array")),
      "{a,b}",
    ),
  ];
  for (value, expected) in cases {
    let got = eval
      .eval("format", &[text("%s"), value])
      .expect("format %s");
    assert_eq!(got, text(expected));
  }
}

#[test]
fn terminate_backend_is_strict_and_rejects_negative_timeout() {
  let (source, ctx) = setup();
  let mut eval = SysFuncEval::new(&ctx, &source);
  assert_eq!(
    eval
      .eval("pg_terminate_backend", &[int(4242), OwnedDatum::Null])
      .expect("strict null"),
    OwnedDatum::Null
  );
  let err = eval
    .eval("pg_terminate_backend", &[int(4242), int(-1)])
    .expect_err("negative timeout");
  assert_eq!(err.sqlstate(), "22023");
  let err = eval
    .eval("pg_terminate_backend", &[int(4242), text("soon")])
    .expect_err("non-integer timeout");
  assert_eq!(err.sqlstate(), "22023");
}

#[test]
fn has_role_validates_privileges_and_resolves_multi_hop_membership() {
  let (source, ctx) = setup();
  let source = source
    .with_role_li(vec![
      role(1, "alice", CapMask::EMPTY),
      role(2, "mid", CapMask::EMPTY),
      role(3, "boss", CapMask::EMPTY),
    ])
    .with_role_member_li(vec![(String::from("boss"), String::from("mid"))]);
  // One edge lives in the session context and one in the catalog source; the
  // combined traversal must connect them.
  let ctx = ctx.with_role_member_li(vec![(String::from("mid"), String::from("alice"))]);
  let mut eval = SysFuncEval::new(&ctx, &source);
  assert_eq!(
    eval
      .eval(
        "pg_has_role",
        &[text("alice"), text("boss"), text("MEMBER, USAGE")]
      )
      .expect("multi-hop membership"),
    OwnedDatum::Bool(true)
  );
  let err = eval
    .eval(
      "pg_has_role",
      &[text("alice"), text("boss"), text("SUPERUSER")],
    )
    .expect_err("invalid privilege");
  assert_eq!(err.sqlstate(), "22023");
  let err = eval
    .eval(
      "pg_has_role",
      &[text("alice"), text("ghost"), text("MEMBER")],
    )
    .expect_err("missing role");
  assert_eq!(err.sqlstate(), "42704");
}

#[test]
fn namespace_resolution_folds_only_unquoted_identifiers() {
  use anydb_exec::{Error as ExecError, SysViewHostSpi};
  use anydb_pg_sysview::PgSysViewProvider;

  let (source, ctx) = setup();
  let provider = PgSysViewProvider::new(ctx, source);
  assert_eq!(
    provider
      .resolve_namespace_id("pg_catalog")
      .expect("builtin"),
    11
  );
  assert_eq!(
    provider.resolve_namespace_id("PG_CATALOG").expect("folded"),
    11
  );
  assert_eq!(
    provider
      .resolve_namespace_id("\"pg_catalog\"")
      .expect("quoted"),
    11
  );
  let err = provider
    .resolve_namespace_id("\"PG_CATALOG\"")
    .expect_err("case-sensitive quoted uppercase PG_CATALOG must not match");
  assert!(
    matches!(err, ExecError::SysView(ref e) if e.sqlstate == SQLSTATE_UNDEFINED_OBJECT && e.message.contains("object not found:")),
    "expected SysView undefined_object, got {err:?}"
  );
  let public = provider.resolve_namespace_id("public").expect("public");
  assert_eq!(
    provider
      .resolve_namespace_id("PUBLIC")
      .expect("folded public"),
    public
  );
  assert_eq!(
    provider
      .resolve_namespace_id("\"public\"")
      .expect("quoted public"),
    public
  );
  let err = provider
    .resolve_namespace_id("\"PUBLIC\"")
    .expect_err("case-sensitive quoted uppercase PUBLIC must not match");
  assert!(
    matches!(err, ExecError::SysView(ref e) if e.sqlstate == SQLSTATE_UNDEFINED_OBJECT && e.message.contains("object not found:")),
    "expected SysView undefined_object, got {err:?}"
  );
}

#[test]
fn hashtext_matches_pg19_vectors_across_all_lengths_and_seeds() {
  type HashVector = (String, i32, i64, i64, i64);
  let (source, ctx) = setup();
  let mut eval = SysFuncEval::new(&ctx, &source);
  let mut vector_li: Vec<HashVector> = vec![
    (
      "".into(),
      -1_477_818_771,
      -6_939_563_903_564_495_251,
      6_158_832_220_375_811_857,
      -5_142_811_166_230_430_645,
    ),
    (
      "a".into(),
      1_075_015_857,
      3_591_986_179_850_072_241,
      6_942_402_718_208_252_407,
      8_688_456_822_845_412_000,
    ),
    (
      "a".repeat(2),
      74_219_389,
      4_429_009_407_156_453_245,
      -5_255_478_098_726_884_132,
      462_899_183_632_833_065,
    ),
    (
      "a".repeat(3),
      -1_761_544_827,
      -8_420_068_894_902_782_587,
      -3_595_285_475_411_883_965,
      -5_820_443_734_726_630_333,
    ),
    (
      "a".repeat(4),
      -467_328_870,
      -5_365_828_700_650_266_470,
      5_535_920_259_113_098_535,
      2_559_926_132_890_385_425,
    ),
    (
      "a".repeat(5),
      112_065_443,
      -147_918_742_281_651_293,
      -9_177_111_610_851_617_982,
      -3_373_611_294_611_260_501,
    ),
    (
      "a".repeat(6),
      1_823_465_892,
      3_019_523_737_904_996_772,
      -2_743_175_984_636_019_243,
      -3_131_689_830_252_356_416,
    ),
    (
      "a".repeat(7),
      1_722_988,
      6_789_609_332_311_476_844,
      -4_647_913_228_950_908_269,
      -1_961_349_609_699_135_517,
    ),
    (
      "a".repeat(8),
      1_341_257_680,
      -8_903_968_430_245_152_816,
      -1_032_143_471_882_751_893,
      1_013_685_107_064_278_012,
    ),
    (
      "a".repeat(9),
      -1_879_945_891,
      7_673_406_539_296_820_573,
      1_386_627_377_271_449_816,
      957_482_505_472_998_256,
    ),
    (
      "a".repeat(10),
      -887_349_925,
      -4_877_604_779_098_104_485,
      -7_409_639_010_255_359_179,
      794_352_401_605_611_654,
    ),
    (
      "a".repeat(11),
      432_734_725,
      7_850_250_432_747_864_581,
      -4_100_913_730_498_520_003,
      -5_607_189_441_277_297_556,
    ),
    (
      "a".repeat(12),
      873_433_057,
      -2_501_008_435_394_410_527,
      -6_984_766_227_642_896_610,
      8_480_417_753_530_069_608,
    ),
    (
      "a".repeat(13),
      -854_446_996,
      -5_415_264_552_003_425_172,
      -1_518_733_308_111_330_942,
      5_167_016_655_460_072_423,
    ),
    (
      "a".repeat(14),
      -1_947_798_370,
      3_726_030_108_975_625_374,
      -1_585_476_143_628_204_500,
      1_774_520_849_346_070_634,
    ),
    (
      "a".repeat(15),
      632_766_113,
      -5_951_140_559_111_897_439,
      6_314_912_241_365_280_793,
      6_039_467_300_492_114_759,
    ),
    (
      "a".repeat(16),
      -132_356_393,
      7_345_598_754_224_629_463,
      7_955_958_728_476_010_819,
      -4_024_012_825_771_947_791,
    ),
    (
      "a".repeat(17),
      244_187_932,
      7_229_156_418_770_567_964,
      2_394_532_784_634_468_943,
      7_657_759_461_320_854_136,
    ),
    (
      "a".repeat(18),
      -1_498_974_147,
      -3_431_748_887_559_833_539,
      3_854_432_273_856_444_549,
      -3_460_890_308_472_312_871,
    ),
    (
      "a".repeat(19),
      -290_422_277,
      6_907_228_093_752_050_171,
      6_512_757_410_589_087_639,
      2_944_464_691_109_831_623,
    ),
    (
      "a".repeat(20),
      -1_116_958_909,
      7_114_771_306_489_089_859,
      361_752_822_210_512_817,
      -8_344_452_634_051_239_123,
    ),
    (
      "a".repeat(21),
      -884_128_250,
      5_639_183_546_415_138_310,
      7_550_543_574_257_627_452,
      -6_772_442_371_871_547_116,
    ),
    (
      "a".repeat(22),
      -1_229_074_653,
      -4_357_411_392_953_921_757,
      -3_273_838_858_171_563_538,
      7_388_808_798_004_213_979,
    ),
    (
      "a".repeat(23),
      262_423_282,
      -1_967_081_449_208_921_358,
      775_666_623_250_075_781,
      2_418_870_510_684_131_439,
    ),
    (
      "a".repeat(24),
      2_024_661_516,
      8_033_388_183_438_615_052,
      -47_097_134_607_113_139,
      5_751_763_739_820_746_701,
    ),
    (
      "a".repeat(25),
      -1_211_851_833,
      -334_025_702_380_364_857,
      1_623_401_843_795_145_732,
      3_705_226_025_558_084_896,
    ),
    (
      "hello".into(),
      -1_870_292_951,
      3_449_563_369_152_288_809,
      -5_084_431_038_376_545_807,
      3_444_675_288_696_985_985,
    ),
    (
      "alice@example.com".into(),
      1_982_552_512,
      -4_418_616_537_726_101_056,
      2_205_163_025_652_292_526,
      -4_483_492_705_070_953_764,
    ),
    (
      "你好世界🚀".into(),
      745_345_150,
      7_150_334_775_728_607_358,
      -4_819_656_897_648_696_727,
      -2_393_667_675_034_935_299,
    ),
  ];
  for (input, h32, h64_0, h64_42, h64_neg1) in vector_li.drain(..) {
    assert_eq!(
      eval.eval("hashtext", &[text(&input)]).expect("hashtext"),
      OwnedDatum::Int4(h32),
      "hashtext mismatch for {input:?}"
    );
    assert_eq!(
      eval
        .eval("hashtextextended", &[text(&input), int(0)])
        .expect("hashtextextended seed 0"),
      OwnedDatum::Int8(h64_0),
      "seed 0 mismatch for {input:?}"
    );
    assert_eq!(
      eval
        .eval("hashtextextended", &[text(&input), int(42)])
        .expect("hashtextextended seed 42"),
      OwnedDatum::Int8(h64_42),
      "seed 42 mismatch for {input:?}"
    );
    assert_eq!(
      eval
        .eval("hashtextextended", &[text(&input), int(-1)])
        .expect("hashtextextended seed -1"),
      OwnedDatum::Int8(h64_neg1),
      "seed -1 mismatch for {input:?}"
    );
  }
}

#[test]
fn pg_proc_oid_is_globally_unique_and_hashtext_is_resolved() {
  let mut seen = HashSet::with_capacity(PROC_LI.len());
  for row in PROC_LI {
    assert!(
      seen.insert(row.oid),
      "duplicate pg_proc oid {} for {}",
      row.oid,
      row.name
    );
  }
  let h32 = proc_by_name("hashtext").expect("hashtext row");
  assert_eq!((h32.name, h32.oid), ("hashtext", 11090));
  let h64 = proc_by_name("hashtextextended").expect("hashtextextended row");
  assert_eq!((h64.name, h64.oid), ("hashtextextended", 11091));
  let term = proc_by_oid(11089).expect("pg_terminate_backend overload row");
  assert_eq!((term.name, term.oid), ("pg_terminate_backend", 11089));
}
