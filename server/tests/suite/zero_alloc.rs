//! Allocation gate: steady-state wire dispatch, frame encoding and the inline
//! idle scratch buffer stay off the heap.

use core::{
  alloc::{GlobalAlloc, Layout},
  cell::{Cell, RefCell},
  time::Duration,
};
use std::{alloc::System, borrow::Cow, io, net::Ipv4Addr, rc::Rc};

use anydb_base::{Oid, SqlType, TimeoutBudget, TimeoutCfg};
use anydb_net::{CoreHook, CoreServer, NetListener, NetTcpStream, NetUdsStream, Shutdown};
use anydb_pg_proto::{
  BeMessage, BindMessage, BindReq, CopyOutStep, DataRowFieldList, DescribeMessage, ExecOutput,
  ExecuteMessage, FeMessage, FieldDescription, FormatCode, GucDelta, NotificationItem,
  PROTOCOL_VERSION_3, ParseMessage, PgResult, RowBatch, SqlSessionSpi, StatementOrPortal,
  StmtDescription, TransactionStatus, decode_bind_into, decode_parse_into,
};
use anydb_pg_server::{ActiveSession, Incoming, PrepTable, prep_upsert};
use anydb_spi_net::{
  DehydratedOverlay, HandshakeOutcome, IdleParkReq, IdleSessionSpi, IdleTls, InlineOutcome, NetErr,
  NetResult, ProtocolServerSpi, RawConn, RunOutcome, SpiResumedConn, SpiRunOutcome,
};
use anydb_spi_tenant::{EngineAuthSpi, EngineLoginReq};
use anydb_spi_type::EngineId;
use hio::{current_net_core, select, tcp::TcpStream, try_join};
use hio_buf::WriteRentExt;
use hio_conn::{CoreCfg, ListenerCfg};
use hio_exec::{sleep, timeout};
use hio_sync::{AbortSource, AbortToken};
use hio_trait::AsyncReadRent;

use crate::support;

thread_local! {
  /// Whether the current thread records allocation events.
  static ARMED: Cell<bool> = const { Cell::new(false) };
  /// Allocation events recorded while armed.
  static ALLOC_CNT: Cell<usize> = const { Cell::new(0) };
}

/// Forwards to [`System`] while counting allocation events.
struct Counting;

// SAFETY: every method forwards to `System` with the same layout and returns
// its pointer unchanged; the bookkeeping only touches thread-local cells.
unsafe impl GlobalAlloc for Counting {
  unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
    record();
    // SAFETY: the caller upholds `GlobalAlloc::alloc`'s contract.
    unsafe { System.alloc(layout) }
  }

  unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
    record();
    // SAFETY: the caller upholds `GlobalAlloc::alloc_zeroed`'s contract.
    unsafe { System.alloc_zeroed(layout) }
  }

  unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
    // SAFETY: `ptr` came from this allocator with the same layout.
    unsafe { System.dealloc(ptr, layout) };
  }

  unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
    record();
    // SAFETY: `ptr` came from this allocator with the same layout.
    unsafe { System.realloc(ptr, layout, new_size) }
  }
}

#[global_allocator]
static ALLOC: Counting = Counting;

/// Records one allocation event while armed.
fn record() {
  let armed = ARMED.try_with(Cell::get).unwrap_or(false);
  if armed {
    let _ = ALLOC_CNT.try_with(|cnt| cnt.set(cnt.get() + 1));
  }
}

/// Arms the counter and returns the current event count.
fn arm() -> usize {
  let base = ALLOC_CNT.with(Cell::get);
  ARMED.with(|armed| armed.set(true));
  base
}

/// Disarms the counter and returns the events observed since [`arm`].
fn disarm(base: usize) -> usize {
  ARMED.with(|armed| armed.set(false));
  ALLOC_CNT.with(Cell::get) - base
}

/// Long statement text, deliberately beyond the inline string capacity.
const LONG_STMT: &str = "prepared_statement_name_longer_than_23";

/// Long SQL text so the prepared entry always owns a heap string.
const LONG_SQL: &str = "SELECT id, name, payload FROM catalog_items WHERE org = $1";

#[test]
fn steady_state_dispatch_and_encoding_do_not_allocate() {
  let oid_li = [Oid::new(23), Oid::new(25), Oid::new(16)];

  // Warm the prepared table with the same long key the client re-parses.
  let mut prep = PrepTable::default();
  prep_upsert(&mut prep, LONG_STMT, LONG_SQL, &oid_li);
  assert_eq!(prep.len(), 1);

  // Warm the encoder over the row shapes exercised by `Execute`.
  let field_li = [
    FieldDescription::new("id", SqlType::Int4, FormatCode::Binary),
    FieldDescription::new("name", SqlType::Text, FormatCode::Text),
  ];
  let row_li: [Option<&[u8]>; 2] = [Some(&b"\0\0\0\x07"[..]), Some(&b"alice"[..])];
  let row: DataRowFieldList<'_> = Cow::Borrowed(&row_li);
  let mut wire = Vec::with_capacity(256);
  for _ in 0..4 {
    wire.clear();
    BeMessage::RowDescription(Cow::Borrowed(&field_li))
      .encode(&mut wire)
      .expect("row description");
    BeMessage::DataRow(Cow::Borrowed(row.as_ref()))
      .encode(&mut wire)
      .expect("data row");
  }

  let base = arm();
  for _ in 0..1_000 {
    prep_upsert(&mut prep, LONG_STMT, LONG_SQL, &oid_li);
    wire.clear();
    BeMessage::RowDescription(Cow::Borrowed(&field_li))
      .encode(&mut wire)
      .expect("row description");
    BeMessage::DataRow(Cow::Borrowed(row.as_ref()))
      .encode(&mut wire)
      .expect("data row");
  }
  let alloc_cnt = disarm(base);
  assert_eq!(
    alloc_cnt, 0,
    "steady-state dispatch and encoding allocated {alloc_cnt} times"
  );
}

/// Pauses allocation counting while a mock builds the batch it returns.
///
/// `SqlSessionSpi` hands result batches over by value, so a mock executor
/// necessarily allocates its own vectors; the gate measures everything the
/// server does around those batches, not the executor's result ownership.
struct AllocPause {
  /// Whether the counter was armed before the pause.
  armed: bool,
}

impl AllocPause {
  /// Silences the counter for the lifetime of the guard.
  fn new() -> Self {
    let armed = ARMED.with(Cell::get);
    if armed {
      ARMED.with(|cell| cell.set(false));
    }
    Self { armed }
  }
}

impl Drop for AllocPause {
  fn drop(&mut self) {
    if self.armed {
      ARMED.with(|cell| cell.set(true));
    }
  }
}

/// Executor of the active-session gate.
struct GateSession;

impl SqlSessionSpi for GateSession {
  fn txn_status(&self) -> TransactionStatus {
    TransactionStatus::Idle
  }

  fn can_dehydrate(&self) -> bool {
    true
  }

  fn is_terminated(&self) -> bool {
    false
  }

  async fn begin_simple_batch(
    &mut self,
    _timeout: TimeoutBudget,
    _abort: &AbortToken,
  ) -> PgResult<()> {
    Ok(())
  }

  async fn end_simple_batch(&mut self, _commit: bool) -> PgResult<()> {
    Ok(())
  }

  async fn sync(&mut self, _commit: bool) -> PgResult<()> {
    Ok(())
  }

  async fn execute_simple<'s>(
    &'s mut self,
    _sql: &str,
    _timeout: TimeoutBudget,
    _abort: &AbortToken,
  ) -> PgResult<Vec<ExecOutput<'s>>> {
    Ok(Vec::new())
  }

  async fn parse(
    &mut self,
    _name: &str,
    _sql: &str,
    _param_oid_li: &[Oid],
    _timeout: TimeoutBudget,
    _abort: &AbortToken,
  ) -> PgResult<()> {
    Ok(())
  }

  async fn bind(&mut self, _req: BindReq<'_>) -> PgResult<()> {
    Ok(())
  }

  async fn describe_stmt<'s>(&'s self, _stmt: &str) -> PgResult<StmtDescription<'s>> {
    Ok(StmtDescription {
      param_oid_li: Vec::new(),
      field_li: Vec::new(),
    })
  }

  async fn describe_portal<'s>(&'s self, _portal: &str) -> PgResult<Vec<FieldDescription<'s>>> {
    let _pause = AllocPause::new();
    Ok(vec![FieldDescription::new(
      "id",
      SqlType::Int4,
      FormatCode::Binary,
    )])
  }

  async fn execute_portal<'s>(
    &'s mut self,
    _portal: &str,
    _max_row: u32,
    _timeout: TimeoutBudget,
    _abort: &AbortToken,
  ) -> PgResult<ExecOutput<'s>> {
    let _pause = AllocPause::new();
    Ok(ExecOutput::RowSet(RowBatch {
      col_li: vec![FieldDescription::new(
        "id",
        SqlType::Int4,
        FormatCode::Binary,
      )],
      row_li: vec![Cow::Owned(vec![Some(&b"\0\0\0\x07"[..])])],
      cmd_tag: "SELECT 1".into(),
      suspended: false,
    }))
  }

  async fn close_stmt(&mut self, _stmt: &str) -> PgResult<()> {
    Ok(())
  }

  async fn close_portal(&mut self, _portal: &str) -> PgResult<()> {
    Ok(())
  }

  async fn set_guc(&mut self, _key: &str, _val: &str) -> PgResult<()> {
    Ok(())
  }

  fn get_guc(&self, _key: &str) -> Option<Cow<'_, str>> {
    None
  }

  fn timeout_cfg(&self) -> TimeoutCfg {
    TimeoutCfg::default()
  }

  async fn abort_and_rollback(&mut self) -> PgResult<()> {
    Ok(())
  }

  fn guc_delta(&self) -> GucDelta {
    GucDelta::default()
  }

  async fn restore_guc_delta(&mut self, _delta: &GucDelta) -> PgResult<()> {
    Ok(())
  }

  async fn next_copy_out(
    &mut self,
    _timeout: TimeoutBudget,
    _abort: &AbortToken,
  ) -> PgResult<CopyOutStep> {
    Ok(CopyOutStep::Done(String::from("COPY 0")))
  }

  async fn copy_in_data(
    &mut self,
    _data: &[u8],
    _timeout: TimeoutBudget,
    _abort: &AbortToken,
  ) -> PgResult<()> {
    Ok(())
  }

  async fn copy_in_finish(
    &mut self,
    _timeout: TimeoutBudget,
    _abort: &AbortToken,
  ) -> PgResult<u64> {
    Ok(0)
  }

  async fn copy_in_abort(&mut self) -> PgResult<()> {
    Ok(())
  }

  async fn wait_notification(&mut self, abort: &AbortToken) {
    abort.aborted().await;
  }

  async fn mark_failed(&mut self) -> PgResult<()> {
    Ok(())
  }

  fn take_notification_li(&mut self) -> Vec<NotificationItem> {
    Vec::new()
  }

  fn has_listen(&self) -> bool {
    false
  }

  fn set_backend_pid(&mut self, _pid: u32) {}
}

/// Statement name shared by the warm-up and the measured pipeline.
const GATE_STMT: &str = "gate_stmt";
/// Portal name shared by the warm-up and the measured pipeline.
const GATE_PORTAL: &str = "gate_portal";
/// SQL text prepared once and re-parsed in steady state.
const GATE_SQL: &str = "SELECT id FROM gate_table";

/// Dispatches one extended-query pipeline through the session state machine.
async fn gate_dispatch(
  session: &mut ActiveSession<GateSession, support::repl::MockRepl>,
  frame_li: &[(u8, Vec<u8>)],
) {
  for (tag, body) in frame_li {
    assert!(!session.dispatch_frame(*tag, body).await.expect("dispatch"));
  }
}

/// Encodes the extended-query pipeline as `(tag, body)` pairs without the
/// leading tag and length fields.
fn gate_frame_li() -> Vec<(u8, Vec<u8>)> {
  let raw_li = [
    support::wire::fe(&FeMessage::Parse(
      ParseMessage {
        statement: GATE_STMT,
        query: GATE_SQL,
        param_oid_li: Vec::new().into(),
      }
      .into(),
    )),
    support::wire::fe(&FeMessage::Bind(
      BindMessage {
        portal: GATE_PORTAL,
        statement: GATE_STMT,
        param_format_li: Vec::new().into(),
        param_li: Vec::new().into(),
        result_format_li: Vec::new().into(),
      }
      .into(),
    )),
    support::wire::fe(&FeMessage::Describe(DescribeMessage {
      target: StatementOrPortal::Portal,
      name: GATE_PORTAL,
    })),
    support::wire::fe(&FeMessage::Execute(ExecuteMessage {
      portal: GATE_PORTAL,
      max_row: 0,
    })),
    support::wire::fe(&FeMessage::Sync),
  ];
  raw_li
    .into_iter()
    .map(|raw| (raw[0], raw[5..].to_vec()))
    .collect()
}

#[hio::test]
async fn active_session_extended_query_is_zero_alloc() -> io::Result<()> {
  let listener = support::harness::bind(&support::harness::cfg(false), None)?;
  let addr = listener.tcp_addr().map_err(io::Error::other)?;
  let mut client = support::client::Client::dial(addr).await?;
  client
    .startup(
      &[("user", support::USER)],
      u32::try_from(PROTOCOL_VERSION_3).expect("protocol version"),
    )
    .await?;
  let Incoming::Conn(conn) = listener.accept().await.map_err(io::Error::other)? else {
    panic!("expected a startup connection");
  };
  let mut conn = *conn;
  {
    let _startup = conn.read_startup().await.map_err(io::Error::other)?;
  }

  let auth = support::auth::MockAuth::new();
  let abort = AbortSource::new();
  let token = abort.token();
  let lookup = auth
    .resolve_auth(
      &EngineLoginReq {
        engine_id: EngineId::PG,
        principal_name: support::USER,
        database_name: support::DATABASE,
        tenant_hint: Some(support::ORG),
        sni_host: None,
        is_tls: false,
        default_tenant: None,
      },
      None,
      &token,
    )
    .await
    .expect("login metadata");
  let session_auth = lookup.identity;
  let mut session = ActiveSession::<GateSession, support::repl::MockRepl>::for_gate(
    conn,
    session_auth,
    GateSession,
  )
  .expect("active session");
  let frame_li = gate_frame_li();

  // Warm the session scratch, the prepared table and the channel write buffer.
  for _ in 0..4 {
    gate_dispatch(&mut session, &frame_li).await;
    session.flush().await.expect("warm flush");
  }
  for _ in 0..4 {
    let mut frame = client.frame().await?;
    while frame.tag() != b'Z' {
      frame = client.frame().await?;
    }
  }

  let mut alloc_cnt = 0;
  for _ in 0..8 {
    let base = arm();
    gate_dispatch(&mut session, &frame_li).await;
    alloc_cnt += disarm(base);
    session.flush().await.expect("flush");
  }
  assert_eq!(
    alloc_cnt, 0,
    "steady-state extended query allocated {alloc_cnt} times"
  );

  let expected = *b"12TDCZ";
  for _ in 0..8 {
    for tag in expected {
      let frame = client.frame().await?;
      assert_eq!(frame.tag(), tag, "unexpected extended-query response");
    }
  }
  Ok(())
}

/// Builds an extended-query pipeline carrying parameterized `Parse` and `Bind`
/// frames with up to eight parameters (inline `SmallVec` fast path).
fn gate_param_frame_li() -> Vec<(u8, Vec<u8>)> {
  let oid_li = vec![
    Oid::new(23),
    Oid::new(20),
    Oid::new(25),
    Oid::new(16),
    Oid::new(17),
    Oid::new(701),
    Oid::new(2950),
    Oid::new(1114),
  ];
  let float_bytes = 1.5_f64.to_be_bytes();
  let param_li: Vec<Option<&[u8]>> = vec![
    Some(&b"\0\0\0\x01"[..]),
    Some(&b"\0\0\0\0\0\0\0\x02"[..]),
    Some(b"alice"),
    None,
    Some(b"\xde\xad\xbe\xef"),
    Some(&float_bytes[..]),
    None,
    Some(&b"\0\0\0\0\0\0\0\x09"[..]),
  ];
  let raw_li = [
    support::wire::fe(&FeMessage::Parse(
      ParseMessage {
        statement: GATE_STMT,
        query: GATE_SQL,
        param_oid_li: oid_li.into(),
      }
      .into(),
    )),
    support::wire::fe(&FeMessage::Bind(
      BindMessage {
        portal: GATE_PORTAL,
        statement: GATE_STMT,
        param_format_li: vec![FormatCode::Binary, FormatCode::Text].into(),
        param_li: param_li.into(),
        result_format_li: vec![FormatCode::Binary].into(),
      }
      .into(),
    )),
    support::wire::fe(&FeMessage::Describe(DescribeMessage {
      target: StatementOrPortal::Portal,
      name: GATE_PORTAL,
    })),
    support::wire::fe(&FeMessage::Execute(ExecuteMessage {
      portal: GATE_PORTAL,
      max_row: 0,
    })),
    support::wire::fe(&FeMessage::Sync),
  ];
  raw_li
    .into_iter()
    .map(|raw| (raw[0], raw[5..].to_vec()))
    .collect()
}

#[test]
fn steady_state_proto_into_decoders_do_not_allocate() {
  let frame_li = gate_param_frame_li();
  let parse_body = &frame_li[0].1;
  let bind_body = &frame_li[1].1;

  // Exercise both 1..=8 inline paths and >8 heap-reused paths after warm-up.
  let wide_oids = (1..=12).map(Oid::new).collect::<Vec<_>>();
  let wide_parse_raw = support::wire::fe(&FeMessage::Parse(
    ParseMessage {
      statement: GATE_STMT,
      query: GATE_SQL,
      param_oid_li: wide_oids.into(),
    }
    .into(),
  ));
  let wide_vals: Vec<Option<&[u8]>> = vec![Some(b"x"); 12];
  let wide_bind_raw = support::wire::fe(&FeMessage::Bind(
    BindMessage {
      portal: GATE_PORTAL,
      statement: GATE_STMT,
      param_format_li: vec![FormatCode::Binary; 4].into(),
      param_li: wide_vals.into(),
      result_format_li: vec![FormatCode::Text; 3].into(),
    }
    .into(),
  ));

  let mut parse = ParseMessage::default();
  let mut bind = BindMessage::default();
  let mut inline_parse = ParseMessage::default();
  let mut inline_bind = BindMessage::default();
  decode_parse_into(&mut parse, &wide_parse_raw[5..]).unwrap();
  decode_bind_into(&mut bind, &wide_bind_raw[5..]).unwrap();

  let base = arm();
  for _ in 0..500 {
    decode_parse_into(&mut inline_parse, parse_body).unwrap();
    decode_bind_into(&mut inline_bind, bind_body).unwrap();
    decode_parse_into(&mut parse, &wide_parse_raw[5..]).unwrap();
    decode_bind_into(&mut bind, &wide_bind_raw[5..]).unwrap();
  }
  let alloc_cnt = disarm(base);
  assert_eq!(
    alloc_cnt, 0,
    "borrowed Parse/Bind into decoders allocated {alloc_cnt} times"
  );
}

#[hio::test]
async fn active_session_parameterized_extended_query_is_zero_alloc() -> io::Result<()> {
  let listener = support::harness::bind(&support::harness::cfg(false), None)?;
  let addr = listener.tcp_addr().map_err(io::Error::other)?;
  let mut client = support::client::Client::dial(addr).await?;
  client
    .startup(
      &[("user", support::USER)],
      u32::try_from(PROTOCOL_VERSION_3).expect("protocol version"),
    )
    .await?;
  let Incoming::Conn(conn) = listener.accept().await.map_err(io::Error::other)? else {
    panic!("expected a startup connection");
  };
  let mut conn = *conn;
  {
    let _startup = conn.read_startup().await.map_err(io::Error::other)?;
  }

  let auth = support::auth::MockAuth::new();
  let abort = AbortSource::new();
  let token = abort.token();
  let lookup = auth
    .resolve_auth(
      &EngineLoginReq {
        engine_id: EngineId::PG,
        principal_name: support::USER,
        database_name: support::DATABASE,
        tenant_hint: Some(support::ORG),
        sni_host: None,
        is_tls: false,
        default_tenant: None,
      },
      None,
      &token,
    )
    .await
    .expect("login metadata");
  let session_auth = lookup.identity;
  let mut session = ActiveSession::<GateSession, support::repl::MockRepl>::for_gate(
    conn,
    session_auth,
    GateSession,
  )
  .expect("active session");
  let frame_li = gate_param_frame_li();

  for _ in 0..4 {
    gate_dispatch(&mut session, &frame_li).await;
    session.flush().await.expect("warm flush");
  }
  for _ in 0..4 {
    let mut frame = client.frame().await?;
    while frame.tag() != b'Z' {
      frame = client.frame().await?;
    }
  }

  let mut alloc_cnt = 0;
  for _ in 0..8 {
    let base = arm();
    gate_dispatch(&mut session, &frame_li).await;
    alloc_cnt += disarm(base);
    session.flush().await.expect("flush");
  }
  assert_eq!(
    alloc_cnt, 0,
    "steady-state parameterized extended query allocated {alloc_cnt} times"
  );

  let expected = *b"12TDCZ";
  for _ in 0..8 {
    for tag in expected {
      let frame = client.frame().await?;
      assert_eq!(frame.tag(), tag, "unexpected extended-query response");
    }
  }
  Ok(())
}

/// Parked protocol state of the inline mock.
struct InlineIdle;

impl IdleSessionSpi for InlineIdle {
  fn idle_timeout_ms(&self) -> u64 {
    0
  }

  fn dehydrate_overlay(&mut self) -> Option<DehydratedOverlay> {
    None
  }

  fn rehydrate_overlay(&mut self, _payload: &[u8]) -> NetResult<()> {
    Ok(())
  }
}

/// Active connection of the inline mock.
struct InlineConn {
  /// Plain transport.
  io: TcpStream,
  /// Bytes carried over from a failed inline attempt.
  prefix: Vec<u8>,
}

/// Hook that ignores every lifecycle event.
struct NoopHook;

impl<H: ProtocolServerSpi> CoreHook<H> for NoopHook {
  fn conn_started(&self, _id: u64, _conn: &mut H::Conn) {}
  async fn conn_closed(&self, _id: u64) {}
}

/// Mock handler that records the inline transmit scratch buffer.
struct InlineHandler {
  /// Address of the scratch buffer at handler entry.
  ptr_li: Rc<RefCell<Vec<usize>>>,
  /// Capacity of the scratch buffer at handler entry.
  cap_li: Rc<RefCell<Vec<usize>>>,
}

impl ProtocolServerSpi for InlineHandler {
  type TcpStream = NetTcpStream;
  type UdsStream = NetUdsStream;
  type Conn = InlineConn;
  type Session = InlineIdle;
  type UserTls = ();

  async fn handshake(
    &self,
    raw: RawConn<Self::TcpStream, Self::UdsStream>,
    _abort: AbortToken,
  ) -> Result<HandshakeOutcome<Self::Conn>, NetErr> {
    match raw {
      RawConn::Tcp(io, _peer) => Ok(HandshakeOutcome::Conn(InlineConn {
        io: io.into_inner(),
        prefix: Vec::new(),
      })),
      RawConn::Uds(_) => Err(NetErr::Protocol("inline mock accepts TCP only".into())),
    }
  }

  async fn run_active(
    &self,
    mut conn: Self::Conn,
    abort: AbortToken,
    idle_park_delay: Duration,
  ) -> SpiRunOutcome<Self> {
    let mut got = conn.prefix;
    while got.is_empty() {
      let (res, buf) = conn.io.read(vec![0_u8; 1]).await;
      if !matches!(res, Ok(1)) {
        return RunOutcome::Closed;
      }
      got.push(buf[0]);
    }
    if conn.io.write_all(got[..1].to_vec()).await.0.is_err() {
      return RunOutcome::Closed;
    }
    if !idle_park_delay.is_zero() {
      let _ = select(sleep(idle_park_delay), abort.aborted()).await;
    }
    if abort.is_aborted() {
      return RunOutcome::Closed;
    }
    RunOutcome::Idle(Box::new(IdleParkReq {
      io: NetTcpStream::new(conn.io),
      tls: IdleTls::Plain,
      abort,
      session: InlineIdle,
      idle_timeout_ms: 0,
      deep_delay_ms: 0,
      tenant_id: None,
      deadline_ms: None,
    }))
  }

  async fn resume(
    &self,
    idle: SpiResumedConn<Self>,
    _abort: AbortToken,
  ) -> Result<Self::Conn, NetErr> {
    Ok(InlineConn {
      io: idle.io.into_inner(),
      prefix: idle.rx_prefix,
    })
  }

  fn try_inline_idle(
    &self,
    _slot: &mut Self::Session,
    rx_buf: &[u8],
    tx_buf: &mut Vec<u8>,
  ) -> InlineOutcome {
    self.ptr_li.borrow_mut().push(tx_buf.as_ptr() as usize);
    self.cap_li.borrow_mut().push(tx_buf.capacity());
    if rx_buf.first() == Some(&b'I') {
      tx_buf.extend_from_slice(b"inline");
      InlineOutcome::Handled { consumed: 1 }
    } else {
      InlineOutcome::Unpark
    }
  }
}

#[hio::test]
async fn core_server_inline_reuses_the_transmit_scratch() -> io::Result<()> {
  let listener = NetListener::bind_tcp(
    current_net_core(),
    (Ipv4Addr::LOCALHOST, 0),
    ListenerCfg::default(),
  )
  .map_err(io::Error::other)?;
  let addr = listener.tcp_addr().map_err(io::Error::other)?;
  let stop = Shutdown::new();
  let ptr_li = Rc::new(RefCell::new(Vec::new()));
  let cap_li = Rc::new(RefCell::new(Vec::new()));
  let handler = InlineHandler {
    ptr_li: Rc::clone(&ptr_li),
    cap_li: Rc::clone(&cap_li),
  };
  let cfg = CoreCfg {
    idle_park_delay: Duration::ZERO,
    idle_sweep: Duration::from_millis(10),
    deep_idle: Duration::from_secs(30),
    idle_batch: 16,
    shutdown_grace: Duration::ZERO,
  };
  let server =
    CoreServer::build(listener, handler, NoopHook, cfg, stop.clone()).map_err(io::Error::other)?;
  let stat = server.stat();
  let server_task = async move { server.run().await.map_err(io::Error::other) };
  let client_stop = stop.clone();
  let client_task = async move {
    let mut io = TcpStream::connect(current_net_core(), addr).await?;
    io.write_all(b"a".to_vec()).await.0?;
    let (res, echo) = io.read(vec![0_u8; 1]).await;
    res?;
    assert_eq!(&echo[..1], b"a");
    let mut parked = 0;
    while stat.idle() != 1 && parked < 400 {
      sleep(Duration::from_millis(5)).await;
      parked += 1;
    }
    assert_eq!(stat.idle(), 1, "the connection must park");
    for _ in 0..3 {
      io.write_all(b"I".to_vec()).await.0?;
      let (res, buf) = io.read(vec![0_u8; 6]).await;
      res?;
      assert_eq!(&buf[..6], b"inline");
    }
    let ptr_li = ptr_li.borrow();
    let cap_li = cap_li.borrow();
    assert!(
      ptr_li.len() >= 3,
      "every inline request reached the handler"
    );
    let last_ptr = ptr_li[ptr_li.len() - 1];
    let last_cap = cap_li[cap_li.len() - 1];
    assert_ne!(last_ptr, 0, "the scratch buffer owns an allocation");
    assert!(
      last_cap >= b"inline".len(),
      "the scratch capacity is reused"
    );
    assert!(
      ptr_li[1..].iter().all(|ptr| *ptr == last_ptr),
      "the transmit scratch buffer must be reused"
    );
    assert!(
      cap_li[1..].iter().all(|cap| *cap == last_cap),
      "the transmit scratch capacity must not change"
    );
    client_stop.trigger();
    Ok::<(), io::Error>(())
  };
  timeout(Duration::from_secs(20), try_join(server_task, client_task))
    .await
    .map_err(|_| io::Error::other("inline server did not stop"))??;
  Ok(())
}
