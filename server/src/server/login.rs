//! Login negotiation and idle-connection rehydration.

use core::{
  future::Future,
  pin::Pin,
  task::{Context, Poll},
};

use anydb_pg_net::StreamCfg;
use anydb_pg_proto::ProtocolVersion;
use anydb_sql_dialect::{PgDialect, SessionVarStore};
use anydb_spi_tenant::{EngineLoginReq, Error as TenantErr};
use anydb_spi_type::{DeadlineMs, EngineId};
use hio::current_net_core;
use hio_sync::AbortFut;
use ihash::HashSet;

use super::*;
use crate::{guc, session::seed::pinned};

/// Owned startup facts that outlive the packet borrow.
struct LoginFacts {
  proto_ver: u32,
  negotiate_ver: Option<ProtocolVersion>,
  unrecognized_opt_li: Vec<String>,
  param_li: Vec<(String, String)>,
  opt_guc_li: Vec<(String, String)>,
  session_replication_role: Option<String>,
  user: String,
  database: String,
  org_hint: Option<String>,
  replication: bool,
  application_name: Option<String>,
}

impl LoginFacts {
  fn from_req(req: &StartupReq<'_>, user: &str) -> Self {
    Self {
      proto_ver: req.proto_ver,
      negotiate_ver: req.negotiate_version(),
      unrecognized_opt_li: req
        .unrecognized_option_li
        .iter()
        .map(|name| (*name).to_owned())
        .collect(),
      param_li: req
        .param
        .iter()
        .map(|(name, value)| (name.to_owned(), value.to_owned()))
        .collect(),
      opt_guc_li: req
        .opt
        .guc_li
        .iter()
        .map(|(name, value)| ((*name).to_owned(), (*value).to_owned()))
        .collect(),
      session_replication_role: req.opt.session_replication_role.map(str::to_owned),
      user: user.to_owned(),
      database: req.database().to_owned(),
      org_hint: req.org_hint().map(str::to_owned),
      replication: req.replication(),
      application_name: req.param.get("application_name").map(str::to_owned),
    }
  }

  fn login_req<'a>(
    &'a self,
    default_tenant: Option<&'a str>,
    sni_host: Option<&'a str>,
    is_tls: bool,
  ) -> EngineLoginReq<'a> {
    EngineLoginReq {
      engine_id: EngineId::PG,
      principal_name: &self.user,
      database_name: &self.database,
      tenant_hint: self.org_hint.as_deref(),
      sni_host,
      is_tls,
      default_tenant,
    }
  }
}

impl<S, R, A, H> Server<S, R, A, H>
where
  S: SqlSessionSpi + 'static,
  R: ReplHandlerSpi + 'static,
  A: EngineAuthSpi<Lookup = AuthLookup> + 'static,
  H: ClusterHookSpi + 'static,
{
  /// Authenticates one negotiated connection and builds its active session.
  pub(super) async fn login_session<O>(
    &self,
    mut conn: Conn,
    sni_host: Option<&str>,
    abort: &AbortToken,
    open: &O,
  ) -> Result<Option<SessionSeed<S, R>>>
  where
    O: SessionOpenSpi<Session = S, Repl = R>,
  {
    let deadline = Instant::now() + self.cfg.startup_timeout;
    let is_tls = conn.stream.io().is_tls();
    // Parse while the startup packet still borrows the read buffer, then copy
    // only the handful of owned facts the rest of login needs. Releasing the
    // borrow lets the connection answer a rejection without cloning the whole
    // packet body first.
    let facts = {
      let rem = deadline.saturating_duration_since(Instant::now());
      let packet = match timeout(rem, race_cancel(abort, conn.read_startup())).await {
        Ok(Startup::Done(res)) => res?,
        Ok(Startup::Cancelled) => return Ok(None),
        Err(_) => {
          reject(&mut conn, &startup_timeout_diag()).await?;
          return Ok(None);
        }
      };
      match StartupReq::parse(packet.code, packet.body) {
        Ok(req) => match req.user() {
          Ok(user) => LoginFacts::from_req(&req, user),
          Err(err) => {
            reject(&mut conn, &err.diag()).await?;
            return Ok(None);
          }
        },
        Err(err) => {
          let diag = err.diag();
          reject(&mut conn, &diag).await?;
          return Ok(None);
        }
      }
    };
    if let Some(version) = facts.negotiate_ver {
      let unrecognized_option_li: Vec<&str> = facts
        .unrecognized_opt_li
        .iter()
        .map(String::as_str)
        .collect();
      encode::send_be(
        &mut conn,
        &BeMessage::NegotiateProtocolVersion {
          version,
          unrecognized_option_li: Cow::Borrowed(unrecognized_option_li.as_slice()),
        },
      )?;
      conn.flush().await?;
    }

    if self.cfg.requires_tls() && !is_tls {
      let diag = PgDiag::new(
        SQLSTATE_INVALID_AUTHORIZATION_SPECIFICATION,
        "TLS connection required",
      );
      reject(&mut conn, &diag).await?;
      return Ok(None);
    }

    let default_org = self.cfg.default_org.as_deref();
    let login_req = facts.login_req(default_org, sni_host, is_tls);
    let rem = deadline.saturating_duration_since(Instant::now());
    let startup_deadline = Some(DeadlineMs::new(
      anydb_base::now_ms().saturating_add(u64::try_from(rem.as_millis()).unwrap_or(u64::MAX)),
    ));
    let lookup = match timeout(
      rem,
      race_cancel(
        abort,
        pinned(|| self.auth.resolve_auth(&login_req, startup_deadline, abort)),
      ),
    )
    .await
    {
      Ok(Startup::Done(Ok(lookup))) => lookup,
      Ok(Startup::Done(Err(err))) => {
        reject(&mut conn, &auth_error_diag(err)).await?;
        return Ok(None);
      }
      Ok(Startup::Cancelled) => return Ok(None),
      Err(_) => {
        reject(&mut conn, &startup_timeout_diag()).await?;
        return Ok(None);
      }
    };
    if lookup.identity.require_tls && !is_tls {
      let diag = PgDiag::new(
        SQLSTATE_INVALID_AUTHORIZATION_SPECIFICATION,
        "org requires TLS",
      );
      reject(&mut conn, &diag).await?;
      return Ok(None);
    }
    // Expired roles are rejected by the unified auth layer against the
    // cluster TSO clock; a missing verifier is reported like a wrong password.
    let Some(verifier) = lookup.scram_verifier() else {
      reject(&mut conn, &auth::auth_failure(facts.user.as_str())).await?;
      return Ok(None);
    };
    // Authentication finishes before the admission slot is taken, so an
    // unauthenticated peer can never exhaust the org connection quota.
    let rem = deadline.saturating_duration_since(Instant::now());
    match timeout(
      rem,
      race_cancel(abort, auth::scram_handshake(&mut conn, verifier)),
    )
    .await
    {
      Ok(Startup::Done(Ok(()))) => {}
      Ok(Startup::Done(Err(_))) => {
        reject(&mut conn, &auth::auth_failure(facts.user.as_str())).await?;
        return Ok(None);
      }
      Ok(Startup::Cancelled) => return Ok(None),
      Err(_) => {
        reject(&mut conn, &startup_timeout_diag()).await?;
        return Ok(None);
      }
    }

    // The lease acquisition owns its own deadline and cancellation protocol:
    // wrapping it in an outer `timeout` would drop an in-flight acquisition
    // after it already reserved a slot, leaking one quota per cancelled login.
    let guard = match pinned(|| {
      self
        .auth
        .acquire_conn_lease(&lookup, startup_deadline, abort)
    })
    .await
    {
      Ok(guard) => guard,
      Err(err) => {
        if abort.is_aborted() {
          return Ok(None);
        }
        reject(&mut conn, &lease_error_diag(err)).await?;
        return Ok(None);
      }
    };
    if abort.is_aborted() {
      self.release_guard(guard).await;
      return Ok(None);
    }

    // One reference-counted identity travels from login to dehydration, so a
    // parked connection never rebuilds or deep-clones its facts. The per-core
    // identity table shares equal logins, so a million connections of one
    // org keep one copy instead of one deep clone each.
    let session_auth = self.identities.intern_ref(&lookup.identity);
    let session_bypass_rls = lookup.bypass_rls;
    let guard_map = Rc::clone(&self.guard_map);
    let idle_group = self.idle_group.clone();
    let registry = self.registry.clone();
    let Some(pid) = self.pid.borrow_mut().next(|candidate| {
      registry.contains(candidate)
        || guard_map.borrow().contains_key(&candidate)
        || idle_group.contains_pid(candidate)
    }) else {
      self.release_guard(guard).await;
      reject(
        &mut conn,
        &PgDiag::new(SQLSTATE_TOO_MANY_CONNECTIONS, "too many connections"),
      )
      .await?;
      return Ok(None);
    };
    // A failed CSPRNG draw must release the reservation before the login is
    // refused; otherwise the quota slot leaks without an owner.
    let conn_epoch = match cancel::random_u64() {
      Ok(epoch) => epoch,
      Err(err) => {
        self.release_guard(guard).await;
        return Err(err);
      }
    };
    let (secret, token) = match register_active(&self.registry, pid, conn_epoch, facts.proto_ver) {
      Ok(pair) => pair,
      Err(err) => {
        self.release_guard(guard).await;
        return Err(err);
      }
    };

    let rem = deadline.saturating_duration_since(Instant::now());
    let mut session = match timeout(
      rem,
      race_cancel(
        abort,
        pinned(|| open.open_session(&session_auth, session_bypass_rls)),
      ),
    )
    .await
    {
      Ok(Startup::Done(Ok(session))) => session,
      Ok(Startup::Done(Err(diag))) => {
        self.registry.remove(pid);
        self.release_guard(guard).await;
        reject(&mut conn, &diag).await?;
        return Ok(None);
      }
      Ok(Startup::Cancelled) => {
        self.registry.remove(pid);
        self.release_guard(guard).await;
        return Ok(None);
      }
      Err(_) => {
        self.registry.remove(pid);
        self.release_guard(guard).await;
        reject(&mut conn, &startup_timeout_diag()).await?;
        return Ok(None);
      }
    };

    // Bind before yielding again. A later rebind would discard a revocation
    // received while processing startup parameters or writing the response.
    session.set_backend_pid(pid);

    // Forward every startup GUC the executor understands before the first
    // statement runs, including `options -c` assignments.
    let rem = deadline.saturating_duration_since(Instant::now());
    let forwarded = timeout(
      rem,
      race_cancel(abort, async {
        for (name, value) in &facts.param_li {
          // PostgreSQL accepts a built-in GUC or a dotted custom GUC directly
          // in the startup packet; everything else is ignored.
          if STARTUP_GUC_LI
            .iter()
            .any(|known| known.eq_ignore_ascii_case(name))
            || name.contains('.')
          {
            session.set_guc(name, value).await?;
          }
        }
        if let Some(role) = facts.session_replication_role.as_deref() {
          session.set_guc("session_replication_role", role).await?;
        }
        for (name, value) in &facts.opt_guc_li {
          session.set_guc(name, value).await?;
        }
        Ok::<(), Box<PgDiag>>(())
      }),
    )
    .await;
    match forwarded {
      Ok(Startup::Done(Ok(()))) => {}
      Ok(Startup::Done(Err(diag))) => {
        self.registry.remove(pid);
        self.release_guard(guard).await;
        reject(&mut conn, &diag).await?;
        return Ok(None);
      }
      Ok(Startup::Cancelled) => {
        self.registry.remove(pid);
        self.release_guard(guard).await;
        return Ok(None);
      }
      Err(_) => {
        self.registry.remove(pid);
        self.release_guard(guard).await;
        reject(&mut conn, &startup_timeout_diag()).await?;
        return Ok(None);
      }
    }

    // A replication connection is a privileged login, not just a GUC.
    if facts.replication && !session_auth.can_replicate && !session_auth.is_superuser {
      self.registry.remove(pid);
      self.release_guard(guard).await;
      reject(
        &mut conn,
        &PgDiag::new("42501", "permission denied for replication connection"),
      )
      .await?;
      return Ok(None);
    }
    let repl = if facts.replication {
      let rem = deadline.saturating_duration_since(Instant::now());
      match timeout(
        rem,
        race_cancel(abort, pinned(|| open.open_repl(&session_auth))),
      )
      .await
      {
        Ok(Startup::Done(Ok(repl))) => Some(repl),
        Ok(Startup::Done(Err(diag))) => {
          self.registry.remove(pid);
          self.release_guard(guard).await;
          reject(&mut conn, &diag).await?;
          return Ok(None);
        }
        Ok(Startup::Cancelled) => {
          self.registry.remove(pid);
          self.release_guard(guard).await;
          return Ok(None);
        }
        Err(_) => {
          self.registry.remove(pid);
          self.release_guard(guard).await;
          reject(&mut conn, &startup_timeout_diag()).await?;
          return Ok(None);
        }
      }
    } else {
      None
    };

    if session.is_terminated() {
      self.registry.remove(pid);
      self.release_guard(guard).await;
      return Ok(None);
    }
    // The client is only told the login succeeded after the session, its GUCs
    // and the replication handler are all live. The wire store starts from the
    // PostgreSQL 19 defaults and mirrors every value the startup packet set.
    let mut guc = guc::store_new(&session_auth);
    guc::sync_from_session(&mut guc, &session, &session_auth)?;
    if guc::parameter(&guc, "application_name").is_none_or(str::is_empty)
      && let Some(name) = facts.application_name.as_deref()
    {
      guc.set_session("application_name", name);
    }
    let rem = deadline.saturating_duration_since(Instant::now());
    match timeout(
      rem,
      race_cancel(
        abort,
        write_startup_done(&mut conn, &guc, pid, secret.as_bytes()),
      ),
    )
    .await
    {
      Ok(Startup::Done(Ok(()))) => {}
      Ok(Startup::Done(Err(err))) => {
        self.registry.remove(pid);
        self.release_guard(guard).await;
        return Err(err);
      }
      Ok(Startup::Cancelled) => {
        self.registry.remove(pid);
        self.release_guard(guard).await;
        return Ok(None);
      }
      Err(_) => {
        self.registry.remove(pid);
        self.release_guard(guard).await;
        return Err(Error::State("startup write timed out"));
      }
    }

    self.guard_map.borrow_mut().insert(pid, guard);
    let can_park = self.cfg.idle_park && !matches!(conn.stream.io(), IoStream::Uds(_));
    Ok(Some(SessionSeed {
      conn,
      auth: session_auth,
      bypass_rls: session_bypass_rls,
      session,
      repl,
      pid,
      conn_epoch,
      proto_ver: facts.proto_ver,
      cancel: ActiveCancel { secret, token },
      registry: self.registry.clone(),
      replication: facts.replication,
      deep_idle: self.cfg.deep_idle,
      idle_park: can_park,
      idle_park_delay: self.cfg.idle_park_delay,
      shutting_down: Rc::clone(&self.shutting_down),
      resumed: false,
      guc,
      prep: PrepTable::default(),
      pending_parse: HashSet::default(),
      driver_abort: AbortSource::new().token(),
    }))
  }

  /// Reopens the executor of one rehydrated idle connection.
  ///
  /// Every reopen step races the driver `abort` and the token carried by the
  /// parked session, so a shutdown that lands mid-resume releases the backend
  /// pid lease instead of leaving a quota slot behind.
  pub(super) async fn resume_session<O>(
    &self,
    resumed: NetResumedConn<PgIdleSession>,
    abort: AbortToken,
    open: &O,
    stream: StreamCfg,
  ) -> Result<SessionSeed<S, R>>
  where
    O: SessionOpenSpi<Session = S, Repl = R>,
  {
    let NetResumedConn {
      io,
      tls,
      abort: idle_abort,
      rx_prefix,
      session,
      ..
    } = resumed;
    let PgIdleSession {
      pid,
      conn_epoch,
      proto_ver,
      replication,
      secret,
      auth: session_auth,
      bypass_rls,
      pending,
      peer,
      idle_timeout_ms: _,
      admitted,
    } = session;
    let (guc, prep) = pending.map_or((None, None), |pending| (pending.guc, pending.prep));
    // The parked transport keeps its exact TLS identity: a kTLS socket stays
    // kTLS, and a userspace-TLS connection keeps its handshake state, so no
    // ciphertext ever reaches the plaintext frame buffer.
    let mut conn = Conn::from_idle_prefixed(
      peer,
      IdleState {
        io,
        tls,
        cfg: stream,
        pool: current_net_core().shared_pool(),
      },
      &rx_prefix,
    );
    if abort.is_aborted() || idle_abort.is_aborted() {
      return Err(self.cancel_resume(pid, &mut conn).await);
    }
    // Register the cancel key before the first await so a terminate that lands
    // during the executor reopen still reaches this session.
    let token = cancel::reregister(&self.registry, pid, conn_epoch, proto_ver, secret);
    let opened = race_cancel_pair(
      &abort,
      &token,
      pinned(|| open.open_session(&session_auth, bypass_rls)),
    )
    .await;
    let mut exec = match opened {
      Startup::Done(Ok(exec)) => exec,
      Startup::Done(Err(diag)) => {
        self.release_pid(pid).await;
        reject(&mut conn, &diag).await?;
        return Err(Error::Login("idle session could not reopen"));
      }
      Startup::Cancelled => return Err(self.cancel_resume(pid, &mut conn).await),
    };
    if let Some(delta) = guc.as_deref() {
      match race_cancel_pair(&abort, &token, pinned(|| exec.restore_guc_delta(delta))).await {
        Startup::Done(Ok(())) => {}
        Startup::Done(Err(diag)) => {
          self.release_pid(pid).await;
          reject(&mut conn, &diag).await?;
          return Err(Error::Login("idle session could not restore GUCs"));
        }
        Startup::Cancelled => return Err(self.cancel_resume(pid, &mut conn).await),
      }
    }
    // Restored statements are re-parsed lazily, the first time a `Bind`,
    // `Describe` or `Execute` names one, so resuming a session never walks the
    // whole prepared table.
    let prep = prep.map(|table| *table).unwrap_or_default();
    let pending_parse = prep.keys().cloned().collect();
    let repl = if replication {
      let opened = race_cancel_pair(&abort, &token, pinned(|| open.open_repl(&session_auth))).await;
      match opened {
        Startup::Done(Ok(repl)) => Some(repl),
        Startup::Done(Err(diag)) => {
          self.release_pid(pid).await;
          reject(&mut conn, &diag).await?;
          return Err(Error::Login("replication handler could not reopen"));
        }
        Startup::Cancelled => return Err(self.cancel_resume(pid, &mut conn).await),
      }
    } else {
      None
    };
    let guc = guc::store_from_session(&session_auth, &exec)?;
    if abort.is_aborted() || token.is_aborted() || idle_abort.is_aborted() {
      return Err(self.cancel_resume(pid, &mut conn).await);
    }
    exec.restore_admission(admitted);
    exec.set_backend_pid(pid);
    Ok(SessionSeed {
      conn,
      auth: session_auth,
      bypass_rls,
      session: exec,
      repl,
      pid,
      conn_epoch,
      proto_ver,
      cancel: ActiveCancel { secret, token },
      registry: self.registry.clone(),
      replication,
      deep_idle: self.cfg.deep_idle,
      idle_park: self.cfg.idle_park,
      idle_park_delay: self.cfg.idle_park_delay,
      shutting_down: Rc::clone(&self.shutting_down),
      resumed: true,
      guc,
      prep,
      pending_parse,
      driver_abort: AbortSource::new().token(),
    })
  }

  /// Releases one resume cancelled before it produced a runnable session.
  ///
  /// The backend pid lease is returned before the transport reports the
  /// cancellation, so a shutdown storm of resumed connections cannot exhaust
  /// the org quota.
  async fn cancel_resume(&self, pid: u32, conn: &mut Conn) -> Error {
    // Only an administrator terminate or a shutdown aborts a parked source, so
    // the connection reports the PostgreSQL admin-shutdown diagnostic instead
    // of a query-cancel one before it closes.
    let diag = PgDiag::new(SQLSTATE_ADMIN_SHUTDOWN, ADMIN_SHUTDOWN_MSG);
    if let Err(err) = encode::send_error(conn, &diag) {
      log::debug!("anydb_pg_server: cancelled resume diagnostic failed: {err:?}");
    }
    let _ = conn.flush().await;
    let _ = conn.shutdown().await;
    self.release_pid(pid).await;
    Error::State("idle connection cancelled")
  }
}

/// Outcome of racing one startup step against shutdown cancellation.
enum Startup<T> {
  /// The step completed with its own result.
  Done(T),
  /// The driver shutdown token fired before the step completed.
  Cancelled,
}

/// Single-copy future returned by [`race_cancel`] and [`race_cancel_pair`].
struct RaceCancelFut<'a, F> {
  fut: F,
  driver: Option<AbortFut<'a>>,
  parked: Option<AbortFut<'a>>,
  cancelled: bool,
}

impl<T, F> Future for RaceCancelFut<'_, F>
where
  F: Future<Output = T>,
{
  type Output = Startup<T>;

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    // SAFETY: Structural pin projection; `fut`, `driver`, and `parked` are
    // never moved out or overwritten while pinned.
    let me = unsafe { self.get_unchecked_mut() };
    if me.cancelled {
      return Poll::Ready(Startup::Cancelled);
    }
    if let Some(driver) = me.driver.as_mut() {
      // SAFETY: `driver` stays pinned inside `me.driver` and is never replaced after creation.
      if unsafe { Pin::new_unchecked(driver) }.poll(cx).is_ready() {
        return Poll::Ready(Startup::Cancelled);
      }
    }
    if let Some(parked) = me.parked.as_mut() {
      // SAFETY: `parked` stays pinned inside `me.parked` and is never replaced after creation.
      if unsafe { Pin::new_unchecked(parked) }.poll(cx).is_ready() {
        return Poll::Ready(Startup::Cancelled);
      }
    }
    // SAFETY: `me.fut` stays pinned for the lifetime of `self`.
    match unsafe { Pin::new_unchecked(&mut me.fut) }.poll(cx) {
      Poll::Ready(out) => Poll::Ready(Startup::Done(out)),
      Poll::Pending => Poll::Pending,
    }
  }
}

/// Races one startup step against the driver shutdown token.
fn race_cancel<'a, T, F>(
  abort: &'a AbortToken,
  fut: F,
) -> impl Future<Output = Startup<T>> + use<'a, T, F>
where
  F: Future<Output = T>,
{
  let cancelled = abort.is_aborted();
  RaceCancelFut {
    fut,
    driver: (!cancelled).then(|| abort.aborted()),
    parked: None,
    cancelled,
  }
}

/// Races one resume step against both the driver and the parked session tokens.
fn race_cancel_pair<'a, T, F>(
  driver: &'a AbortToken,
  parked: &'a AbortToken,
  fut: F,
) -> impl Future<Output = Startup<T>> + use<'a, T, F>
where
  F: Future<Output = T>,
{
  let cancelled = driver.is_aborted() || parked.is_aborted();
  RaceCancelFut {
    fut,
    driver: (!cancelled).then(|| driver.aborted()),
    parked: (!cancelled).then(|| parked.aborted()),
    cancelled,
  }
}

/// Maps a login resolution failure to its PostgreSQL wire diagnostic.
fn auth_error_diag(err: TenantErr) -> PgDiag {
  match err {
    TenantErr::NotFound => PgDiag::new(SQLSTATE_INVALID_CATALOG_NAME, "database does not exist"),
    TenantErr::InvalidCredential | TenantErr::GateBlocked | TenantErr::PermissionDenied => {
      PgDiag::new(
        SQLSTATE_INVALID_AUTHORIZATION_SPECIFICATION,
        "authentication failed",
      )
    }
    TenantErr::QuotaExceeded => {
      PgDiag::new(SQLSTATE_TOO_MANY_CONNECTIONS, "too many connections")
    }
    TenantErr::Timeout => startup_timeout_diag(),
    TenantErr::Cancelled => PgDiag::new(SQLSTATE_ADMIN_SHUTDOWN, ADMIN_SHUTDOWN_MSG),
    other => PgDiag::new(anydb_base::SQLSTATE_INTERNAL_ERROR, other.to_string()),
  }
}

/// Maps an admission failure to its PostgreSQL wire diagnostic.
fn lease_error_diag(err: TenantErr) -> PgDiag {
  match err {
    TenantErr::QuotaExceeded => {
      PgDiag::new(SQLSTATE_TOO_MANY_CONNECTIONS, "too many connections")
    }
    TenantErr::Timeout => startup_timeout_diag(),
    TenantErr::Cancelled => PgDiag::new(SQLSTATE_ADMIN_SHUTDOWN, ADMIN_SHUTDOWN_MSG),
    other => PgDiag::new(anydb_base::SQLSTATE_INTERNAL_ERROR, other.to_string()),
  }
}

/// Sends the parameter burst, cancel key and first `ReadyForQuery`.
async fn write_startup_done(
  conn: &mut Conn,
  guc: &SessionVarStore<PgDialect>,
  pid: u32,
  secret: &[u8],
) -> Result<()> {
  // Report the live values installed by the startup packet and `options -c`;
  // parameters the store does not track use the compiled-in burst value.
  for (name, fallback) in PARAM_BURST {
    let value = guc::parameter(guc, name).unwrap_or(fallback);
    encode::send_parameter(conn, name, value)?;
  }
  let app_name = guc::parameter(guc, "application_name").unwrap_or_default();
  encode::send_parameter(conn, "application_name", app_name)?;
  let superuser = guc::parameter(guc, "is_superuser").unwrap_or(guc::GUC_OFF);
  encode::send_parameter(conn, "is_superuser", superuser)?;
  encode::send_parameter(conn, "scram_iterations", SCRAM_ITERATION_CNT)?;
  let session_auth = guc::parameter(guc, "session_authorization").unwrap_or_default();
  encode::send_parameter(conn, "session_authorization", session_auth)?;
  encode::send_be(
    conn,
    &BeMessage::BackendKeyData {
      process_id: pid as i32,
      secret: secret.to_vec().into(),
    },
  )?;
  encode::send_ready(conn, TransactionStatus::Idle)?;
  conn.flush().await?;
  Ok(())
}

fn startup_timeout_diag() -> PgDiag {
  PgDiag::new(
    SQLSTATE_INVALID_AUTHORIZATION_SPECIFICATION,
    "authentication timed out",
  )
}

/// Sends one diagnostic and closes the connection, bounded by a write timeout.
async fn reject(conn: &mut Conn, diag: &PgDiag) -> Result<()> {
  let write = async {
    encode::send_error(conn, diag)?;
    conn.flush().await?;
    Ok::<(), Error>(())
  };
  match timeout(REJECT_TIMEOUT, write).await {
    Ok(res) => res,
    Err(_) => Err(Error::State("rejection write timed out")),
  }
}
