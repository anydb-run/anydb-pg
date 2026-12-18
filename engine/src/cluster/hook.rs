//! Node-level cluster hook assembled from the embedded engine.

use super::*;

/// Node-level cluster hook assembled from the embedded engine.
pub struct EmbedClusterHook<B: KvClient = TiKvClient, S: CdcFeedSpi = GrpcFeed> {
  pub(super) engine: Rc<EngineCtx<B>>,
  /// Cancel-hub core of the listener server built by this hook.
  cancel_core: Option<usize>,
  /// Whether this hook builds the notification pipeline of its engine.
  notify: bool,
  /// Static CDC feed body selected by this hook.
  cdc: PhantomData<S>,
}

impl<B: KvClient> EmbedClusterHook<B, GrpcFeed> {
  /// Builds the hook over one core engine.
  #[must_use]
  pub fn new(engine: Rc<EngineCtx<B>>) -> Self {
    Self::with_feed(engine)
  }
}

impl<B: KvClient, S: CdcFeedSpi> EmbedClusterHook<B, S> {
  /// Builds the hook over the selected static feed body.
  #[must_use]
  pub fn with_feed(engine: Rc<EngineCtx<B>>) -> Self {
    Self {
      engine,
      cancel_core: None,
      notify: true,
      cdc: PhantomData,
    }
  }

  /// Restricts the cancel listener to the rows of one cancel-hub core.
  #[must_use]
  pub fn with_cancel_core(mut self, cancel_core: usize) -> Self {
    self.cancel_core = Some(cancel_core);
    self
  }

  /// Leaves the node notification pipeline to the primary listener.
  ///
  /// Every listener sharing one [`EngineCtx`] would otherwise poll its own copy
  /// of the `SYS_NOTIFY_LOG` stream and deliver each remote notice once per
  /// listener. A sibling listener must disable this and let the primary
  /// listener of the same engine own the only pipeline.
  #[must_use]
  pub fn without_notify(mut self) -> Self {
    self.notify = false;
    self
  }
}

impl<B: KvClient, S: CdcFeedSpi + CdcOpen<B>> ClusterHookSpi for EmbedClusterHook<B, S> {
  type Notify = EmbedNotifyListener<B, S>;
  type Cancel = EmbedCancelListener<B, S>;

  async fn notify_listener(&mut self) -> ServerResult<Option<Self::Notify>> {
    if !self.notify {
      return Ok(None);
    }
    EmbedNotifyListener::with_feed(Rc::clone(&self.engine))
      .await
      .map(Some)
  }

  async fn cancel_listener(&mut self) -> ServerResult<Option<Self::Cancel>> {
    let listener = EmbedCancelListener::with_feed(Rc::clone(&self.engine)).await?;
    Ok(Some(match self.cancel_core {
      Some(core) => listener.with_core(core),
      None => listener,
    }))
  }

  fn forward_cancel(
    &self,
    target_node_id: u32,
    pid: u32,
    secret: &[u8],
  ) -> impl Future<Output = ServerResult<()>> {
    EmbedClusterHook::forward_cancel(self, target_node_id, pid, secret)
  }
}
