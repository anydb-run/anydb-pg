//! Peer-core hook coverage of `DROP DATABASE` force and non-force paths.

use super::*;

#[test]
fn drop_database_force_invokes_peer_core_hook_and_non_force_blocks_on_peer_sessions() -> TestResult
{
  let rt = MockRuntime::new().map_err(|e| e.to_string())?;
  rt.block_on(async {
    let mut f = build("peer_drop_t").await?;
    exec_all(&mut f.admin, "CREATE DATABASE peer_db").await?;

    let peer_active = Rc::new(Cell::new(true));
    let terminate_calls = Rc::new(Cell::new(0_usize));
    let hook_active = Rc::clone(&peer_active);
    let hook_calls = Rc::clone(&terminate_calls);
    let (peer_tx, peer_rx) = mpmc::bounded_async::<PeerDbReq>(4);
    f.engine.set_peer_db_hook(PeerDbHook::new(vec![peer_tx]));
    spawn_local(async move {
      while let Ok(req) = peer_rx.recv().await {
        let reply = match req.action {
          IdleDbAction::Count => usize::from(hook_active.get()),
          IdleDbAction::Terminate => {
            hook_calls.set(hook_calls.get() + 1);
            hook_active.set(false);
            0
          }
        };
        if req.reply.try_send(reply).is_err() {
          log::debug!("peer database reply lost");
        }
      }
    });

    assert_eq!(
      exec_err(&mut f.admin, "DROP DATABASE peer_db").await?,
      "55006"
    );
    assert_eq!(terminate_calls.get(), 0);

    exec_all(&mut f.admin, "DROP DATABASE peer_db WITH (FORCE)").await?;
    assert_eq!(terminate_calls.get(), 1);
    assert!(!peer_active.get());
    Ok::<(), String>(())
  })
}
