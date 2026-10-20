//! SDK task shutdown observed by node tests.

use core::time::Duration;
use shukuzo_test_utils::process::INTERVAL;

use shukuzo_test_utils::wait::{STOP, completed, value};

/// Returns once the store's database has closed, as the binary waits for it before it exits: a
/// task the registry no longer lists may still be dropping its captures, the store among them.
pub async fn closed<W: FnOnce(Duration) -> bool + Send + 'static>(wait: W) {
    let ended =
        completed("the store's database closes", tokio::task::spawn_blocking(move || wait(STOP)))
            .await
            .expect("the closing task is not cancelled");
    assert!(ended, "the store's database is still open after {STOP:?}");
}

/// Ends a node's tasks as sc-cli's `Runner` ends them at exit, `TaskManager::into_task_registry`
/// dropping the manager, which signals every task to end, and returns once the registry reports
/// none running, essential and blocking tasks included. The registry lists neither a task Tokio
/// has not yet polled, as the SDK registers a task at its first poll
/// (`task_manager/mod.rs:148-151`), nor the JSON-RPC serving threads, which end once they observe
/// the server's stop: both may still own the store, so a caller that needs the store's database
/// closed waits for the store separately, as the binary does.
/// The pinned SDK has no `clean_shutdown`.
pub async fn shutdown(tasks: sc_service::TaskManager) {
    let registry = tasks.into_task_registry();
    value(
        "the node's tasks end",
        STOP,
        || {
            let running = registry
                .running_tasks()
                .into_keys()
                .map(|task| format!("{}/{}", task.group, task.name))
                .collect::<Vec<_>>();
            format!("running tasks: {running:?}")
        },
        core::future::pending(),
        async {
            // reason: the SDK task registry has no notification for its last task ending.
            while !registry.running_tasks().is_empty() {
                tokio::time::sleep(INTERVAL).await;
            }
        },
    )
    .await;
}

/// Keeps command handles alive while their tasks finish a shutdown already in progress.
pub async fn shutdown_keeping<C: Send + 'static>(tasks: sc_service::TaskManager, commands: C) {
    shutdown(tasks).await;
    drop(commands);
}
