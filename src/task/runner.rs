use std::time::Duration;

use base64::Engine;
use log::{debug, error, info, warn};
use sqlx::sqlite::SqlitePool;
use tokio::task::JoinSet;
use tokio::time::sleep;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::TaskResult;
use super::db::DbTask;
use super::exec;

pub async fn run(pool: SqlitePool, client: reqwest::Client, token: CancellationToken) {
    info!("Runner started");
    let mut tasks = JoinSet::new();

    loop {
        while let Some(result) = tasks.try_join_next() {
            if let Err(e) = result {
                error!("Spawned task panicked: {e}");
            }
        }

        tokio::select! {
            _ = token.cancelled() => {
                info!("Runner shutting down, waiting for in-flight tasks...");
                while tasks.join_next().await.is_some() {}
                info!("Runner stopped");
                return;
            }
            _ = poll_and_dispatch(&pool, &client, &mut tasks) => {}
        }
    }
}

async fn poll_and_dispatch(pool: &SqlitePool, client: &reqwest::Client, tasks: &mut JoinSet<()>) {
    let pending = match DbTask::pending_single(pool).await {
        Ok(p) => p,
        Err(e) => {
            error!("Failed to fetch pending tasks: {e}");
            sleep(Duration::from_secs(1)).await;
            return;
        }
    };

    if pending.is_empty() {
        debug!("No pending tasks, sleeping");
        sleep(Duration::from_millis(100)).await;
        return;
    }

    for db_task in pending {
        let id = db_task.task().id();
        info!("Task {id}: Picked up for processing");

        let task = match db_task.take(pool).await {
            Ok(t) => t,
            Err(e) => {
                warn!("Task {id}: Failed to take task: {e}");
                continue;
            }
        };

        let pool = pool.clone();
        let client = client.clone();

        tasks.spawn(async move {
            let (task, result) = exec::execute(task, &client).await;
            match result {
                Ok(result) => {
                    log_result(id, &result);
                    if let Err(e) = task.complete(&pool, result).await {
                        error!("Task {id}: Failed to complete task: {e}");
                    } else {
                        info!("Task {id}: Completed");
                    }
                }
                Err(e) => {
                    warn!("Task {id}: Execution failed: {e}");
                    if let Err(db_e) = task.fail(&pool, format!("{e:?}")).await {
                        error!("Task {id}: Failed to mark as failed: {db_e}");
                    }
                }
            }
        });
    }
}

fn log_result(id: Uuid, result: &TaskResult) {
    match result {
        TaskResult::Webhook { status } => {
            info!("Task {id}: Webhook responded with status {status}");
        }
        TaskResult::Hash { digest } => {
            let encoded = base64::engine::general_purpose::STANDARD.encode(digest);
            info!("Task {id}: Hash derived value: {encoded}");
        }
    }
}
