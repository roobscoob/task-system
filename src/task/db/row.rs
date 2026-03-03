use chrono::{DateTime, Utc};
use uuid::Uuid;

use crate::task::{Task, TaskKind, TaskResult, TaskState};

use super::DbTask;

#[derive(Default)]
pub(super) struct TaskRow {
    pub id: String,
    pub created_at: String,
    pub scheduled_for: String,
    pub kind: String,
    pub kind_webhook_url: Option<String>,
    pub kind_webhook_body: Option<Vec<u8>>,
    pub kind_hash_secret: Option<Vec<u8>>,
    pub state: String,
    pub state_started_at: Option<String>,
    pub state_completed_at: Option<String>,
    pub state_cancelled_at: Option<String>,
    pub state_failed_at: Option<String>,
    pub state_error: Option<String>,
    pub result_webhook_status: Option<i64>,
    pub result_hash_digest: Option<Vec<u8>>,
}

impl TaskRow {
    pub fn from_task(task: &Task) -> Self {
        let mut row = TaskRow {
            id: task.id.to_string(),
            created_at: task.created_at.to_rfc3339(),
            scheduled_for: task.scheduled_for.to_rfc3339(),
            ..Default::default()
        };

        match &task.kind {
            TaskKind::Webhook { url, body } => {
                row.kind = "webhook".into();
                row.kind_webhook_url = Some(url.clone());
                row.kind_webhook_body = Some(body.clone());
            }
            TaskKind::Hash { secret } => {
                row.kind = "hash".into();
                row.kind_hash_secret = Some(secret.clone());
            }
        }

        match &task.state {
            TaskState::Queued => row.state = "queued".into(),
            TaskState::Processing { started_at } => {
                row.state = "processing".into();
                row.state_started_at = Some(started_at.to_rfc3339());
            }
            TaskState::Completed {
                started_at,
                completed_at,
                result,
            } => {
                row.state = "completed".into();
                row.state_started_at = Some(started_at.to_rfc3339());
                row.state_completed_at = Some(completed_at.to_rfc3339());
                match result {
                    TaskResult::Webhook { status } => {
                        row.result_webhook_status = Some(*status as i64)
                    }
                    TaskResult::Hash { digest } => row.result_hash_digest = Some(digest.clone()),
                }
            }
            TaskState::Cancelled { cancelled_at } => {
                row.state = "cancelled".into();
                row.state_cancelled_at = Some(cancelled_at.to_rfc3339());
            }
            TaskState::Failed {
                started_at,
                failed_at,
                error,
            } => {
                row.state = "failed".into();
                row.state_started_at = Some(started_at.to_rfc3339());
                row.state_failed_at = Some(failed_at.to_rfc3339());
                row.state_error = Some(error.clone());
            }
        }

        row
    }

    pub fn into_db_task(self) -> Result<DbTask, sqlx::Error> {
        fn bad(msg: &str) -> sqlx::Error {
            sqlx::Error::Decode(msg.into())
        }

        fn req<T>(opt: Option<T>, field: &str) -> Result<T, sqlx::Error> {
            opt.ok_or_else(|| bad(&format!("missing field {field}")))
        }

        fn parse_dt(s: Option<&str>, field: &str) -> Result<DateTime<Utc>, sqlx::Error> {
            req(s, field)?
                .parse()
                .map_err(|e: chrono::ParseError| sqlx::Error::Decode(e.into()))
        }

        let kind = match self.kind.as_str() {
            "webhook" => TaskKind::Webhook {
                url: req(self.kind_webhook_url, "kind_webhook_url")?,
                body: req(self.kind_webhook_body, "kind_webhook_body")?,
            },
            "hash" => TaskKind::Hash {
                secret: req(self.kind_hash_secret, "kind_hash_secret")?,
            },
            other => return Err(bad(&format!("unknown task kind: {other}"))),
        };

        let state = match self.state.as_str() {
            "queued" => TaskState::Queued,
            "processing" => TaskState::Processing {
                started_at: parse_dt(self.state_started_at.as_deref(), "state_started_at")?,
            },
            "completed" => TaskState::Completed {
                started_at: parse_dt(self.state_started_at.as_deref(), "state_started_at")?,
                completed_at: parse_dt(self.state_completed_at.as_deref(), "state_completed_at")?,
                result: match (self.result_webhook_status, self.result_hash_digest) {
                    (Some(s), _) => TaskResult::Webhook { status: s as u16 },
                    (_, Some(digest)) => TaskResult::Hash { digest },
                    _ => return Err(bad("completed task has no result")),
                },
            },
            "cancelled" => TaskState::Cancelled {
                cancelled_at: parse_dt(self.state_cancelled_at.as_deref(), "state_cancelled_at")?,
            },
            "failed" => TaskState::Failed {
                started_at: parse_dt(self.state_started_at.as_deref(), "state_started_at")?,
                failed_at: parse_dt(self.state_failed_at.as_deref(), "state_failed_at")?,
                error: req(self.state_error, "state_error")?,
            },
            other => return Err(bad(&format!("unknown task state: {other}"))),
        };

        Ok(DbTask {
            task: Task {
                id: Uuid::parse_str(&self.id).map_err(|e| sqlx::Error::Decode(e.into()))?,
                created_at: parse_dt(Some(&self.created_at), "created_at")?,
                scheduled_for: parse_dt(Some(&self.scheduled_for), "scheduled_for")?,
                kind,
                state,
            },
        })
    }
}
