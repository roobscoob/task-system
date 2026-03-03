use chrono::Utc;
use sqlx::sqlite::SqlitePool;
use uuid::Uuid;

use crate::task::{Task, TaskResult};

use super::row::TaskRow;
use super::{DbError, DbTask};

impl Task {
    pub async fn insert(self, pool: &SqlitePool) -> Result<DbTask, DbError> {
        let r = TaskRow::from_task(&self);

        let result = sqlx::query!(
            "INSERT INTO work_items (
                id, created_at, scheduled_for, kind,
                kind_webhook_url, kind_webhook_body, kind_hash_secret,
                state, state_started_at, state_completed_at, state_cancelled_at,
                state_failed_at, state_error,
                result_webhook_status, result_hash_digest
            ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15)",
            r.id,
            r.created_at,
            r.scheduled_for,
            r.kind,
            r.kind_webhook_url,
            r.kind_webhook_body,
            r.kind_hash_secret,
            r.state,
            r.state_started_at,
            r.state_completed_at,
            r.state_cancelled_at,
            r.state_failed_at,
            r.state_error,
            r.result_webhook_status,
            r.result_hash_digest,
        )
        .execute(pool)
        .await;

        match result {
            Ok(_) => Ok(DbTask { task: self }),
            Err(sqlx::Error::Database(e)) if e.is_unique_violation() => Err(DbError::AlreadyExists),
            Err(e) => Err(DbError::Sqlx(e)),
        }
    }

    pub async fn complete(self, pool: &SqlitePool, result: TaskResult) -> Result<DbTask, DbError> {
        let id = self.id.to_string();
        let now = Utc::now().to_rfc3339();
        let (webhook_status, hash_digest) = match &result {
            TaskResult::Webhook { status } => (Some(*status as i64), None),
            TaskResult::Hash { digest } => (None, Some(digest.clone())),
        };

        let row = sqlx::query_as!(
            TaskRow,
            "UPDATE work_items
             SET state = 'completed', state_completed_at = $1,
                 result_webhook_status = $2, result_hash_digest = $3
             WHERE id = $4 AND state = 'processing'
             RETURNING *",
            now,
            webhook_status,
            hash_digest,
            id,
        )
        .fetch_optional(pool)
        .await?;

        match row {
            Some(r) => Ok(r.into_db_task()?),
            None => Err(state_mismatch(pool, &id, "processing").await?),
        }
    }

    pub async fn fail(self, pool: &SqlitePool, error: String) -> Result<DbTask, DbError> {
        let id = self.id.to_string();
        let now = Utc::now().to_rfc3339();

        let row = sqlx::query_as!(
            TaskRow,
            "UPDATE work_items
             SET state = 'failed', state_failed_at = $1, state_error = $2
             WHERE id = $3 AND state = 'processing'
             RETURNING *",
            now,
            error,
            id,
        )
        .fetch_optional(pool)
        .await?;

        match row {
            Some(r) => Ok(r.into_db_task()?),
            None => Err(state_mismatch(pool, &id, "processing").await?),
        }
    }
}

/// After a conditional UPDATE hits 0 rows, check why: missing row vs wrong state.
async fn state_mismatch(
    conn: impl sqlx::SqliteExecutor<'_>,
    id: &str,
    expected: &str,
) -> Result<DbError, sqlx::Error> {
    let row = sqlx::query!("SELECT state FROM work_items WHERE id = $1", id)
        .fetch_optional(conn)
        .await?;

    match row {
        None => Err(sqlx::Error::RowNotFound),
        Some(r) => Ok(DbError::InvalidState {
            current: r.state,
            expected: expected.to_string(),
        }),
    }
}

impl DbTask {
    /// Atomically claim this task for processing.
    ///
    /// Transitions the task from Queued to Processing.
    pub async fn take(&self, pool: &SqlitePool) -> Result<Task, DbError> {
        let id = self.task.id.to_string();
        let now = Utc::now().to_rfc3339();

        let row = sqlx::query_as!(
            TaskRow,
            "UPDATE work_items SET state = 'processing', state_started_at = $1
             WHERE id = $2 AND state = 'queued'
             RETURNING *",
            now,
            id,
        )
        .fetch_optional(pool)
        .await?;

        match row {
            // 'extract' here is safe because the database has transferred ownership of the task to us, so no one else can have a reference to it.
            Some(r) => Ok(r.into_db_task()?.extract()),
            None => Err(state_mismatch(pool, &id, "queued").await?),
        }
    }

    /// Atomically cancel this task.
    ///
    /// Transitions the task from Queued to Cancelled.
    pub async fn cancel(&self, pool: &SqlitePool) -> Result<DbTask, DbError> {
        let id = self.task.id.to_string();
        let now = Utc::now().to_rfc3339();

        let row = sqlx::query_as!(
            TaskRow,
            "UPDATE work_items SET state = 'cancelled', state_cancelled_at = $1
             WHERE id = $2 AND state = 'queued'
             RETURNING *",
            now,
            id,
        )
        .fetch_optional(pool)
        .await?;

        match row {
            Some(r) => Ok(r.into_db_task()?),
            None => Err(state_mismatch(pool, &id, "queued").await?),
        }
    }

    /// Fetch a single task by ID.
    pub async fn get(pool: &SqlitePool, id: Uuid) -> Result<Option<DbTask>, DbError> {
        let id = id.to_string();
        Ok(
            sqlx::query_as!(TaskRow, "SELECT * FROM work_items WHERE id = $1", id)
                .fetch_optional(pool)
                .await?
                .map(|r| r.into_db_task())
                .transpose()?,
        )
    }

    /// List tasks, optionally filtered by state and/or kind.
    pub async fn list(
        pool: &SqlitePool,
        state: Option<&str>,
        kind: Option<&str>,
    ) -> Result<Vec<DbTask>, sqlx::Error> {
        sqlx::query_as!(
            TaskRow,
            "SELECT * FROM work_items
             WHERE ($1 IS NULL OR state = $1)
               AND ($2 IS NULL OR kind = $2)
             ORDER BY created_at",
            state,
            kind,
        )
        .fetch_all(pool)
        .await?
        .into_iter()
        .map(|r| r.into_db_task())
        .collect()
    }

    /// Get all queued tasks scheduled for now or earlier.
    pub async fn pending_single(pool: &SqlitePool) -> Result<Vec<DbTask>, sqlx::Error> {
        let now = Utc::now().to_rfc3339();

        sqlx::query_as!(
            TaskRow,
            "SELECT * FROM work_items
             WHERE state = 'queued' AND scheduled_for <= $1
             ORDER BY scheduled_for
             LIMIT 1",
            now,
        )
        .fetch_all(pool)
        .await?
        .into_iter()
        .map(|r| r.into_db_task())
        .collect()
    }
}
