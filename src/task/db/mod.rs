mod error;
mod queries;
mod row;

pub use error::DbError;

use super::Task;

/// A task whose data lives in the database.
///
/// Conceptually this should hold a `&Task` referencing the DB row, but since
/// we can't borrow from the database we keep an owned snapshot instead.
/// Never expose the inner task except through a borrow.
pub struct DbTask {
    task: Task,
}

impl DbTask {
    pub fn task(&self) -> &Task {
        &self.task
    }

    // WARNING: Misuse of this could lead to task duplication or loss.
    fn extract(self) -> Task {
        self.task
    }
}

pub async fn create_table(pool: &sqlx::sqlite::SqlitePool) -> Result<(), sqlx::Error> {
    sqlx::query(
        "CREATE TABLE IF NOT EXISTS work_items (
            id TEXT PRIMARY KEY NOT NULL,
            created_at TEXT NOT NULL,
            scheduled_for TEXT NOT NULL,
            kind TEXT NOT NULL,
            kind_webhook_url TEXT,
            kind_webhook_body BLOB,
            kind_hash_secret BLOB,
            state TEXT NOT NULL,
            state_started_at TEXT,
            state_completed_at TEXT,
            state_cancelled_at TEXT,
            state_failed_at TEXT,
            state_error TEXT,
            result_webhook_status INTEGER,
            result_hash_digest BLOB
        )",
    )
    .execute(pool)
    .await?;

    Ok(())
}
