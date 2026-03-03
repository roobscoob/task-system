pub mod db;
pub mod exec;
pub mod runner;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

#[derive(Serialize, Deserialize)]
pub struct Task {
    id: Uuid,
    created_at: DateTime<Utc>,
    scheduled_for: DateTime<Utc>,
    kind: TaskKind,
    state: TaskState,
}

impl Task {
    pub fn new(id: Uuid, scheduled_for: DateTime<Utc>, kind: TaskKind) -> Self {
        Task {
            id,
            created_at: Utc::now(),
            scheduled_for,
            kind,
            state: TaskState::Queued,
        }
    }

    pub fn id(&self) -> Uuid {
        self.id
    }
}

#[derive(Serialize, Deserialize)]
pub enum TaskState {
    Queued,
    Processing {
        started_at: DateTime<Utc>,
    },
    Completed {
        started_at: DateTime<Utc>,
        completed_at: DateTime<Utc>,
        result: TaskResult,
    },
    Cancelled {
        cancelled_at: DateTime<Utc>,
    },
    Failed {
        started_at: DateTime<Utc>,
        failed_at: DateTime<Utc>,
        error: String,
    },
}

#[derive(Serialize, Deserialize)]
pub enum TaskKind {
    Webhook { url: String, body: Vec<u8> },
    Hash { secret: Vec<u8> },
}

#[derive(Serialize, Deserialize)]
pub enum TaskResult {
    Webhook { status: u16 },
    Hash { digest: Vec<u8> },
}
