pub mod hash;
pub mod webhook;

use std::fmt;

use super::{Task, TaskKind, TaskResult};

#[derive(Debug)]
pub enum ExecError {
    Reqwest(reqwest::Error),
}

impl fmt::Display for ExecError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ExecError::Reqwest(e) => write!(f, "{e}"),
        }
    }
}

impl From<reqwest::Error> for ExecError {
    fn from(e: reqwest::Error) -> Self {
        ExecError::Reqwest(e)
    }
}

pub async fn execute(task: Task, client: &reqwest::Client) -> (Task, Result<TaskResult, ExecError>) {
    let result = match &task.kind {
        TaskKind::Webhook { url, body } => match webhook::run(client, url, body).await {
            Ok(r) => r,
            Err(e) => return (task, Err(e.into())),
        },
        TaskKind::Hash { secret } => hash::run(secret).await,
    };

    (task, Ok(result))
}
