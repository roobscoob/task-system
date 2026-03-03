use actix_web::{HttpResponse, web};
use chrono::{DateTime, Utc};
use serde::Deserialize;
use sqlx::sqlite::SqlitePool;
use uuid::Uuid;

use crate::task::{
    Task, TaskKind,
    db::{DbError, DbTask},
};

#[derive(Deserialize)]
pub struct CreateTask {
    scheduled_for: DateTime<Utc>,
    kind: TaskKind,
}

#[derive(Deserialize)]
pub struct PatchTask {
    state: String,
}

#[derive(Deserialize)]
pub struct ListParams {
    state: Option<String>,
    kind: Option<String>,
}

pub async fn create_task(
    pool: web::Data<SqlitePool>,
    id: web::Path<Uuid>,
    body: web::Json<CreateTask>,
) -> Result<HttpResponse, DbError> {
    let CreateTask {
        scheduled_for,
        kind,
    } = body.into_inner();

    let task = Task::new(id.into_inner(), scheduled_for, kind);
    let db_task = task.insert(pool.get_ref()).await?;

    Ok(HttpResponse::Created().json(db_task.task()))
}

pub async fn list_tasks(
    pool: web::Data<SqlitePool>,
    query: web::Query<ListParams>,
) -> Result<HttpResponse, DbError> {
    let ListParams { state, kind } = query.into_inner();
    let tasks = DbTask::list(pool.get_ref(), state.as_deref(), kind.as_deref()).await?;

    Ok(HttpResponse::Ok().json(tasks.iter().map(|t| t.task()).collect::<Vec<_>>()))
}

pub async fn get_task(
    pool: web::Data<SqlitePool>,
    id: web::Path<Uuid>,
) -> Result<HttpResponse, DbError> {
    let db_task = DbTask::get(pool.get_ref(), id.into_inner())
        .await?
        .ok_or(DbError::NotFound)?;

    Ok(HttpResponse::Ok().json(db_task.task()))
}

pub async fn cancel_task(
    pool: web::Data<SqlitePool>,
    id: web::Path<Uuid>,
    body: web::Json<PatchTask>,
) -> Result<HttpResponse, DbError> {
    if body.state != "cancelled" {
        return Ok(HttpResponse::BadRequest().json(serde_json::json!({
            "error": "only state transition to 'cancelled' is supported"
        })));
    }

    let db_task = DbTask::get(pool.get_ref(), id.into_inner())
        .await?
        .ok_or(DbError::NotFound)?;

    let updated = db_task.cancel(pool.get_ref()).await?;

    Ok(HttpResponse::Ok().json(updated.task()))
}
