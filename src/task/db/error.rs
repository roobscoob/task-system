use std::fmt;

use actix_web::{HttpResponse, ResponseError, http::StatusCode};

#[derive(Debug)]
pub enum DbError {
    NotFound,
    AlreadyExists,
    InvalidState { current: String, expected: String },
    Sqlx(sqlx::Error),
}

impl fmt::Display for DbError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            DbError::NotFound => write!(f, "task not found"),
            DbError::AlreadyExists => write!(f, "task already exists"),
            DbError::InvalidState { current, expected } => {
                write!(f, "task is {current}, expected {expected}")
            }
            DbError::Sqlx(e) => write!(f, "{e}"),
        }
    }
}

impl ResponseError for DbError {
    fn status_code(&self) -> StatusCode {
        match self {
            DbError::NotFound => StatusCode::NOT_FOUND,
            DbError::AlreadyExists => StatusCode::CONFLICT,
            DbError::InvalidState { .. } => StatusCode::CONFLICT,
            DbError::Sqlx(_) => StatusCode::INTERNAL_SERVER_ERROR,
        }
    }

    fn error_response(&self) -> HttpResponse {
        HttpResponse::build(self.status_code())
            .json(serde_json::json!({ "error": self.to_string() }))
    }
}

impl From<sqlx::Error> for DbError {
    fn from(e: sqlx::Error) -> Self {
        DbError::Sqlx(e)
    }
}
