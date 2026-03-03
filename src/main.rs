mod routes;
mod task;

use std::time::Duration;

use actix_web::{App, HttpServer, web};
use log::info;
use sqlx::sqlite::SqlitePool;
use tokio_util::sync::CancellationToken;

#[actix_web::main]
async fn main() -> std::io::Result<()> {
    env_logger::init();

    let db_url = std::env::var("DATABASE_URL")
        .unwrap_or_else(|_| "sqlite:work_items.db".into());

    let pool = SqlitePool::connect(&db_url)
        .await
        .expect("failed to connect to database");
    info!("Database connected");

    task::db::create_table(&pool)
        .await
        .expect("failed to create work_items table");
    info!("Database tables initialized");

    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(30))
        .build()
        .expect("failed to create HTTP client");

    let token = CancellationToken::new();
    let runner_token = token.clone();
    let runner_handle = tokio::spawn(task::runner::run(pool.clone(), client, runner_token));
    info!("Task runner spawned");

    info!("Starting HTTP server on 127.0.0.1:8881");
    let server = HttpServer::new(move || {
        App::new()
            .app_data(web::Data::new(pool.clone()))
            .configure(routes::configure)
    })
    .bind(("127.0.0.1", 8881))?
    .run();

    let result = server.await;
    info!("HTTP server stopped, shutting down runner...");
    token.cancel();
    let _ = runner_handle.await;

    result
}
