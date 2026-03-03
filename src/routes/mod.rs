mod tasks;

use actix_web::web;

pub fn configure(cfg: &mut web::ServiceConfig) {
    cfg.service(
        web::scope("/task")
            .route("", web::get().to(tasks::list_tasks))
            .route("/{id}", web::put().to(tasks::create_task))
            .route("/{id}", web::get().to(tasks::get_task))
            .route("/{id}", web::patch().to(tasks::cancel_task)),
    );
}
