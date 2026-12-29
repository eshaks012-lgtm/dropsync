use crate::config::AppConfig;
use crate::handlers::*;
use crate::storage::StorageManager;
use axum::{
    extract::Request,
    http::{HeaderMap, StatusCode},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{delete, get, post, put},
    Json, Router,
};
use dropsync_core::protocol::ErrorResponse;
use std::sync::Arc;
use tower_http::cors::{Any, CorsLayer};
use tower_http::trace::TraceLayer;

pub struct AppState {
    pub config: AppConfig,
    pub storage: StorageManager,
}

pub fn create_router(app_state: Arc<AppState>) -> Router {
    let cors = CorsLayer::new()
        .allow_origin(Any)
        .allow_methods(Any)
        .allow_headers(Any);

    let auth_state = app_state.clone();

    Router::new()
        .route("/v1/transfers", post(create_transfer_handler))
        .route("/v1/transfers/:id", get(get_transfer_state_handler))
        .route(
            "/v1/transfers/:id/chunks/:index",
            put(put_chunk_handler),
        )
        .route(
            "/v1/transfers/:id/finalize",
            post(finalize_transfer_handler),
        )
        .route("/v1/transfers/:id", delete(abort_transfer_handler))
        .layer(middleware::from_fn(move |req, next| {
            auth_middleware(auth_state.clone(), req, next)
        }))
        .layer(cors)
        .layer(TraceLayer::new_for_http())
        .with_state(app_state)
}

async fn auth_middleware(
    app_state: Arc<AppState>,
    req: Request,
    next: Next,
) -> Response {
    if let Some(ref required_token) = app_state.config.auth_token {
        let headers: &HeaderMap = req.headers();
        let auth_header = headers.get("Authorization").and_then(|h| h.to_str().ok());

        let authorized = match auth_header {
            Some(val) if val.starts_with("Bearer ") => {
                let token = &val["Bearer ".len()..];
                token == required_token
            }
            _ => false,
        };

        if !authorized {
            return (
                StatusCode::UNAUTHORIZED,
                Json(ErrorResponse {
                    code: "UNAUTHORIZED".to_string(),
                    message: "Invalid or missing Bearer token".to_string(),
                }),
            )
                .into_response();
        }
    }

    next.run(req).await
}
