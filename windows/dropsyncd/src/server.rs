use crate::{config::AppConfig, storage::StorageManager};
use axum::{
    body::Body,
    extract::{DefaultBodyLimit, State},
    http::{header, Request},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{get, post, put},
    Router,
};
use dropsync_core::MAX_CHUNK_SIZE;
use std::{net::SocketAddr, sync::Arc};
use tokio::sync::Mutex;
use tracing::info;

#[derive(Clone)]
pub struct ServerState {
    pub(crate) storage: Arc<StorageManager>,
    pub(crate) request_gate: Arc<Mutex<()>>,
}

pub fn app(storage: Arc<StorageManager>, auth_token: String) -> Router {
    let state = ServerState {
        storage,
        request_gate: Arc::new(Mutex::new(())),
    };

    Router::new()
        .route("/v1/transfers", post(crate::handlers::create_transfer))
        .route(
            "/v1/transfers/:id",
            get(crate::handlers::get_transfer).delete(crate::handlers::abort_transfer),
        )
        .route(
            "/v1/transfers/:id/chunks/:index",
            put(crate::handlers::upload_chunk),
        )
        .route(
            "/v1/transfers/:id/finalize",
            post(crate::handlers::finalize_transfer),
        )
        .layer(DefaultBodyLimit::max(MAX_CHUNK_SIZE as usize))
        .layer(middleware::from_fn_with_state(
            Arc::<str>::from(auth_token),
            authenticate,
        ))
        .with_state(state)
}

pub async fn serve(config: AppConfig) -> Result<(), Box<dyn std::error::Error>> {
    if config.auth_token.trim().is_empty() {
        return Err("DROPSYNC_AUTH_TOKEN must not be empty".into());
    }
    let storage = Arc::new(StorageManager::new(config.data_dir)?);
    let address: SocketAddr = config.bind.parse()?;
    let listener = tokio::net::TcpListener::bind(address).await?;
    info!(%address, "DropSync receiver listening");
    axum::serve(listener, app(storage, config.auth_token))
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await?;
    Ok(())
}

async fn authenticate(
    State(auth_token): State<Arc<str>>,
    request: Request<Body>,
    next: Next,
) -> Response {
    let valid = request
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| value == format!("Bearer {auth_token}"));
    if valid {
        next.run(request).await
    } else {
        crate::handlers::ApiError::unauthorized().into_response()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{
        body::{to_bytes, Body},
        http::{Method, Request, StatusCode},
    };
    use dropsync_core::sha256_bytes;
    use serde_json::{json, Value};
    use tempfile::tempdir;
    use tower::ServiceExt;

    #[tokio::test]
    async fn authenticated_transfer_accepts_and_finalizes_a_chunk() {
        let temp = tempdir().unwrap();
        let storage = Arc::new(StorageManager::new(temp.path().to_path_buf()).unwrap());
        let app = app(storage, "test-token".into());
        let payload = b"resumable transfer";
        let request = json!({
            "relative_path": "folder/file.bin",
            "size": payload.len(),
            "chunk_size": 8,
            "file_sha256": sha256_bytes(payload),
            "conflict_policy": "fail"
        });

        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/v1/transfers")
                    .header(header::AUTHORIZATION, "Bearer test-token")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(request.to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        let created: Value = serde_json::from_slice(&bytes).unwrap();
        let id = created["transfer_id"].as_str().unwrap();

        for (index, chunk) in payload.chunks(8).enumerate() {
            let offset = index * 8;
            let response = app
                .clone()
                .oneshot(
                    Request::builder()
                        .method(Method::PUT)
                        .uri(format!("/v1/transfers/{id}/chunks/{index}"))
                        .header(header::AUTHORIZATION, "Bearer test-token")
                        .header("X-Chunk-Sha256", sha256_bytes(chunk))
                        .header("X-Chunk-Offset", offset.to_string())
                        .body(Body::from(chunk.to_vec()))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::OK);
        }

        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::GET)
                    .uri(format!("/v1/transfers/{id}"))
                    .header(header::AUTHORIZATION, "Bearer test-token")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        let transfer_state: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(
            transfer_state["committed_chunks"],
            json!([true, true, true])
        );

        let response = app
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri(format!("/v1/transfers/{id}/finalize"))
                    .header(header::AUTHORIZATION, "Bearer test-token")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            std::fs::read(temp.path().join("folder/file.bin")).unwrap(),
            payload
        );
    }

    #[tokio::test]
    async fn rejects_requests_without_a_valid_bearer_token() {
        let temp = tempdir().unwrap();
        let storage = Arc::new(StorageManager::new(temp.path().to_path_buf()).unwrap());
        let app = app(storage, "test-token".into());
        let response = app
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/v1/transfers")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    }
}
