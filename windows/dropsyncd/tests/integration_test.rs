use axum::{
    body::Body,
    extract::State,
    http::{Method, Request, StatusCode},
    middleware::{self, Next},
    response::{IntoResponse, Response},
};
use dropsync_core::ConflictPolicy;
use dropsyncd::{
    client::{ClientError, DropSyncClient},
    scanner::scan_target_path,
    server,
    storage::StorageManager,
};
use std::{
    fs,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
};
use tempfile::tempdir;
use tokio::sync::Mutex;

#[derive(Clone)]
struct TransferProbe {
    fail_from_chunk: Arc<AtomicU64>,
    put_indices: Arc<Mutex<Vec<u64>>>,
}

async fn count_and_interrupt(
    State(probe): State<TransferProbe>,
    request: Request<Body>,
    next: Next,
) -> Response {
    if request.method() == Method::PUT {
        if let Some(index) = request
            .uri()
            .path()
            .rsplit('/')
            .next()
            .and_then(|value| value.parse::<u64>().ok())
        {
            probe.put_indices.lock().await.push(index);
            if index >= probe.fail_from_chunk.load(Ordering::Relaxed) {
                return (StatusCode::SERVICE_UNAVAILABLE, "simulated disconnect").into_response();
            }
        }
    }
    next.run(request).await
}

#[tokio::test]
async fn resumes_after_33_66_and_99_percent_without_reuploading_committed_chunks() {
    let payload = (0_u8..25).collect::<Vec<_>>();

    for already_committed in [1_u64, 2, 3] {
        let temp = tempdir().unwrap();
        let source = temp.path().join("source.bin");
        fs::write(&source, &payload).unwrap();

        let receiver_dir = temp.path().join("receiver");
        let storage = Arc::new(StorageManager::new(receiver_dir.clone()).unwrap());
        let probe = TransferProbe {
            fail_from_chunk: Arc::new(AtomicU64::new(already_committed)),
            put_indices: Arc::new(Mutex::new(Vec::new())),
        };
        let app = server::app(storage, "integration-token".into()).layer(
            middleware::from_fn_with_state(probe.clone(), count_and_interrupt),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server_task = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });

        let target = scan_target_path(&source).unwrap().remove(0);
        let session_dir = temp.path().join("sessions");
        let client = DropSyncClient::new(format!("http://{address}"), "integration-token".into())
            .unwrap()
            .with_chunk_size(8)
            .with_max_retries(1)
            .with_session_dir(session_dir.clone());

        let interrupted = client.send_file(&target, ConflictPolicy::Fail).await;
        assert!(matches!(
            interrupted,
            Err(ClientError::RetriesExceeded { index, .. }) if index == already_committed
        ));
        assert!(session_dir.exists());

        server_task.abort();
        let _ = server_task.await;
        probe.fail_from_chunk.store(u64::MAX, Ordering::Relaxed);
        probe.put_indices.lock().await.clear();
        let storage = Arc::new(StorageManager::new(receiver_dir.clone()).unwrap());
        let app = server::app(storage, "integration-token".into()).layer(
            middleware::from_fn_with_state(probe.clone(), count_and_interrupt),
        );
        let listener = tokio::net::TcpListener::bind(address).await.unwrap();
        let server_task = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        let resumed_client =
            DropSyncClient::new(format!("http://{address}"), "integration-token".into())
                .unwrap()
                .with_chunk_size(8)
                .with_max_retries(1)
                .with_session_dir(session_dir.clone());
        resumed_client
            .send_file(&target, ConflictPolicy::Fail)
            .await
            .unwrap();

        let actual_indices = probe.put_indices.lock().await.clone();
        let expected_indices = (already_committed..4).collect::<Vec<_>>();
        assert_eq!(actual_indices, expected_indices);
        assert_eq!(fs::read(receiver_dir.join("source.bin")).unwrap(), payload);
        assert_eq!(
            fs::read_dir(&session_dir).unwrap().count(),
            0,
            "completed transfers must remove their local resume record"
        );
        server_task.abort();
        let _ = server_task.await;
    }
}
