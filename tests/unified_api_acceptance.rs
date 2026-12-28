use fetchd_core::{
    api::{load_api, router},
    daemon::{DaemonConfig, DaemonGuard},
    scheduler::run_scheduler,
};
use sha2::{Digest, Sha256};
use std::{fs, os::unix::fs::PermissionsExt, time::Duration};
use tokio::{
    sync::watch,
    time::{sleep, timeout},
};
#[tokio::test]
async fn api_scheduler_download() {
    // Preserve local fixture flow under the new SSRF default-deny policy.
    unsafe {
        std::env::set_var("FETCHD_ALLOWED_SOURCE_HOSTS", "127.0.0.1");
    }
    exercise("http").await;
    unsafe {
        std::env::remove_var("FETCHD_ALLOWED_SOURCE_HOSTS");
    }
}
#[tokio::test]
#[ignore = "requires trusted-agent mode and installed adapters"]
async fn browser_api_scheduler_download() {
    assert_eq!(
        std::env::var("FETCHD_NETWORK_MODE").as_deref(),
        Ok("trusted-agent")
    );
    for engine in ["webkit", "chromium"] {
        exercise(engine).await;
        println!("{engine} API_SCHEDULER_PASS");
    }
}
async fn exercise(engine: &str) {
    let dir = tempfile::tempdir().unwrap();
    fs::set_permissions(dir.path(), fs::Permissions::from_mode(0o700)).unwrap();
    let root = dir.path().join("downloads");
    fs::create_dir(&root).unwrap();
    fs::set_permissions(&root, fs::Permissions::from_mode(0o700)).unwrap();
    let token = "a".repeat(64);
    let token_file = dir.path().join("token");
    fs::write(&token_file, &token).unwrap();
    fs::set_permissions(&token_file, fs::Permissions::from_mode(0o600)).unwrap();
    let guard = DaemonGuard::acquire(dir.path()).unwrap();
    let api = load_api(guard.database(), root.clone(), token_file).unwrap();
    let fixture = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let fixture_addr = fixture.local_addr().unwrap();
    let body = "unified daemon acceptance";
    let fixture_task = tokio::spawn(async move {
        axum::serve(
            fixture,
            axum::Router::new().route(
                "/file",
                axum::routing::get(move || async move {
                    (
                        [
                            (axum::http::header::CONTENT_TYPE, "application/octet-stream"),
                            (
                                axum::http::header::CONTENT_DISPOSITION,
                                "attachment; filename=payload.bin",
                            ),
                        ],
                        body,
                    )
                }),
            ),
        )
        .await
        .unwrap();
    });
    let socket = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}/api/v1", socket.local_addr().unwrap());
    let api_task = tokio::spawn(async move {
        axum::serve(socket, router(api)).await.unwrap();
    });
    let (tx, rx) = watch::channel(false);
    let task = tokio::spawn(run_scheduler(
        guard,
        DaemonConfig {
            concurrency: 2,
            poll_millis: 100,
            shutdown_timeout_seconds: 3,
            transfer_timeout_seconds: 30,
            ..Default::default()
        },
        rx,
    ));
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .unwrap();
    assert_eq!(
        client
            .get(format!("{base}/health"))
            .send()
            .await
            .unwrap()
            .status(),
        401
    );
    assert_eq!(
        client
            .get(format!("{base}/status"))
            .send()
            .await
            .unwrap()
            .status(),
        401
    );
    let status: serde_json::Value = client
        .get(format!("{base}/status"))
        .bearer_auth(&token)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(status["status"], "ok");
    assert_eq!(status["version"], env!("CARGO_PKG_VERSION"));
    assert!(status["jobs"].is_object());
    let payload = serde_json::json!({"url":format!("http://{fixture_addr}/file{}",if engine=="http"{""}else{"#fixture"}),
        "engine":engine,"destination":"payload","sha256":hex::encode(Sha256::digest(body.as_bytes())),
        "expected_size":body.len(),"priority":0,"idempotency_key":"unified-test"});
    let response = client
        .post(format!("{base}/jobs"))
        .bearer_auth(&token)
        .json(&payload)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 202);
    let value: serde_json::Value = response.json().await.unwrap();
    let id = value["id"].as_str().unwrap();
    timeout(Duration::from_secs(15), async {
        loop {
            let job: serde_json::Value = client
                .get(format!("{base}/jobs/{id}"))
                .bearer_auth(&token)
                .send()
                .await
                .unwrap()
                .error_for_status()
                .unwrap()
                .json()
                .await
                .unwrap();
            assert_eq!(job["engine"], engine);
            assert!(job.get("url").is_none());
            if job["state"] == "COMPLETED" {
                break;
            }
            sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .unwrap();
    if engine == "http" {
        let marker = "synthetic-secret-redaction-marker";
        let failed=client.post(format!("{base}/jobs")).bearer_auth(&token).json(&serde_json::json!({"url":format!("http://{fixture_addr}/missing?token={marker}"),"destination":"missing","sha256":"a".repeat(64),"expected_size":1,"priority":0,"idempotency_key":"missing-test"})).send().await.unwrap();
        assert_eq!(failed.status(), 202);
        let failed: serde_json::Value = failed.json().await.unwrap();
        let fid = failed["id"].as_str().unwrap();
        timeout(Duration::from_secs(10), async {
            loop {
                let raw = client
                    .get(format!("{base}/jobs/{fid}"))
                    .bearer_auth(&token)
                    .send()
                    .await
                    .unwrap()
                    .text()
                    .await
                    .unwrap();
                assert!(!raw.contains(marker));
                let job: serde_json::Value = serde_json::from_str(&raw).unwrap();
                if job["state"] == "FAILED" {
                    assert_eq!(job["error"], "HTTP 404");
                    break;
                }
                sleep(Duration::from_millis(100)).await;
            }
        })
        .await
        .unwrap();
        let raw = client
            .get(format!("{base}/jobs?limit=100"))
            .bearer_auth(&token)
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap();
        assert!(!raw.contains(marker));
        assert!(raw.contains("HTTP 404"));
    }
    assert_eq!(fs::read(root.join("payload")).unwrap(), body.as_bytes());
    assert!(DaemonGuard::acquire(dir.path()).is_err());
    tx.send(true).unwrap();
    let report = timeout(Duration::from_secs(8), task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(report.completed, 1);
    assert_eq!(report.worker_errors, 0);
    assert_eq!(report.aborted, 0);
    api_task.abort();
    fixture_task.abort();
}
#[tokio::test]
async fn api_job_validation_reasons_and_retry_at() {
    let dir = tempfile::tempdir().unwrap();
    fs::set_permissions(dir.path(), fs::Permissions::from_mode(0o700)).unwrap();
    let root = dir.path().join("downloads");
    fs::create_dir(&root).unwrap();
    fs::set_permissions(&root, fs::Permissions::from_mode(0o700)).unwrap();
    let token = "b".repeat(64);
    let token_file = dir.path().join("token");
    fs::write(&token_file, &token).unwrap();
    fs::set_permissions(&token_file, fs::Permissions::from_mode(0o600)).unwrap();
    let guard = DaemonGuard::acquire(dir.path()).unwrap();
    let api = load_api(guard.database(), root.clone(), token_file).unwrap();
    let socket = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}/api/v1", socket.local_addr().unwrap());
    let api_task = tokio::spawn(async move {
        axum::serve(socket, router(api)).await.unwrap();
    });
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .unwrap();
    let bad = client
        .post(format!("{base}/jobs"))
        .bearer_auth(&token)
        .json(&serde_json::json!({
            "url":"http://127.0.0.1:1/file",
            "destination":"/etc/evil",
            "sha256":"0".repeat(64),
            "expected_size":1,
            "priority":0,
            "idempotency_key":"bad-dest"
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(bad.status(), 400);
    let bad: serde_json::Value = bad.json().await.unwrap();
    assert_eq!(bad["error"], "invalid job");
    assert!(bad["reason"].as_str().unwrap().contains("bare filename"));
    let ok = client
        .post(format!("{base}/jobs"))
        .bearer_auth(&token)
        .json(&serde_json::json!({
            "url":"http://127.0.0.1:1/file",
            "destination":"retry-fixture",
            "sha256":"0".repeat(64),
            "expected_size":1,
            "priority":0,
            "idempotency_key":"retry-fixture"
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(ok.status(), 202);
    let id = ok.json::<serde_json::Value>().await.unwrap()["id"]
        .as_str()
        .unwrap()
        .to_string();
    let before: serde_json::Value = client
        .get(format!("{base}/jobs/{id}"))
        .bearer_auth(&token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(before["retry_at"].is_null());
    let conn = rusqlite::Connection::open(guard.database()).unwrap();
    conn.execute(
        "UPDATE jobs SET state='RETRY_WAIT',updated_at=unixepoch()+120 WHERE id=?1",
        [&id],
    )
    .unwrap();
    drop(conn);
    for path in [format!("{base}/jobs/{id}"), format!("{base}/jobs")] {
        let raw = client
            .get(path)
            .bearer_auth(&token)
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap();
        let v: serde_json::Value = serde_json::from_str(&raw).unwrap();
        let entry = if v.is_array() {
            v.as_array()
                .unwrap()
                .iter()
                .find(|j| j["id"] == id)
                .unwrap()
        } else {
            &v
        };
        assert!(entry["retry_at"].as_i64().unwrap() > 0);
        assert_eq!(entry["retry_at"], entry["updated_at"]);
    }
    api_task.abort();
}
