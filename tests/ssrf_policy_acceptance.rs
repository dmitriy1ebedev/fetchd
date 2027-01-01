use std::{sync::Arc, time::Duration};

#[tokio::test]
async fn source_client_dns_and_redirect_policy_blocks_internal_targets() {
    let fixture = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = fixture.local_addr().unwrap();
    let server = tokio::spawn(async move {
        loop {
            let Ok((mut s, _)) = fixture.accept().await else {
                break;
            };
            tokio::spawn(async move {
                use tokio::io::{AsyncReadExt, AsyncWriteExt};
                let mut buf = vec![0; 4096];
                let _ = s.read(&mut buf).await;
                let body = b"ssrf-fixture";
                let head = format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    body.len()
                );
                let _ = s.write_all(head.as_bytes()).await;
                let _ = s.write_all(body).await;
            });
        }
    });

    let client = fetchd_core::credentials::apply_source_policy(
        // Hermetic: never route through an ambient HTTP(S)_PROXY, otherwise the
        // loopback target could be reached via the proxy instead of the DNS policy.
        reqwest::Client::builder()
            .timeout(Duration::from_secs(5))
            .no_proxy(),
    )
    .build()
    .unwrap();
    let target = format!("http://localhost:{}/file", addr.port());

    unsafe {
        std::env::set_var("FETCHD_NETWORK_MODE", "trusted-agent");
        std::env::remove_var("FETCHD_ALLOWED_SOURCE_HOSTS");
    }
    let blocked = client.get(&target).send().await;
    assert!(
        blocked.is_err(),
        "trusted-agent must block hostname resolving to loopback"
    );

    unsafe {
        std::env::set_var("FETCHD_ALLOWED_SOURCE_HOSTS", "localhost");
    }
    let allowed = client.get(&target).send().await.unwrap();
    assert_eq!(allowed.status(), reqwest::StatusCode::OK);

    unsafe {
        std::env::remove_var("FETCHD_ALLOWED_SOURCE_HOSTS");
        std::env::remove_var("FETCHD_NETWORK_MODE");
    }

    // Redirect from a public origin to a private target is rejected by the policy layer.
    let public = reqwest::Url::parse("https://example.org/file").unwrap();
    let loopback = reqwest::Url::parse(&format!("http://127.0.0.1:{}/file", addr.port())).unwrap();
    assert!(!fetchd_core::credentials::redirect_allowed(
        std::slice::from_ref(&public),
        &loopback
    ));

    let _keep = Arc::new(());
    server.abort();
}
