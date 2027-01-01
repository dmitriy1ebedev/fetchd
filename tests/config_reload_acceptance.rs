use fetchd_core::{
    api::{RuntimeConfig, load_api, router_runtime},
    daemon::{DaemonConfig, DaemonGuard},
    native_config,
    queue::{NewJob, Queue},
    scheduler::run_scheduler_observed,
};
use serde_json::json;
use sha2::{Digest, Sha256};
use std::{os::unix::fs::PermissionsExt, sync::Arc, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
    sync::{Semaphore, watch},
    time::{sleep, timeout},
};

#[tokio::test]
async fn reload_preserves_active_transfer_without_stalling_queue() {
    timeout(Duration::from_secs(45),async {
        let d=tempfile::tempdir().unwrap();
        let root=d.path().canonicalize().unwrap();
        std::fs::set_permissions(&root,std::fs::Permissions::from_mode(0o700)).unwrap();
        let state=root.join("state");
        std::fs::create_dir(&state).unwrap();
        std::fs::set_permissions(&state,std::fs::Permissions::from_mode(0o700)).unwrap();
        let guard=DaemonGuard::acquire(&state).unwrap();
        let db=guard.database();
        let mut q=Queue::open(&db).unwrap();
        let listener=TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr=listener.local_addr().unwrap();
        let body=Arc::new(vec![42u8;1024*1024]);
        let gate=Arc::new(Semaphore::new(0));
        let started=Arc::new(Semaphore::new(0));
        let (data,release,entered)=(body.clone(),gate.clone(),started.clone());
        let server=tokio::spawn(async move {
            loop {
                let (mut socket,_)=listener.accept().await.unwrap();
                let (data,release,entered)=(data.clone(),release.clone(),entered.clone());
                tokio::spawn(async move {
                    let mut header=Vec::new();
                    let mut byte=[0];
                    while !header.ends_with(b"\r\n\r\n"){
                        if socket.read_exact(&mut byte).await.is_err(){return;}
                        header.push(byte[0]);
                        if header.len()>16384{return;}
                    }
                    let request=String::from_utf8_lossy(&header);
                    let first=request.starts_with("GET /first ");
                    let head=request.starts_with("HEAD ");
                    socket.write_all(format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",data.len()).as_bytes()).await.unwrap();
                    if head{return;}
                    if first{
                        entered.add_permits(1);
                        release.acquire().await.unwrap().forget();
                    }
                    socket.write_all(&data).await.unwrap();
                });
            }
        });
        let add=|q:&mut Queue,key:&str|{
            q.add(&NewJob{
                url:format!("http://{addr}/{key}"),
                destination:root.join(key).to_string_lossy().into_owned(),
                sha256:Some(hex::encode(Sha256::digest(body.as_slice()))),
                expected_size:Some(body.len() as i64),
                priority:0,
                idempotency_key:key.into(),
            }).unwrap()
        };
        let first=add(&mut q,"first");
        let config=DaemonConfig{concurrency:1,poll_millis:100,..Default::default()};
        let (stop,shutdown)=watch::channel(false);
        let (reload,updates)=watch::channel(None);
        let (active_tx,mut active_rx)=watch::channel("revision-0".to_string());
        let task=tokio::spawn(run_scheduler_observed(guard,config.clone(),shutdown,updates,active_tx));
        started.acquire().await.unwrap().forget();
        assert_ne!(q.get(&first).unwrap().unwrap().state,"COMPLETED");
        let mut candidate=config.clone();
        candidate.concurrency=4;
        reload.send(Some((candidate,"revision-a".into()))).unwrap();
        timeout(Duration::from_secs(3),active_rx.wait_for(|r|r=="revision-a")).await.unwrap().unwrap();
        let second=add(&mut q,"second");
        let third=add(&mut q,"third");
        // Honest hot reload: new workers start immediately under the new limit; the active transfer is not preempted.
        timeout(Duration::from_secs(5),async {
            loop {
                if [&second,&third].iter().all(|id|q.get(id).unwrap().unwrap().state=="COMPLETED"){break;}
                sleep(Duration::from_millis(50)).await;
            }
        }).await.unwrap();
        assert_ne!(q.get(&first).unwrap().unwrap().state,"COMPLETED","active transfer must not be preempted");
        let mut latest=config;
        latest.concurrency=2;
        reload.send(Some((latest,"revision-b".into()))).unwrap();
        timeout(Duration::from_secs(3),active_rx.wait_for(|r|r=="revision-b")).await.unwrap().unwrap();
        gate.add_permits(1);
        loop{
            if [&first,&second,&third].iter().all(|id|q.get(id).unwrap().unwrap().state=="COMPLETED"){break;}
            sleep(Duration::from_millis(100)).await;
        }
        for key in ["first","second","third"]{
            assert_eq!(std::fs::read(root.join(key)).unwrap(),*body);
        }
        stop.send(true).unwrap();
        let report=task.await.unwrap().unwrap();
        assert_eq!(report.completed,3);
        assert_eq!(report.aborted,0);
        assert_eq!(report.worker_errors,0);
        server.abort();
    }).await.expect("reload acceptance deadline");
}

#[tokio::test]
async fn config_api_reports_honest_apply_mode_and_confirmed_reload() {
    timeout(Duration::from_secs(20), async {
        let d = tempfile::tempdir().unwrap();
        let root = d.path().canonicalize().unwrap();
        std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o700)).unwrap();
        let config_path = root.join("config.json");
        std::fs::write(&config_path, b"{}").unwrap();
        std::fs::set_permissions(&config_path, std::fs::Permissions::from_mode(0o600)).unwrap();
        let (config, revision) = native_config::load_runtime(&config_path).unwrap();
        let state = root.join("state");
        std::fs::create_dir(&state).unwrap();
        std::fs::set_permissions(&state, std::fs::Permissions::from_mode(0o700)).unwrap();
        let guard = DaemonGuard::acquire(&state).unwrap();
        let token = "a".repeat(64);
        let token_file = root.join("token");
        std::fs::write(&token_file, &token).unwrap();
        std::fs::set_permissions(&token_file, std::fs::Permissions::from_mode(0o600)).unwrap();
        let api = load_api(guard.database(), root.clone(), token_file).unwrap();
        let (reload_tx, reload_rx) = watch::channel(None);
        let (active_tx, active_rx) = watch::channel(revision.clone());
        let runtime = RuntimeConfig {
            path: Some(config_path.clone()),
            reload: reload_tx,
            active: active_rx,
        };
        let socket = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = socket.local_addr().unwrap();
        let server = tokio::spawn(async move {
            axum::serve(socket, router_runtime(api, runtime))
                .await
                .unwrap();
        });
        let (stop, shutdown) = watch::channel(false);
        let scheduler = tokio::spawn(run_scheduler_observed(
            guard, config, shutdown, reload_rx, active_tx,
        ));
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(5))
            .build()
            .unwrap();
        let base = format!("http://{addr}/api/v1/config");
        let active: serde_json::Value = client
            .get(format!("{base}/active"))
            .bearer_auth(&token)
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(active["active_revision"], revision);
        assert_eq!(active["pending"], false);
        assert_eq!(active["apply_mode"], "hot_reload");
        assert_eq!(active["restart_required"], false);

        let schema = native_config::schema();
        assert_eq!(schema["apply_mode"], "hot_reload");
        assert_eq!(schema["restart_required"], false);

        let next = native_config::set(&config_path, "concurrency", json!(3), &revision).unwrap();
        let expected = next["revision"].as_str().unwrap();
        let response = client
            .post(format!("{base}/reload"))
            .bearer_auth(&token)
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), reqwest::StatusCode::ACCEPTED);
        let value: serde_json::Value = response.json().await.unwrap();
        assert_eq!(value["requested_revision"], expected);
        assert_eq!(value["active_revision"], expected);
        assert_eq!(value["applied"], true);
        assert_eq!(value["apply_mode"], "hot_reload");
        let active: serde_json::Value = client
            .get(format!("{base}/active"))
            .bearer_auth(&token)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(active["active_revision"], expected);
        assert_eq!(active["requested_revision"], expected);
        assert_eq!(active["pending"], false);

        // Rollback metadata must also report hot reload honestly.
        let history = native_config::history(&config_path).unwrap();
        let id = history["entries"][0]["id"].as_str().unwrap();
        let rolled = native_config::rollback(&config_path, id, expected).unwrap();
        assert_eq!(rolled["revision"], revision);
        assert_eq!(rolled["apply_mode"], "hot_reload");
        assert_eq!(rolled["restart_required"], false);

        stop.send(true).unwrap();
        scheduler.await.unwrap().unwrap();
        server.abort();
    })
    .await
    .expect("config API deadline");
}
