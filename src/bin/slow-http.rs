use anyhow::Result;
use axum::{
    Router,
    body::{Body, Bytes},
    http::{HeaderMap, StatusCode, header},
    response::Response,
    routing::get,
};
use futures_util::stream;
use sha2::{Digest, Sha256};
use std::{convert::Infallible, sync::Arc, time::Duration};
use tokio::net::TcpListener;

const TOTAL: usize = 16 * 1024 * 1024;
const CHUNK: usize = 64 * 1024;
const INTERVAL_MS: u64 = 250;

async fn payload(headers: HeaderMap, data: Arc<Bytes>) -> Response {
    let total = data.len();

    let offset = match headers.get(header::RANGE) {
        None => 0,
        Some(value) => {
            let parsed = value
                .to_str()
                .ok()
                .and_then(|s| s.strip_prefix("bytes="))
                .and_then(|s| s.strip_suffix('-'))
                .and_then(|s| s.parse::<usize>().ok())
                .filter(|&n| n < total);

            match parsed {
                Some(n) => n,
                None => {
                    return Response::builder()
                        .status(StatusCode::RANGE_NOT_SATISFIABLE)
                        .header(header::CONTENT_RANGE, format!("bytes */{total}"))
                        .body(Body::empty())
                        .unwrap();
                }
            }
        }
    };

    let ranged = headers.contains_key(header::RANGE);

    println!("REQUEST offset={offset} ranged={ranged}");

    let chunks = stream::unfold((data, offset), |(data, pos)| async move {
        if pos >= data.len() {
            println!("TRANSFER STREAM COMPLETE");
            return None;
        }

        tokio::time::sleep(Duration::from_millis(INTERVAL_MS)).await;

        let end = (pos + CHUNK).min(data.len());

        let chunk = data.slice(pos..end);

        Some((Ok::<Bytes, Infallible>(chunk), (data, end)))
    });

    let mut response = Response::builder()
        .status(if ranged {
            StatusCode::PARTIAL_CONTENT
        } else {
            StatusCode::OK
        })
        .header(header::ACCEPT_RANGES, "bytes")
        .header(header::CONTENT_TYPE, "application/octet-stream")
        .header(header::CONTENT_LENGTH, (total - offset).to_string());

    if ranged {
        response = response.header(
            header::CONTENT_RANGE,
            format!("bytes {offset}-{}/{total}", total - 1),
        );
    }

    response.body(Body::from_stream(chunks)).unwrap()
}

#[tokio::main]
async fn main() -> Result<()> {
    let data = Arc::new(Bytes::from(
        (0..TOTAL).map(|n| (n % 251) as u8).collect::<Vec<u8>>(),
    ));

    let listener = TcpListener::bind("127.0.0.1:0").await?;

    println!("URL=http://{}/payload", listener.local_addr()?);

    println!("SIZE={}", data.len());

    println!("SHA256={}", hex::encode(Sha256::digest(data.as_ref())));

    let app = Router::new().route(
        "/payload",
        get(move |headers: HeaderMap| payload(headers, Arc::clone(&data))),
    );

    match tokio::time::timeout(
        Duration::from_secs(240),
        axum::serve(listener, app).into_future(),
    )
    .await
    {
        Ok(result) => result?,
        Err(_) => println!("SERVER TIME LIMIT REACHED"),
    }

    println!("=== END OF HTTP FIXTURE ===");

    Ok(())
}
