use super::super::app_key_tests::store_at;
use super::*;
use tokio::io::AsyncWriteExt;

// Exercise the real SDK against a scripted loopback object endpoint.
async fn endpoint(responses: Vec<String>) -> (S3ObjectStore, tokio::task::JoinHandle<Vec<String>>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let store = store_at(&format!("http://{}", listener.local_addr().unwrap()));
    let task = tokio::spawn(async move {
        let mut seen = Vec::new();
        for response in responses {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut data = Vec::new();
            while !data.ends_with(b"\r\n\r\n") {
                assert!(data.len() < 16384);
                data.push(socket.read_u8().await.unwrap());
            }
            let head = String::from_utf8(data).unwrap().to_lowercase();
            let len = head
                .lines()
                .find_map(|line| line.strip_prefix("content-length: "))
                .unwrap_or("0")
                .parse::<usize>()
                .unwrap();
            if head.contains("expect: 100-continue") {
                socket
                    .write_all(b"HTTP/1.1 100 Continue\r\n\r\n")
                    .await
                    .unwrap();
            }
            socket.read_exact(&mut vec![0; len]).await.unwrap();
            seen.push(head);
            socket
                .write_all(format!("HTTP/1.1 {response}").as_bytes())
                .await
                .unwrap();
            socket.shutdown().await.unwrap();
        }
        seen
    });
    (store, task)
}

fn source() -> Source {
    Source {
        path: "app-a/key".into(),
        revision: Revision::StrongTag("\"tag\"".into()),
        size: 4,
        digest: "digest".into(),
    }
}

#[tokio::test]
async fn source_is_scoped_bounded_and_tied_to_the_current_object_revision() {
    let head = |version: &str| {
        format!(
            "200 OK\r\nConnection: close\r\nContent-Length: 4\r\nx-amz-version-id: {version}\r\n\r\n"
        )
    };
    let (store, requests) = endpoint(vec![head("v1"), head("v2"), head("v3")]).await;
    let mut file = MediaFileMetadata {
        file_id: "photo".into(),
        file_size: 4,
        storage_bucket: Some("media".into()),
        storage_path: Some("app-a/key".into()),
        ..Default::default()
    };
    assert!(store.source("app-b", &file).await.is_err());
    let first = store.source("app-a", &file).await.unwrap();
    let second = store.source("app-a", &file).await.unwrap();
    assert_ne!(first.digest, second.digest);
    file.file_size = 5;
    assert!(store.source("app-a", &file).await.is_err());
    file.file_size = SOURCE_LIMIT as i64 + 1;
    assert_eq!(
        store.source("app-a", &file).await.unwrap_err().code(),
        Some(ErrorCode::ResourceExhausted)
    );
    assert_eq!(requests.await.unwrap().len(), 3);
    assert!(store.variants().is_none()); // no HTTPS signing endpoint
    assert!(!ObjectStoreSettings::default().private_image_variants);
}

#[tokio::test]
async fn versioned_get_or_strong_conditional_get_never_accepts_replacement() {
    assert!(revision(None, Some("W/\"tag\"")).is_err());
    assert!(revision(Some("null"), None).is_err());
    let response = |header: &str| {
        format!("200 OK\r\nConnection: close\r\nContent-Length: 4\r\n{header}\r\n\r\ndata")
    };
    let (store, requests) = endpoint(vec![
        response("ETag: \"tag\""),
        response("ETag: \"other\""),
        response("x-amz-version-id: v1"),
    ])
    .await;
    assert_eq!(store.read(&source()).await.unwrap(), b"data");
    assert!(store.read(&source()).await.is_err());
    let versioned = Source {
        revision: Revision::Version("v1".into()),
        ..source()
    };
    assert_eq!(store.read(&versioned).await.unwrap(), b"data");
    let seen = requests.await.unwrap();
    assert!(seen[0].contains("if-match: \"tag\""));
    assert!(seen[2].contains("versionid=v1"));
}

#[tokio::test]
async fn only_a_complete_winner_can_resolve_a_conditional_put_race() {
    let conflict =
        "412 Precondition Failed\r\nConnection: close\r\nContent-Length: 0\r\n\r\n".to_string();
    let head = format!(
        "200 OK\r\nConnection: close\r\nContent-Length: 4\r\nContent-Type: image/png\r\nCache-Control: no-store\r\nx-amz-meta-recipe: {RECIPE}\r\nx-amz-meta-source: digest\r\nx-amz-meta-width: 2560\r\nx-amz-meta-height: 1600\r\nx-amz-meta-source-width: 8001\r\nx-amz-meta-source-height: 5000\r\n\r\n"
    );
    let (store, requests) = endpoint(vec![
        conflict.clone(),
        head.clone(),
        conflict,
        head.replace("digest", "incorrect"),
        "404 Not Found\r\nConnection: close\r\nContent-Length: 0\r\n\r\n".into(),
        "403 Forbidden\r\nConnection: close\r\nContent-Length: 0\r\n\r\n".into(),
    ])
    .await;
    let output = || Rendered {
        details: Details {
            source_width: 8001,
            source_height: 5000,
            width: 2560,
            height: 1600,
            size: 4,
        },
        png: vec![0; 4].into(),
    };
    store.publish(&source(), output()).await.unwrap();
    assert!(store.publish(&source(), output()).await.is_err());
    assert!(store.inspect(&source()).await.unwrap().is_none());
    assert!(store.inspect(&source()).await.is_err());
    let seen = requests.await.unwrap();
    assert!(seen[0].contains("if-none-match: *"));
    assert!(seen[0].contains("cache-control: no-store"));
    assert!(seen[1].starts_with("head /media/private-image-variants/"));
    assert!(
        store_at("https://objects.test")
            .sign(&source(), output().details, Utc::now())
            .await
            .is_err()
    );
    let ticket = store_at("https://objects.test")
        .sign(
            &source(),
            output().details,
            Utc::now() + chrono::Duration::seconds(120),
        )
        .await
        .unwrap();
    let url = url::Url::parse(&ticket.url).unwrap();
    assert_eq!(url.path(), format!("/media/{}", key(&source())));
    assert!(
        url.query_pairs()
            .any(|(k, v)| k == "X-Amz-Expires" && v == "60")
    );
    assert!(
        url.query_pairs()
            .any(|(k, v)| k == "X-Amz-Signature" && !v.is_empty())
    );
}
