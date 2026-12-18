use super::*;

fn live_store() -> S3ObjectStore {
    let endpoint = std::env::var("FLARE_CORE_MEDIA_TEST_S3_ENDPOINT")
        .expect("FLARE_CORE_MEDIA_TEST_S3_ENDPOINT");
    let parsed = url::Url::parse(&endpoint).expect("endpoint URL");
    assert!(
        parsed.scheme() == "http" && parsed.host_str() == Some("127.0.0.1"),
        "only a loopback store dedicated to this test"
    );
    let path = std::env::var("FLARE_CORE_MEDIA_TEST_S3_ENV_FILE")
        .expect("FLARE_CORE_MEDIA_TEST_S3_ENV_FILE");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(&path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600, "credential file must be 0600");
    }
    let text = std::fs::read_to_string(&path).unwrap();
    let value = |name: &str| {
        text.lines()
            .find_map(|line| line.strip_prefix(name)?.strip_prefix('='))
            .unwrap_or_else(|| panic!("{name} missing from the credential file"))
            .trim()
            .to_string()
    };
    let client = S3Client::from_conf(
        S3ConfigBuilder::new()
            .behavior_version(BehaviorVersion::latest())
            .region(Region::new("us-east-1"))
            .endpoint_url(&endpoint)
            .force_path_style(true)
            .credentials_provider(Credentials::new(
                value("RUSTFS_ACCESS_KEY"),
                value("RUSTFS_SECRET_KEY"),
                None,
                None,
                "live-store-test",
            ))
            .build(),
    );
    S3ObjectStore {
        variant_endpoint: Some(endpoint),
        presign_client: client.clone(),
        client,
        bucket: format!("media-live-{}", uuid::Uuid::new_v4().simple()),
        base_url: None,
        cdn_base_url: None,
        upload_prefix: Some("uploads".to_string()),
        bucket_root_prefix: Some("root".to_string()),
        force_path_style: true,
        presign_url_ttl_seconds: 60,
        use_presign: true,
    }
}

/// 经预签名地址 PUT，返回状态码与 ETag。
async fn put(url: &str, body: &[u8], content_type: Option<&str>) -> (u16, Option<String>) {
    let http = reqwest::Client::builder().no_proxy().build().unwrap();
    let mut request = http.put(url).body(body.to_vec());
    if let Some(content_type) = content_type {
        request = request.header("content-type", content_type);
    }
    let response = request.send().await.unwrap();
    let etag = response
        .headers()
        .get("etag")
        .and_then(|value| value.to_str().ok())
        .map(str::to_string);
    (response.status().as_u16(), etag)
}

#[tokio::test]
#[ignore = "requires FLARE_CORE_MEDIA_TEST_S3_ENDPOINT and FLARE_CORE_MEDIA_TEST_S3_ENV_FILE"]
async fn the_store_enforces_signed_lengths_and_reports_missing_objects_and_parts() {
    let store = live_store();
    S3ObjectStore::ensure_bucket_exists(&store.client, &store.bucket, "us-east-1")
        .await
        .unwrap();

    // 单次 PUT：长度不符被拒，按声明长度写入后 HEAD 报出该长度。
    let single = store.build_object_key_for("app-live", "single", "a.txt", "file");
    assert!(store.stat_object(&single).await.unwrap().is_none());
    let url = store
        .presign_put_object(&single, "text/plain", 3, 60)
        .await
        .unwrap();
    assert_eq!(put(&url, b"abcd", Some("text/plain")).await.0, 403);
    assert_eq!(put(&url, b"abc", Some("text/plain")).await.0, 200);
    let stat = store.stat_object(&single).await.unwrap().unwrap();
    assert_eq!(stat.size, Some(3));

    // 分片：每片签入自己的长度，长了短了都被拒。
    let merged = store.build_object_key_for("app-live", "merged", "b.bin", "file");
    let upload_id = store
        .create_multipart_upload(&merged, "application/octet-stream")
        .await
        .unwrap();
    let part_url = store
        .presign_upload_part(&merged, &upload_id, 1, 5, 60)
        .await
        .unwrap();
    assert_eq!(put(&part_url, b"123456", None).await.0, 403);
    assert_eq!(put(&part_url, b"1234", None).await.0, 403);
    let (status, etag) = put(&part_url, b"12345", None).await;
    assert_eq!(status, 200);
    let etag = etag.expect("part ETag");

    // 提交存储里没有的分片：参数错误，不是存储不可用。
    let made_up = [UploadedPartRecord {
        part_number: 1,
        etag: "\"00000000000000000000000000000000\"".to_string(),
        size: 5,
        sha256: None,
    }];
    let err = store
        .complete_multipart_upload(&merged, &upload_id, &made_up)
        .await
        .unwrap_err();
    assert_eq!(err.code(), Some(ErrorCode::InvalidParameter), "{err}");

    // 分片已提交、一片都没上传就完成：RustFS 回 NoSuchKey（不是 InvalidPart），同样是
    // 参数错误；随后中止这个上传。
    let untouched = store.build_object_key_for("app-live", "untouched", "u.bin", "file");
    let untouched_id = store
        .create_multipart_upload(&untouched, "application/octet-stream")
        .await
        .unwrap();
    let err = store
        .complete_multipart_upload(&untouched, &untouched_id, &made_up)
        .await
        .unwrap_err();
    assert_eq!(err.code(), Some(ErrorCode::InvalidParameter), "{err}");
    assert!(store.stat_object(&untouched).await.unwrap().is_none());
    store
        .abort_multipart_upload(&untouched, &untouched_id)
        .await
        .unwrap();

    let uploaded = [UploadedPartRecord {
        part_number: 1,
        etag,
        size: 5,
        sha256: None,
    }];
    store
        .complete_multipart_upload(&merged, &upload_id, &uploaded)
        .await
        .unwrap();
    let stat = store.stat_object(&merged).await.unwrap().unwrap();
    assert_eq!(stat.size, Some(5));
    // 已合并的上传再合并：存储回 NoSuchUpload，报参数错误而不是存储故障（领域层随后核对
    // 合并出的对象，补登记合并后登记失败的上传）。
    let err = store
        .complete_multipart_upload(&merged, &upload_id, &uploaded)
        .await
        .unwrap_err();
    assert_eq!(err.code(), Some(ErrorCode::InvalidParameter), "{err}");
    // 已合并的上传再 abort：幂等成功（回收任务依赖这一点）。
    store
        .abort_multipart_upload(&merged, &upload_id)
        .await
        .unwrap();

    // 零字节：签了长度 0 的地址只接受空体，HEAD 报 0。长度在签名里，空体也必须带
    // `Content-Length: 0`：reqwest 等客户端对空体不发这个头，存储按签名不符拒绝（403）。
    let empty = store.build_object_key_for("app-live", "empty", "e.txt", "file");
    let url = store
        .presign_put_object(&empty, "text/plain", 0, 60)
        .await
        .unwrap();
    assert_eq!(put(&url, b"x", Some("text/plain")).await.0, 403);
    assert_eq!(put(&url, b"", Some("text/plain")).await.0, 403);
    let http = reqwest::Client::builder().no_proxy().build().unwrap();
    let response = http
        .put(&url)
        .header("content-type", "text/plain")
        .header("content-length", "0")
        .body(Vec::new())
        .send()
        .await
        .unwrap();
    assert_eq!(response.status().as_u16(), 200);
    let stat = store.stat_object(&empty).await.unwrap().unwrap();
    assert_eq!(stat.size, Some(0));

    for key in [&single, &merged, &empty] {
        store.delete_object(key).await.unwrap();
        assert!(store.stat_object(key).await.unwrap().is_none());
    }
    // 删除不存在的对象同样成功（回收任务对没写过对象的分片会话照常删除）。
    store.delete_object(&merged).await.unwrap();
}
