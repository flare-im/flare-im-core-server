use axum::http::Method;
use flare_api_gateway::bootstrap::public_routes;
use flare_im_core_protocol_grpc::flare::gateway::v1::route::{Audience, Auth, Response};

#[test]
fn message_image_variants_use_authenticated_application_media_routes() {
    use flare_im_core_protocol_grpc::flare::gateway::v1::route::{Kind, Scope};
    let routes = public_routes(false).unwrap();
    for (action, rpc, kind, budget, timeout) in [
        (
            "resolve",
            "ResolveMessageImageVariant",
            Kind::Query,
            "media_queries",
            5000,
        ),
        (
            "prepare",
            "PrepareMessageImageVariant",
            Kind::Command,
            "media_commands",
            15000,
        ),
    ] {
        let (binding, params) = routes
            .find(
                &[Audience::User],
                &Method::POST,
                &format!("/api/v1/medias/image-variants/{action}"),
            )
            .unwrap();
        assert_eq!(
            binding.rpc_path(),
            format!("/flare.media.v1.MediaUserService/{rpc}")
        );
        assert_eq!(binding.options.auth(), Auth::Required);
        assert_eq!(binding.options.scope(), Scope::App);
        assert_eq!(binding.options.kind(), kind);
        assert_eq!(binding.options.budget, budget);
        assert_eq!(binding.options.timeout_ms, timeout);
        assert_eq!(binding.options.max_body_bytes, 2048);
        let request = flare_im_server_runtime::gateway::transcode::decode_request(binding, &params, None,
            br#"{"file_id":"photo","conversation_id":"chat","message_seq":"9223372036854775806","profile":"IMAGE_VARIANT_CLIPBOARD_2560_V1"}"#).unwrap();
        let typed: flare_im_core_protocol_grpc::media::MessageImageVariantRequest =
            request.transcode_to().unwrap();
        assert_eq!((typed.message_seq, typed.profile), (i64::MAX - 1, 1));
    }
}

#[test]
fn public_descriptor_mounts_each_route_on_its_service_owner() {
    let routes = public_routes(true).expect("Core public descriptor");
    let expected = [
        (
            Method::POST,
            "/api/v1/auth/tokens",
            "ApplicationTokenService/Issue",
        ),
        (
            Method::POST,
            "/api/v1/auth/tokens/refresh",
            "ApplicationTokenService/Refresh",
        ),
        (
            Method::POST,
            "/api/v1/messages/send",
            "MessageUserService/Send",
        ),
        (
            Method::POST,
            "/api/v1/messages/events/custom",
            "MessageUserEventService/ExecuteCustomEvent",
        ),
        (
            Method::POST,
            "/api/v1/messages/recall",
            "MessageUserActionService/Recall",
        ),
        (
            Method::GET,
            "/api/v1/conversations",
            "ConversationUserService/List",
        ),
        (
            Method::GET,
            "/api/v1/conversations/participants",
            "ConversationUserService/ListParticipants",
        ),
        (
            Method::GET,
            "/api/v1/messages/readers",
            "MessageReadReceiptService/ListMessageReaders",
        ),
        (
            Method::POST,
            "/api/v1/messages/read-summaries",
            "MessageReadReceiptService/GetMessageReadSummaries",
        ),
        (
            Method::POST,
            "/api/v1/presence/users/watch",
            "OnlineUserService/WatchPresence",
        ),
        (
            Method::POST,
            "/api/v1/capabilities/dispatch",
            "CapabilityUserService/Dispatch",
        ),
        (
            Method::GET,
            "/api/v1/capabilities",
            "CapabilityUserService/ListCapabilities",
        ),
        (
            Method::PUT,
            "/api/v1/devices/device-a/push-token",
            "PushUserService/RegisterDeviceToken",
        ),
        (
            Method::POST,
            "/api/v1/push/receipts",
            "PushUserService/ReportReceipts",
        ),
        (
            Method::POST,
            "/api/v1/medias/uploads/initiate",
            "MediaUserService/InitiateDirectUpload",
        ),
        (
            Method::POST,
            "/api/v1/medias/uploads/complete",
            "MediaUserService/CompleteDirectUpload",
        ),
        (
            Method::POST,
            "/api/v1/medias/attachments/resolve",
            "MediaUserService/ResolveSdkMediaAttachments",
        ),
        (
            Method::GET,
            "/api/v1/medias/files/file-a",
            "MediaUserService/ServeFile",
        ),
    ];
    for (method, path, rpc) in expected {
        let (binding, _) = routes
            .find(&[Audience::User], &method, path)
            .unwrap_or_else(|| panic!("missing {method} {path}"));
        assert!(
            binding.rpc_path().ends_with(rpc),
            "{path}: {}",
            binding.rpc_path()
        );
        let expected_auth = if path.starts_with("/api/v1/auth/") {
            Auth::Public
        } else {
            Auth::Required
        };
        assert_eq!(binding.options.auth(), expected_auth, "{path}");
    }
    let (download, _) = routes
        .find(
            &[Audience::User],
            &Method::GET,
            "/api/v1/medias/files/file-a",
        )
        .expect("streaming download route");
    assert_eq!(download.options.response(), Response::HttpBodyStream);
}

#[test]
fn withdrawn_and_staff_routes_are_absent_from_the_public_catalog() {
    let routes = public_routes(false).expect("Core public descriptor");
    for path in [
        "/api/v1/medias/upload-file",
        "/api/v1/medias/multipart/initiate",
        "/api/v1/medias/multipart/chunk",
        "/api/v1/medias/multipart/complete",
        "/api/v1/medias/multipart/abort",
        "/api/v1/conversations/participants/manage",
        "/api/v1/capabilities/dispatch",
    ] {
        assert!(
            routes
                .find(&[Audience::User, Audience::Service], &Method::POST, path)
                .is_none(),
            "{path}"
        );
    }
    assert!(
        routes
            .bindings()
            .iter()
            .all(|route| route.options.audience() != Audience::Staff)
    );
}

#[test]
fn api_key_routes_bind_the_app_and_scope_to_the_rpc() {
    let routes = public_routes(false).expect("Core public descriptor");
    for (method, suffix, permission) in [
        (Method::GET, "participants", "platform.conversations.read"),
        (Method::POST, "system-messages", "platform.messages.send"),
    ] {
        let path = format!("/platform/v1/apps/app-a/conversations/group:one/{suffix}");
        let (binding, captures) = routes
            .find(&[Audience::Service], &method, &path)
            .unwrap_or_else(|| panic!("missing {method} {path}"));
        assert_eq!(binding.options.permission, permission);
        assert_eq!(binding.options.app_param, "app_id");
        assert!(
            captures
                .iter()
                .any(|(key, value)| key == "app_id" && value == "app-a")
        );
        assert!(routes.find(&[Audience::User], &method, &path).is_none());
    }
}

#[test]
fn attachment_batch_transcodes_exact_message_sequences() {
    use flare_im_core_protocol_grpc::media::ResolveSdkMediaAttachmentsRequest;
    use flare_im_server_runtime::gateway::transcode::{decode_request, encode_json};
    let routes = public_routes(true).expect("Core public descriptor");
    let (binding, params) = routes
        .find(
            &[Audience::User],
            &Method::POST,
            "/api/v1/medias/attachments/resolve",
        )
        .expect("attachment query route");
    let request = decode_request(binding, &params, None,
        br#"{"requests":[{"file_id":"file-a","conversation_id":"chat","message_seq":"9223372036854775806"},{"file_id":"file-b","conversation_id":"chat","message_seq":"7"}]}"#
    ).unwrap();
    let typed: ResolveSdkMediaAttachmentsRequest = request.transcode_to().unwrap();
    assert_eq!(typed.requests[0].message_seq, i64::MAX - 1);
    assert_eq!(typed.requests[1].message_seq, 7);
    let json = encode_json(&request).unwrap();
    assert_eq!(json["requests"][0]["message_seq"], "9223372036854775806");
    assert_eq!(json["requests"][1]["file_id"], "file-b");
}
