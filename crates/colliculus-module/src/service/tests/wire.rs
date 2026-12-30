use super::*;
use crate::describe::EngineCatalog;
use sha2::{Digest, Sha256};
use std::{path::PathBuf, process::Stdio, time::Duration};
use subc_protocol::{decode_header, Flags, Frame, FrameType, Priority, HEADER_LEN};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    process::{Child, Command},
    time::timeout,
};

const CHILD: &str = "service::tests::wire::supervised_child";

async fn live_publisher(
    advertised: bool,
) -> (
    super::super::LivePublisher,
    TcpStream,
    tokio::task::JoinHandle<Result<(), subc_client_rs::SubcModuleError>>,
) {
    let recording = Arc::new(Recording::default());
    let handler = assembly(&recording);
    let ops: &[_] = if advertised {
        &["catalog.update_role_declarations"]
    } else {
        &[]
    };
    let (handle, stream, serving, _) = serve_handler(handler, ops).await;
    let publisher = super::super::LivePublisher::default();
    publisher.set_handle(handle);
    (publisher, stream, serving)
}

async fn serve_handler(
    handler: Handler,
    ops: &[&str],
) -> (
    subc_client_rs::ModuleHandle,
    TcpStream,
    tokio::task::JoinHandle<Result<(), subc_client_rs::SubcModuleError>>,
    Frame,
) {
    serve_module(handler.manifest().unwrap(), handler, ops, &[]).await
}

async fn serve_module(
    manifest: subc_protocol::manifest::ModuleManifest,
    handler: impl ModuleHandler,
    ops: &[&str],
    capabilities: &[&str],
) -> (
    subc_client_rs::ModuleHandle,
    TcpStream,
    tokio::task::JoinHandle<Result<(), subc_client_rs::SubcModuleError>>,
    Frame,
) {
    use subc_client_rs::ServeOptions;
    let daemon = Daemon::new().await;
    let connecting = tokio::spawn({
        let path = daemon.path.clone();
        async move {
            ServeOptions::default()
                .serve_with_handle(&path, manifest, handler)
                .await
                .unwrap()
                .unwrap()
        }
    });
    let (mut stream, _) = daemon.accept().await;
    let hello = read_frame(&mut stream).await;
    assert_eq!(hello.header.ty, FrameType::Hello);
    write_frame(&mut stream, FrameType::HelloAck, 0, hello.header.corr, json!({
        "negotiated_ver":subc_protocol::PROTOCOL_VERSION, "subc_ops":ops, "subc_capabilities":capabilities,
    })).await;
    let (handle, serving) = connecting.await.unwrap();
    (handle, stream, tokio::spawn(serving), hello)
}

#[tokio::test]
async fn federated_route_bind_keeps_opener_principal_and_captures_device() {
    const SUMS: &str = include_str!("../../../test-vectors/route-bind-federated-v1/SHA256SUMS");
    let vectors: [(&str, &[u8]); 2] = [
        (
            "module_control_request_route_bind_with_federated_scope.json",
            include_bytes!("../../../test-vectors/route-bind-federated-v1/module_control_request_route_bind_with_federated_scope.json"),
        ),
        (
            "module_control_request_route_bind_with_federated_scope_agent_claim.json",
            include_bytes!("../../../test-vectors/route-bind-federated-v1/module_control_request_route_bind_with_federated_scope_agent_claim.json"),
        ),
    ];
    let mut sums = String::new();
    for (name, bytes) in vectors {
        sums.push_str(&format!("{:x}  {name}\n", Sha256::digest(bytes)));
        let handler = assembly(&Arc::new(Recording::default()));
        handler.recover().await.unwrap();
        let (_handle, mut stream, serving, _) = serve_handler(handler.clone(), &[]).await;
        write_bytes(
            &mut stream,
            FrameType::Request,
            0,
            10,
            false,
            bytes.to_vec(),
        )
        .await;
        assert_eq!(read_frame(&mut stream).await.header.ty, FrameType::Response);
        assert_eq!(
            handler.bound_attribution(42, 7),
            Some((
                "reserved:callosum".into(),
                Some(UsageDevice::new(
                    "phone".into(),
                    "0123456789abcdef0123456789abcdef".into(),
                    "pairing:phone-7".into(),
                    "Example Phone".into(),
                )),
            )),
            "{name}",
        );
        drop(stream);
        serving.await.unwrap().unwrap();
    }
    assert_eq!(SUMS, sums);
}

/// The daemon's recorded bind request: a route the Alfonso desktop app opened
/// carries `operator_app` beside principal `direct`, and the handler keeps
/// that mark for the route's later requests.
#[tokio::test]
async fn operator_app_bind_marks_the_route_as_the_desktop_app() {
    const SUMS: &str = include_str!("../../../test-vectors/route-bind-operator-app-v1/SHA256SUMS");
    const NAME: &str = "module_control_request_route_bind_with_operator_app.json";
    let bytes: &[u8] = include_bytes!(
        "../../../test-vectors/route-bind-operator-app-v1/module_control_request_route_bind_with_operator_app.json"
    );
    assert_eq!(SUMS, format!("{:x}  {NAME}\n", Sha256::digest(bytes)));
    let mut unstamped: Value = serde_json::from_slice(bytes).unwrap();
    unstamped.as_object_mut().unwrap().remove("operator_app");
    for (bind, expected) in [
        (bytes.to_vec(), true),
        (serde_json::to_vec(&unstamped).unwrap(), false),
    ] {
        let handler = assembly(&Arc::new(Recording::default()));
        handler.recover().await.unwrap();
        let (_handle, mut stream, serving, _) = serve_handler(handler.clone(), &[]).await;
        write_bytes(&mut stream, FrameType::Request, 0, 10, false, bind).await;
        assert_eq!(read_frame(&mut stream).await.header.ty, FrameType::Response);
        assert_eq!(handler.bound_desktop_app(42, 7), Some(expected));
        assert_eq!(handler.bound_attribution(42, 7).unwrap().0, "direct");
        drop(stream);
        serving.await.unwrap().unwrap();
    }
}

#[tokio::test]
async fn live_sdk_publisher_sends_full_map_and_retries_daemon_rejection() {
    use super::super::{EngineSetPublisher, PublishResult};
    let (publisher, mut stream, serving) = live_publisher(true).await;
    let catalog = EngineCatalog::from_engines(vec![crate::describe::engines()[0].clone()]);
    let expected = json!({"op":"catalog.update_role_declarations", "role_declarations":{
        "media-provider/v1":catalog.facts,
        // The update replaces the whole map, so it must carry the routing names too.
        "routing/v1":super::expected_consumer_slot(),
    }});
    let (result, ()) = tokio::join!(publisher.publish(&catalog, None), async {
        let update = read_frame(&mut stream).await;
        assert_eq!(update.header.ty, FrameType::Request);
        assert_eq!(update.header.channel, 0);
        assert_eq!(
            serde_json::from_slice::<Value>(&update.body).unwrap(),
            expected
        );
        write_frame(
            &mut stream,
            FrameType::Error,
            0,
            update.header.corr,
            json!({"code":"invalid_role_declarations", "message":"invented rejection"}),
        )
        .await;
    });
    assert_eq!(result, PublishResult::Retry);
    let (result, ()) = tokio::join!(publisher.publish(&catalog, None), async {
        let update = read_frame(&mut stream).await;
        assert_eq!(
            serde_json::from_slice::<Value>(&update.body).unwrap(),
            expected
        );
        write_frame(
            &mut stream,
            FrameType::Response,
            0,
            update.header.corr,
            json!({"op":"catalog.update_role_declarations"}),
        )
        .await;
    });
    assert_eq!(result, PublishResult::Accepted);
    drop(stream);
    serving.await.unwrap().unwrap();
    assert_eq!(
        publisher
            .publish(&EngineCatalog::from_engines(vec![]), None)
            .await,
        PublishResult::Retry
    );
}

#[cfg(feature = "test-fakes")]
#[tokio::test]
async fn fully_keyed_and_priced_role_declarations_fit_daemon_budget() {
    use super::super::{EngineSetPublisher, LivePublisher, PublishResult};
    use subc_protocol::manifest::{
        validate_hello_role_declarations, validate_role_declarations_value,
        MAX_ROLE_DECLARATIONS_BYTES,
    };

    fn check_budget(path: &str, declarations: &Value) {
        let bytes = serde_json::to_vec(declarations).unwrap().len();
        assert!(
            bytes <= MAX_ROLE_DECLARATIONS_BYTES,
            "{path}: {bytes} compact JSON bytes exceed the {MAX_ROLE_DECLARATIONS_BYTES}-byte role declaration cap"
        );
        let percent = 100.0 * bytes as f64 / MAX_ROLE_DECLARATIONS_BYTES as f64;
        eprintln!("{path}: {bytes} / {MAX_ROLE_DECLARATIONS_BYTES} compact JSON bytes ({percent:.1}%); {} bytes of headroom", MAX_ROLE_DECLARATIONS_BYTES - bytes);
    }

    let (handler, catalog) = super::super::sets::fully_declared_handler().await;
    let (handle, mut stream, serving, hello) =
        serve_handler(handler, &["catalog.update_role_declarations"]).await;
    let hello: Value = serde_json::from_slice(&hello.body).unwrap();
    let declarations = &hello["manifest"]["role_declarations"];
    let media = &declarations["media-provider/v1"];
    assert_eq!(media["engines"], json!(catalog.facts.engines));
    assert_eq!(
        media["preferred"],
        json!([
            {"kind":"transcribe","provider":"local","model":"parakeet-tdt-0.6b-v3"},
            {"kind":"transcribe","provider":"local","model":"qwen3-asr-1.7b"},
        ])
    );
    for (model, count) in [("parakeet-tdt-0.6b-v3", 25), ("qwen3-asr-1.7b", 30)] {
        let engine = media["engines"]
            .as_array()
            .unwrap()
            .iter()
            .find(|engine| engine["local"] == true && engine["model"] == model)
            .unwrap();
        assert_eq!(engine["languages"].as_array().unwrap().len(), count);
    }
    check_budget("HELLO", declarations);
    validate_hello_role_declarations(&hello).unwrap();

    let publisher = LivePublisher::default();
    publisher.set_handle(handle);
    let (result, ()) = tokio::join!(publisher.publish(&catalog, None), async {
        let update = read_frame(&mut stream).await;
        assert_eq!(update.header.ty, FrameType::Request);
        assert_eq!(update.header.channel, 0);
        let body: Value = serde_json::from_slice(&update.body).unwrap();
        assert_eq!(body["op"], "catalog.update_role_declarations");
        let updated = &body["role_declarations"];
        check_budget("catalog.update_role_declarations", updated);
        validate_role_declarations_value(Some(updated)).unwrap();
        assert_eq!(updated, declarations);
        write_frame(
            &mut stream,
            FrameType::Response,
            0,
            update.header.corr,
            json!({"op":"catalog.update_role_declarations"}),
        )
        .await;
    });
    assert_eq!(result, PublishResult::Accepted);
    let online = crate::config::ONLINE_VOICE_MODELS[0].0;
    let online_catalog = EngineCatalog::from_engines(
        catalog
            .facts
            .engines
            .into_iter()
            .filter(|engine| !engine.local || engine.model == "qwen3-asr-1.7b")
            .collect(),
    );
    let (result, ()) = tokio::join!(publisher.publish(&online_catalog, Some(online)), async {
        let update = read_frame(&mut stream).await;
        assert_eq!(update.header.ty, FrameType::Request);
        let body: Value = serde_json::from_slice(&update.body).unwrap();
        assert_eq!(body["op"], "catalog.update_role_declarations");
        let updated = &body["role_declarations"];
        check_budget("online voice message model update", updated);
        validate_role_declarations_value(Some(updated)).unwrap();
        assert_eq!(updated["media-provider/v1"]["preferred"], json!([]));
        assert_eq!(
            updated["routing/v1"]["consumers"][0]["ladder"][0],
            online.route()
        );
        write_frame(
            &mut stream,
            FrameType::Response,
            0,
            update.header.corr,
            json!({"op":"catalog.update_role_declarations"}),
        )
        .await;
    });
    assert_eq!(result, PublishResult::Accepted);
    drop(stream);
    serving.await.unwrap().unwrap();
}

enum CallModelUpdate {
    Default,
    Accepted,
    Unsupported,
    Refused,
}

async fn managed_call_model_start(scenario: CallModelUpdate) {
    use crate::config::Applied;
    use subc_client_rs::config::{ConfigStatus, ConfigView};

    let advertised = !matches!(scenario, CallModelUpdate::Unsupported);
    let update_expected = matches!(
        scenario,
        CallModelUpdate::Accepted | CallModelUpdate::Refused
    );
    let catalog = crate::describe::EngineCatalog::default();
    let recording = Arc::new(Recording::default());
    let ops: &[_] = if advertised {
        &["catalog.update_role_declarations"]
    } else {
        &[]
    };
    let (handle, mut stream, serving, hello) = serve_handler(assembly(&recording), ops).await;
    let hello: Value = serde_json::from_slice(&hello.body).unwrap();
    assert_eq!(
        hello["manifest"]["role_declarations"]["routing/v1"],
        expected_consumer_slot()
    );

    let publisher = Arc::new(LivePublisher::default());
    publisher.set_handle(handle.clone());
    let applied = Applied::default();
    let view = |effective| {
        ConfigView::new(
            1,
            effective,
            Default::default(),
            vec![],
            ConfigStatus::Active,
        )
    };
    let gemini = || view(json!({"call_model":"google/gemini-live-1"}));
    let startup = applied.apply(
        if matches!(scenario, CallModelUpdate::Default) {
            view(json!({}))
        } else {
            gemini()
        },
        |config| async {
            let handler = Handler::with_realtime(
                recording_services(&recording, Arc::new(SystemClock)),
                crate::describe::EngineCatalog::default(),
                crate::realtime::Lane::new(std::num::NonZeroUsize::MIN),
                recording.clone(),
            )
            .with_call_model(config.call_model);
            handler
                .recover_managed(handle, &publisher, &catalog)
                .await
                .unwrap();
            handler
        },
    );
    tokio::pin!(startup);
    tokio::select! {
        result = &mut startup => {
            assert!(!update_expected, "reported ready without a routing update");
            result.unwrap();
        }
        frame = read_frame(&mut stream) => {
            assert!(update_expected, "sent a routing update without a changed ladder and support");
            assert!(applied.get().is_none(), "reported ready before the catalog reply");
            let body: Value = serde_json::from_slice(&frame.body).unwrap();
            assert_eq!(body, json!({"op":"catalog.update_role_declarations", "role_declarations":{
                "media-provider/v1":catalog.facts,
                "routing/v1":expected_gemini_consumer_slot("google/gemini-live-1"),
            }}));
            let (ty, reply) = if matches!(scenario, CallModelUpdate::Accepted) {
                (FrameType::Response, json!({"op":"catalog.update_role_declarations"}))
            } else {
                (FrameType::Error, json!({"code":"invalid_role_declarations", "message":"invented rejection"}))
            };
            write_frame(&mut stream, ty, 0, frame.header.corr, reply).await;
            startup.await.unwrap();
        }
    }

    let running = applied.get().expect("module still serves after startup");
    let health = running.health_answer().await;
    let (report, causes) = health.into_parts();
    let cause = causes.as_ref().map(|causes| causes.first().code.as_str());
    assert_eq!(
        cause,
        match scenario {
            CallModelUpdate::Unsupported => Some("call_model_needs_update"),
            CallModelUpdate::Refused => Some("call_model_not_ready"),
            _ => None,
        }
    );
    let health = report;
    let expected_health_code = match scenario {
        CallModelUpdate::Unsupported => Some("call_model_update_unsupported"),
        CallModelUpdate::Refused => Some("call_model_update_unconfirmed"),
        _ => None,
    };
    if let Some(code) = expected_health_code {
        assert_eq!(health.status, HealthStatus::Degraded);
        let detail = health.detail.unwrap();
        assert!(detail.contains(code));
        assert!(!detail.contains("invented rejection"));
    } else {
        assert_eq!(health.status, HealthStatus::Ok);
    }
    // This module has no calls to give, but says so only when it gets that far.
    let token = || async {
        let request = json!({"call_id":"invented-call", "agent_id":"invented-agent",
            "purpose":"voice_front", "model":"gpt-live-transcribe",
            "decision_id":"invented-decision"});
        running
            .dispatch("owner", "realtime.token", request, None)
            .await
            .unwrap_err()
    };
    let refused = token().await;
    if let Some(code) = expected_health_code {
        assert_eq!(refused.code, "engine_unavailable");
        assert_eq!(refused.detail.members["reason"], code);
    } else {
        assert_eq!(refused.code, "unsupported");
    }

    let expected = if matches!(scenario, CallModelUpdate::Default) {
        expected_consumer_slot()
    } else {
        expected_gemini_consumer_slot("google/gemini-live-1")
    };
    let live = serde_json::to_value(running.manifest().unwrap()).unwrap();
    assert_eq!(live["role_declarations"]["routing/v1"], expected);

    if matches!(scenario, CallModelUpdate::Default) {
        let changed = applied.apply(gemini(), |_| async {
            panic!("a running module must restart")
        });
        assert!(changed.await.unwrap_err()[0].contains("restart"));
    }
    if advertised {
        let one = EngineCatalog::from_engines(vec![crate::describe::engines()[0].clone()]);
        let (result, ()) = tokio::join!(publisher.publish(&one, None), async {
            let frame = read_frame(&mut stream).await;
            let body: Value = serde_json::from_slice(&frame.body).unwrap();
            assert_eq!(
                body,
                json!({"op":"catalog.update_role_declarations", "role_declarations":{
                    "media-provider/v1":one.facts,
                    "routing/v1":expected,
                }})
            );
            write_frame(
                &mut stream,
                FrameType::Response,
                0,
                frame.header.corr,
                json!({"op":"catalog.update_role_declarations"}),
            )
            .await;
        });
        assert_eq!(result, PublishResult::Accepted);
        assert_eq!(running.health().await.status, HealthStatus::Ok);
        assert_eq!(token().await.code, "unsupported");
    } else {
        assert_eq!(
            publisher
                .publish(&EngineCatalog::from_engines(vec![]), None)
                .await,
            PublishResult::NotSupported
        );
        assert_eq!(token().await.code, "engine_unavailable");
    }
    drop(stream);
    serving.await.unwrap().unwrap();
}

#[tokio::test]
async fn managed_default_call_model_does_not_update_routing() {
    managed_call_model_start(CallModelUpdate::Default).await;
}

#[tokio::test]
async fn managed_gemini_call_model_updates_before_ready_and_survives_refresh() {
    managed_call_model_start(CallModelUpdate::Accepted).await;
}

#[tokio::test]
async fn calls_are_refused_while_the_chosen_model_cannot_be_announced() {
    managed_call_model_start(CallModelUpdate::Unsupported).await;
}

#[tokio::test]
async fn calls_are_refused_until_the_chosen_model_is_announced() {
    managed_call_model_start(CallModelUpdate::Refused).await;
}

#[tokio::test]
async fn live_sdk_publisher_sends_nothing_without_hello_ack_operation() {
    use super::super::{EngineSetPublisher, PublishResult};
    let (publisher, mut stream, serving) = live_publisher(false).await;
    assert_eq!(
        publisher
            .publish(&EngineCatalog::from_engines(vec![]), None)
            .await,
        PublishResult::NotSupported
    );
    // A control response is a wire barrier: an accidentally sent update would
    // be read here instead of the response, even with no data-plane callers.
    let report = health(&mut stream).await;
    assert!(report["status"].is_string());
    drop(stream);
    serving.await.unwrap().unwrap();
}

/// Answers the transport's catalog read with the given routing providers.
async fn answer_catalog(socket: &mut TcpStream, providers: &[&str]) {
    let read = read_peer_frame(socket).await;
    let body: Value = serde_json::from_slice(&read.body).unwrap();
    assert_eq!(body["op"], "catalog.list");
    write_catalog(socket, read.header.corr, providers).await;
}

async fn write_catalog(socket: &mut TcpStream, corr: u64, providers: &[&str]) {
    let modules: Vec<Value> = providers
        .iter()
        .map(|id| {
            json!({"module_id": id, "roles": [], "control_ops": [], "nonce_verified": true,
                   "capabilities": {"provides": ["routing/v1"]}})
        })
        .collect();
    write_frame(
        socket,
        FrameType::Response,
        0,
        corr,
        json!({"op":"catalog.list", "generation": 1, "modules": modules, "subc_ops": []}),
    )
    .await;
}

async fn context_head_call(
    inputs: &crate::context::SubcContextInputs,
    method: &str,
) -> Result<Value, crate::peers::PeerError> {
    use crate::peers::ContextInputs;
    let params = json!({"agent_id":"agent-a"});
    match method {
        "runner_head.locate" => inputs.runner_head_locate(params).await,
        "head_reader.end" => inputs.head_reader_end(params).await,
        "head_reader.board" => inputs.head_reader_board(params).await,
        _ => panic!("unexpected head method"),
    }
}

#[tokio::test]
async fn voice_reply_admission_reads_the_current_verified_orchestrator() {
    use subc_client_rs::{ConsumerOptions, SubcConsumer};

    let daemon = Daemon::new().await;
    let (consumer, accepted) = tokio::join!(
        SubcConsumer::connect(&daemon.path, ConsumerOptions::default()),
        daemon.accept()
    );
    let (mut socket, _) = accepted;
    let catalog = super::super::routing_transport::DaemonCatalog(Arc::new(consumer.unwrap()));
    let handler =
        assembly(&Arc::new(Recording::default())).with_orchestrator_catalog(Arc::new(catalog));
    let sample: Value = serde_json::from_str(include_str!(
        "../../../test-vectors/prefrontal-voice-handoff-v1/voice-reply-no-call.json"
    ))
    .unwrap();
    for (generation, allowed) in [(1, true), (2, false)] {
        let (answer, ()) = tokio::join!(
            handler.dispatch(
                "reserved:renamed-orchestrator",
                "voice_front.reply",
                sample["request"]["params"].clone(),
                None
            ),
            async {
                let read = read_frame(&mut socket).await;
                let body: Value = serde_json::from_slice(&read.body).unwrap();
                assert_eq!(body["op"], "catalog.list");
                write_frame(&mut socket, FrameType::Response, 0, read.header.corr, json!({
                    "op":"catalog.list", "generation":generation, "subc_ops":[], "modules":[
                        {"module_id":"renamed-orchestrator", "roles":[], "control_ops":[],
                         "nonce_verified":allowed, "capabilities":{"provides":["agent-orchestrator/v1"]}},
                        {"module_id":"replacement-orchestrator", "roles":[], "control_ops":[],
                         "nonce_verified":!allowed,
                         "capabilities":{"provides":["agent-orchestrator/v1"]}}
                    ]
                })).await;
            }
        );
        if allowed {
            assert_eq!(answer.unwrap(), sample["reply"]["result"]);
        } else {
            assert_eq!(answer.unwrap_err().code, "not_allowed");
        }
    }
}

#[tokio::test]
async fn prefrontal_head_routes_follow_the_verified_capability_under_either_name() {
    use crate::context::SubcContextInputs;
    use subc_client_rs::{CallOptions, ConsumerOptions, SubcConsumer};
    for module in ["prefrontal", "prefrontal-core"] {
        let daemon = Daemon::new().await;
        let (consumer, accepted) = tokio::join!(
            SubcConsumer::connect(&daemon.path, ConsumerOptions::default()),
            daemon.accept()
        );
        let consumer = Arc::new(consumer.unwrap());
        let (mut socket, _) = accepted;
        let inputs = SubcContextInputs::new(
            consumer.clone(),
            CallOptions {
                role_versions: Some(std::collections::BTreeMap::from([(
                    "other-role".into(),
                    "v2".into(),
                )])),
                ..CallOptions::default()
            },
            Duration::from_secs(2),
        );
        let methods = ["runner_head.locate", "head_reader.end", "head_reader.board"];
        let task = tokio::spawn(async move {
            for method in methods {
                assert_eq!(
                    context_head_call(&inputs, method).await.unwrap(),
                    json!({"result":method})
                );
            }
        });
        let catalog = read_frame(&mut socket).await;
        let body: Value = serde_json::from_slice(&catalog.body).unwrap();
        assert_eq!(body["op"], "catalog.list");
        write_frame(
            &mut socket,
            FrameType::Response,
            0,
            catalog.header.corr,
            json!({"op":"catalog.list", "generation":1, "subc_ops":[], "modules":[
                {"module_id":module, "roles":[], "control_ops":[], "nonce_verified":true,
                 "capabilities":{"provides":["agent-orchestrator/v1"]}},
                {"module_id":"impostor", "roles":[], "control_ops":[], "nonce_verified":false,
                 "capabilities":{"provides":["agent-orchestrator/v1"]}},
                {"module_id":"striatum", "roles":[], "control_ops":[], "nonce_verified":true,
                 "capabilities":{"provides":["routing/v1"]}}
            ]}),
        )
        .await;
        let open = read_frame(&mut socket).await;
        let body: Value = serde_json::from_slice(&open.body).unwrap();
        assert_eq!(body["op"], "route.open");
        assert_eq!(
            body["target"],
            json!({"kind":"management_surface", "module_id":module})
        );
        assert_eq!(
            body["identity"],
            json!({"harness":"colliculus", "session":"context"})
        );
        assert_eq!(body["role_versions"], json!({"other-role":"v2"}));
        write_frame(
            &mut socket,
            FrameType::Response,
            0,
            open.header.corr,
            json!({"op":"route.open", "route_channel":33, "route_epoch":1}),
        )
        .await;
        for method in methods {
            let request = read_frame(&mut socket).await;
            assert_eq!(request.header.channel, 33);
            assert_eq!(
                serde_json::from_slice::<Value>(&request.body).unwrap(),
                json!({"method":method, "params":{"agent_id":"agent-a"}})
            );
            write_frame(
                &mut socket,
                FrameType::Response,
                33,
                request.header.corr,
                json!({"result":method}),
            )
            .await;
        }
        task.await.unwrap();
        consumer.close().await;
    }
}

#[tokio::test]
async fn prefrontal_head_routes_call_no_one_without_one_verified_provider() {
    use crate::{context::SubcContextInputs, peers::PeerError};
    use subc_client_rs::{CallOptions, ConsumerOptions, SubcConsumer};
    for providers in [
        vec![],
        vec![("prefrontal", true), ("prefrontal-core", true)],
        vec![("prefrontal", false)],
    ] {
        for method in ["runner_head.locate", "head_reader.end", "head_reader.board"] {
            let daemon = Daemon::new().await;
            let (consumer, accepted) = tokio::join!(
                SubcConsumer::connect(&daemon.path, ConsumerOptions::default()),
                daemon.accept()
            );
            let consumer = Arc::new(consumer.unwrap());
            let (mut socket, _) = accepted;
            let inputs = SubcContextInputs::new(
                consumer.clone(),
                CallOptions::default(),
                Duration::from_secs(1),
            );
            let mut task = tokio::spawn(async move { context_head_call(&inputs, method).await });
            let modules: Vec<Value> = providers
                .iter()
                .map(|(module, verified)| {
                    json!({
                        "module_id":module, "roles":[], "control_ops":[], "nonce_verified":verified,
                        "capabilities":{"provides":["agent-orchestrator/v1"]}
                    })
                })
                .collect();
            // Answer SDK capability probes while the call is live, so a bad
            // route cannot hide behind a probe waiting until head_timeout.
            // Catalog retries are allowed, but opening any peer is not.
            let result = loop {
                tokio::select! {
                    biased;
                    catalog = read_frame(&mut socket) => {
                        let body: Value = serde_json::from_slice(&catalog.body).unwrap();
                        assert_eq!(body["op"], "catalog.list", "unexpected peer call: {body}");
                        write_frame(
                            &mut socket,
                            FrameType::Response,
                            0,
                            catalog.header.corr,
                            json!({"op":"catalog.list", "generation":1, "subc_ops":[], "modules":modules}),
                        )
                        .await;
                    },
                    result = &mut task => break result.unwrap(),
                }
            };
            assert!(matches!(result, Err(PeerError::Unavailable)));
            // The call has ended; any route opened despite the catalog refusal
            // would already be buffered on the daemon connection.
            assert!(timeout(Duration::from_millis(20), read_frame(&mut socket))
                .await
                .is_err());
            consumer.close().await;
        }
    }
}

#[tokio::test]
async fn spend_outage_only_the_two_budget_routes_advertise_limits_known() {
    use crate::{
        context::{SubcContextInputs, UsageReaderCatalog},
        peers::PeerTransport,
        service::routing_transport::RoutingTransport,
    };
    use colliculus_core::budget::{Approval, Attribution};
    use cortexkit_role_budget::{Kind, MediaKind, MediaSpend, MediaUse, VerdictRequest};
    use subc_client_rs::{CallOptions, ConsumerOptions, SubcConsumer};

    let daemon = Daemon::new().await;
    let (consumer, accepted) = tokio::join!(
        SubcConsumer::connect(&daemon.path, ConsumerOptions::default()),
        daemon.accept()
    );
    let consumer = Arc::new(consumer.unwrap());
    let (mut socket, _) = accepted;
    let options = CallOptions::default();
    let presence = Arc::new(UsageReaderCatalog(Arc::new(SubcContextInputs::new(
        consumer.clone(),
        options.clone(),
        Duration::from_secs(1),
    ))));
    let budget = crate::budget::with_consumer(consumer.clone(), options.clone(), presence);
    let routing = RoutingTransport::with_consumer(consumer.clone(), options.clone());
    assert!(options.consumer_capabilities().is_empty());
    let mut task = tokio::spawn(async move {
        let stack = Attribution::default().request("fixture-batch".into(), Some(10), None);
        assert_eq!(budget.check(stack).await.unwrap(), Approval::Allowed(None));
        let strict = VerdictRequest::new("fixture-order", Kind::Media, 10)
            .with_agent_id("fixture-agent")
            .with_media(MediaSpend::new(
                MediaKind::Image,
                MediaUse::Alfonso,
                "fixture-provider",
                "fixture-model",
                "one image",
            ));
        budget.media_verdict(strict).await.unwrap();
        routing.call("role.describe", json!({})).await.unwrap();
    });
    let mut opens = Vec::new();
    loop {
        tokio::select! {
            frame = read_frame(&mut socket) => {
                let body: Value = serde_json::from_slice(&frame.body).unwrap();
                let reply = match body["op"].as_str() {
                    Some("catalog.list") => json!({"op":"catalog.list", "generation":1, "catalog_complete":true, "subc_ops":[], "modules":[
                        {"module_id":"fixture-owner", "roles":[], "control_ops":[], "nonce_verified":true, "capabilities":{"provides":["budget/v1","budget-media/v1","budget-limits-known/v1"]}},
                        {"module_id":"fixture-router", "roles":[], "control_ops":[], "nonce_verified":true, "capabilities":{"provides":["routing/v1"]}}
                    ]}),
                    Some("route.open") => {
                        let module = body["target"]["module_id"].as_str().unwrap();
                        let expected = if module == "fixture-owner" {
                            json!(["limits-known/v1", "spending-unsettled/v1"])
                        } else {
                            json!(["causes/v1"])
                        };
                        assert_eq!(body["consumer_capabilities"], expected);
                        opens.push(module.to_owned());
                        json!({"op":"route.open","route_channel":30 + opens.len(),"route_epoch":1})
                    },
                    None if body["method"] == "budget.verdict" => json!({"result":{"decision":"allow","limits":"none"}}),
                    None if body["method"] == "role.describe" => json!({"result":{}}),
                    _ => panic!("unexpected request: {body}"),
                };
                write_frame(&mut socket, FrameType::Response, frame.header.channel, frame.header.corr, reply).await;
            }
            done = &mut task => { done.unwrap(); break; }
        }
    }
    assert_eq!(opens, ["fixture-owner", "fixture-owner", "fixture-router"]);
    consumer.close().await;
}

#[tokio::test]
async fn routing_found_by_capability_opens_cold_routes_and_a_gone_module_is_looked_up_again() {
    use crate::{peers::PeerTransport, service::routing_transport::RoutingTransport};
    use subc_client_rs::{CallOptions, ConsumerOptions, SubcConsumer};
    for refuse_first in [false, true] {
        let daemon = Daemon::new().await;
        let (consumer, accepted) = tokio::join!(
            SubcConsumer::connect(&daemon.path, ConsumerOptions::default()),
            daemon.accept()
        );
        let consumer = Arc::new(consumer.unwrap());
        let (mut socket, _) = accepted;
        let options = CallOptions {
            route_retry_deadline: Duration::from_secs(5),
            ..CallOptions::default()
        };
        let transport = RoutingTransport::with_consumer(consumer.clone(), options.clone());
        assert!(
            options.consumer_capabilities().is_empty(),
            "what routing is told must not reach the routes of other modules"
        );
        let task = tokio::spawn(async move { transport.call("role.describe", json!({})).await });
        let first = if refuse_first {
            "prefrontal-routing"
        } else {
            "striatum"
        };
        answer_catalog(&mut socket, &[first]).await;
        let open = read_frame(&mut socket).await;
        let body: Value = serde_json::from_slice(&open.body).unwrap();
        assert_eq!(body["op"], "route.open");
        assert_eq!(body["target"]["module_id"], first);
        assert_eq!(body["consumer_capabilities"], json!(["causes/v1"]));
        let open = if refuse_first {
            write_frame(
                &mut socket,
                FrameType::Error,
                0,
                open.header.corr,
                json!({"code":"unknown_module", "message":"fixture absence"}),
            )
            .await;
            // unknown_module is final within the SDK, so the transport looks
            // routing up again and opens the module the catalog names now.
            answer_catalog(&mut socket, &["striatum"]).await;
            let next = read_frame(&mut socket).await;
            let body: Value = serde_json::from_slice(&next.body).unwrap();
            assert_eq!(body["target"]["module_id"], "striatum");
            next
        } else {
            open
        };
        write_frame(
            &mut socket,
            FrameType::Response,
            0,
            open.header.corr,
            json!({"op":"route.open", "route_channel":31, "route_epoch":1}),
        )
        .await;
        let request = read_frame(&mut socket).await;
        assert_eq!(request.header.channel, 31);
        write_frame(
            &mut socket,
            FrameType::Response,
            31,
            request.header.corr,
            json!({"fixture":"answered"}),
        )
        .await;
        assert_eq!(
            serde_json::from_slice::<Value>(&task.await.unwrap().unwrap()).unwrap(),
            json!({"fixture":"answered"})
        );
        consumer.close().await;
    }
}

#[tokio::test]
async fn routing_target_unavailable_is_bounded_before_routing_is_looked_up_again() {
    use crate::{peers::PeerTransport, service::routing_transport::RoutingTransport};
    use subc_client_rs::{CallOptions, ConsumerOptions, SubcConsumer};
    let daemon = Daemon::new().await;
    let (consumer, accepted) = tokio::join!(
        SubcConsumer::connect(&daemon.path, ConsumerOptions::default()),
        daemon.accept()
    );
    let consumer = Arc::new(consumer.unwrap());
    let (mut socket, _) = accepted;
    let transport = RoutingTransport::with_consumer(
        consumer.clone(),
        CallOptions {
            route_retry_deadline: Duration::from_secs(5),
            ..CallOptions::default()
        },
    );
    let task = tokio::spawn(async move { transport.call("role.describe", json!({})).await });
    let started = tokio::time::Instant::now();
    answer_catalog(&mut socket, &["prefrontal-routing"]).await;
    let mut attempts = 0;
    loop {
        let frame = read_frame(&mut socket).await;
        let body: Value = serde_json::from_slice(&frame.body).unwrap();
        if body["op"] == "catalog.list" {
            assert!(
                attempts >= 2,
                "the SDK should retry target_unavailable within the short budget"
            );
            assert!(started.elapsed() >= Duration::from_millis(750));
            write_frame(
                &mut socket,
                FrameType::Response,
                0,
                frame.header.corr,
                json!({"op":"catalog.list", "generation": 2, "subc_ops": [], "modules": [
                    {"module_id": "striatum", "roles": [], "control_ops": [], "nonce_verified": true,
                     "capabilities": {"provides": ["routing/v1"]}}]}),
            )
            .await;
            let open = read_frame(&mut socket).await;
            let body: Value = serde_json::from_slice(&open.body).unwrap();
            assert_eq!(body["target"]["module_id"], "striatum");
            write_frame(
                &mut socket,
                FrameType::Response,
                0,
                open.header.corr,
                json!({"op":"route.open", "route_channel":32, "route_epoch":1}),
            )
            .await;
            let request = read_frame(&mut socket).await;
            write_frame(
                &mut socket,
                FrameType::Response,
                32,
                request.header.corr,
                json!({"fixture":"answered"}),
            )
            .await;
            break;
        }
        assert_eq!(body["op"], "route.open");
        assert_eq!(body["target"]["module_id"], "prefrontal-routing");
        attempts += 1;
        write_frame(
            &mut socket,
            FrameType::Error,
            0,
            frame.header.corr,
            json!({"code":"target_unavailable", "message":"fixture rollout"}),
        )
        .await;
    }
    assert!(task.await.unwrap().is_ok());
    consumer.close().await;
}

/// Fusiform answers catalog.get only on its tool surface, in the tool-call
/// shape, and the daemon hands the answer back inside `{"result": ...}`. A
/// management-surface read is refused live, which left an installed build with no
/// catalog records and so no declared engines.
#[tokio::test]
async fn catalog_reads_use_fusiform_tool_surface_and_enveloped_reply() {
    use crate::catalog::{CatalogClient, CatalogSource, CatalogValue};
    use subc_client_rs::{CallOptions, ConsumerOptions, SubcConsumer};
    let daemon = Daemon::new().await;
    let (consumer, accepted) = tokio::join!(
        SubcConsumer::connect(&daemon.path, ConsumerOptions::default()),
        daemon.accept()
    );
    let consumer = Arc::new(consumer.unwrap());
    let (mut socket, _) = accepted;
    let client = CatalogClient::with_consumer(consumer.clone(), CallOptions::default());
    let key = "rate.input_audio.per_second".to_owned();
    let task = tokio::spawn(async move { client.get("openai", "gpt-transcribe", &[key]).await });
    let open = read_frame(&mut socket).await;
    let body: Value = serde_json::from_slice(&open.body).unwrap();
    assert_eq!(body["op"], "route.open");
    assert_eq!(
        body["target"],
        json!({"kind":"tool_provider", "module_id":"fusiform"})
    );
    write_frame(
        &mut socket,
        FrameType::Response,
        0,
        open.header.corr,
        json!({"op":"route.open", "route_channel":33, "route_epoch":1}),
    )
    .await;
    let request = read_frame(&mut socket).await;
    assert_eq!(
        serde_json::from_slice::<Value>(&request.body).unwrap(),
        json!({"name":"catalog.get",
               "arguments":{"provider_id":"openai", "model_id":"gpt-transcribe",
                    "fact_prefixes":["wire.api","rate.","quality.decommissioned",
                        "limit.output_video_tokens_per_second.resolution."]}})
    );
    write_frame(
        &mut socket,
        FrameType::Response,
        33,
        request.header.corr,
        json!({"result": {"source":"models.dev", "catalog_version":7, "resolved_at_ms":1234,
            "models":{"openai/gpt-transcribe":{
                "wire.api":{"value":"https://api.openai.com/v1","from":"curated"},
                "rate.input_audio.per_second":{"state":"priced", "units":45, "exponent":4,
                    "currency":"USD", "unit_provenance":{"kind":"stated"}}}}}}),
    )
    .await;
    let answer = task.await.unwrap().unwrap();
    assert_eq!(answer.resolved_at_ms, Some(1234));
    let CatalogValue::Entry(entry) = answer.value else {
        panic!("expected a catalog entry");
    };
    assert_eq!(entry.wire_api.as_deref(), Some("https://api.openai.com/v1"));
    assert!(entry.is_priced("rate.input_audio.per_second"));
    consumer.close().await;
}

#[tokio::test]
async fn notice_display_write_uses_capability_discovery_and_a_bare_tool_reply() {
    use crate::{realtime::notice, service::routing_transport::NoticeDisplayTransport};
    use colliculus_core::context::HeadSession;
    use cortexkit_role_tool_display::{NoticeBody, WriteReply};
    use subc_client_rs::{CallOptions, ConsumerOptions, SubcConsumer};

    let daemon = Daemon::new().await;
    let (consumer, (mut socket, _)) = tokio::join!(
        SubcConsumer::connect(&daemon.path, ConsumerOptions::default()),
        daemon.accept()
    );
    let consumer = Arc::new(consumer.unwrap());
    let peer = NoticeDisplayTransport::new(consumer.clone(), CallOptions::default());
    let task = tokio::spawn(async move {
        let head = HeadSession {
            runner_module: "invented-runner".into(),
            harness: "invented-harness".into(),
            session: "head-session".into(),
            residence_epoch: 3,
        };
        let data = serde_json::Map::from_iter([("said".into(), json!("How is the build?"))]);
        notice::write(
            &peer,
            &head,
            "invented-send",
            NoticeBody::new("hand_off:1", None, data),
        )
        .await
    });
    let catalog = read_frame(&mut socket).await;
    let body: Value = serde_json::from_slice(&catalog.body).unwrap();
    assert_eq!(body["op"], "catalog.list");
    write_frame(&mut socket, FrameType::Response, 0, catalog.header.corr, json!({
        "op":"catalog.list", "generation":1, "subc_ops":[], "modules":[
            {"module_id":"invented-app", "roles":[], "control_ops":[], "nonce_verified":true,
                "capabilities":{"provides":["app-server/v1", "tool-display/v1"]}},
            {"module_id":"invented-display", "roles":[], "control_ops":[], "nonce_verified":true,
                "capabilities":{"provides":["notice-record-display/v1"]}}
        ]
    })).await;
    let open = read_frame(&mut socket).await;
    let body: Value = serde_json::from_slice(&open.body).unwrap();
    assert_eq!(body["op"], "route.open");
    assert_eq!(
        body["target"],
        json!({"kind":"tool_provider", "module_id":"invented-display"})
    );
    assert_eq!(body["role_versions"], json!({"tool-provider":"v1"}));
    write_frame(
        &mut socket,
        FrameType::Response,
        0,
        open.header.corr,
        json!({"op":"route.open", "route_channel":33, "route_epoch":1}),
    )
    .await;
    let request = read_frame(&mut socket).await;
    assert_eq!(
        serde_json::from_slice::<Value>(&request.body).unwrap(),
        json!({
            "name":"display.write", "arguments":{
                "kind":"notice", "runner":{"kind":"reserved", "module_id":"invented-runner"},
                "session":"head-session", "send_id":"invented-send",
                "body":{"view":"hand_off:1", "data":{"said":"How is the build?"}}
            }
        })
    );
    write_frame(
        &mut socket,
        FrameType::Response,
        33,
        request.header.corr,
        json!({"result":"already_stored"}),
    )
    .await;
    assert_eq!(task.await.unwrap().unwrap(), WriteReply::AlreadyStored);
    consumer.close().await;
}

async fn bind_tool_provider(stream: &mut TcpStream) {
    write_frame(
        stream,
        FrameType::Request,
        0,
        10,
        json!({
            "op":"route.bind", "route_channel":7, "epoch":1,
            "target":{"kind":"tool_provider", "module_id":"colliculus"},
            "identity":{"harness":"invented-harness", "session":"invented-session"},
            "principal":{"kind":"reserved", "module_id":"invented-display"},
            "role_versions":{"tool-provider":"v1"}
        }),
    )
    .await;
    assert_eq!(read_frame(stream).await.header.ty, FrameType::Response);
}

async fn tool_provider_request(
    stream: &mut TcpStream,
    corr: u64,
    name: &str,
    arguments: Value,
) -> Frame {
    write_frame(
        stream,
        FrameType::Request,
        7,
        corr,
        json!({"name":name, "arguments":arguments}),
    )
    .await;
    let response = read_frame(stream).await;
    assert_eq!(response.header.corr, corr);
    response
}

#[tokio::test]
async fn tool_views_serves_the_hand_off_and_call_views() {
    use cortexkit_role_tool_provider::views::{ViewEntry, ViewsReply, ViewsRequest};

    let daemon = Daemon::new().await;
    let mut child = daemon.spawn("plain").await;
    let mut stream = daemon.module().await;
    bind_tool_provider(&mut stream).await;

    let pin = "nv1:colliculus:hand_off:1";
    let call = "nv1:colliculus:call:1";
    let unknown = "nv1:another-writer:hand_off:1";
    let request = ViewsRequest::new(vec![pin.into(), call.into(), unknown.into()]);
    let response = tool_provider_request(&mut stream, 100, "tool.views", json!(request)).await;
    assert_eq!(response.header.ty, FrameType::Response);
    let reply: ViewsReply = serde_json::from_slice(&response.body).unwrap();
    reply.validate_for(&request).unwrap();
    assert_eq!(reply.views[unknown], ViewEntry::Unknown);
    let ViewEntry::Notice(view) = &reply.views[pin] else {
        panic!("expected a notice view")
    };
    view.check_pin("colliculus", pin).unwrap();
    assert_eq!(
        view.notice.data_schema,
        json!({
            "type":"object", "properties":{"said":{"type":"string"},"truncated":{"type":"boolean"}},
            "required":["said"], "additionalProperties":false
        })
    );
    assert_eq!(view.template_revision, 4);
    for template in [&view.template.row, &view.template.page] {
        assert_eq!(
            template["catalog"],
            json!({"version":"1.1", "digest":"sha256:91c70fc8da7937f8c1acfa4d7b41c0ac4a716fde3a224d14124b65bcaaedc0e1"})
        );
    }
    assert_eq!(
        view.template.row["source"],
        "<ToolHeader icon=\"message\" title=\"From your call\" />\n"
    );
    assert_eq!(
        view.template.page["source"],
        "<TextContent text={input.said} />\n"
    );

    let ViewEntry::Notice(card) = &reply.views[call] else {
        panic!("expected a notice view")
    };
    card.check_pin("colliculus", call).unwrap();
    assert_eq!(card.template_revision, 1);
    let schema = &card.notice.data_schema;
    assert_eq!(schema["additionalProperties"], false);
    assert_eq!(
        schema["properties"]["lines"]["items"]["properties"]["who"]["enum"],
        json!(["person", "fonso"])
    );
    // Only the camera may be unknown.
    let members = schema["properties"].as_object().unwrap().keys();
    let required = schema["required"].as_array().unwrap();
    assert_eq!(
        members
            .filter(|name| !required.contains(&json!(name)))
            .collect::<Vec<_>>(),
        ["camera"]
    );
    for template in [&card.template.row, &card.template.page] {
        assert_eq!(template["catalog"], view.template.row["catalog"]);
    }

    let response = tool_provider_request(
        &mut stream,
        101,
        "tool.views",
        json!({"pins":["with spaces"]}),
    )
    .await;
    assert_eq!(response.header.ty, FrameType::Error);
    let error: Value = serde_json::from_slice(&response.body).unwrap();
    assert_eq!(error["code"], "invalid_request");
    assert_eq!(error["detail"]["field"], "pins[0]");

    drop(stream);
    exit_success(&mut child).await;
}

#[tokio::test]
async fn tool_catalog_serves_the_full_head_set_and_describes_the_view_operation() {
    use cortexkit_role_tool_provider::{catalog::CatalogAnswer, describe::check_describe};

    let daemon = Daemon::new().await;
    let mut child = daemon.spawn("plain").await;
    let mut stream = daemon.module().await;
    bind_tool_provider(&mut stream).await;

    let response =
        tool_provider_request(&mut stream, 100, "tool.catalog", json!({"params":{}})).await;
    assert_eq!(response.header.ty, FrameType::Response);
    let full: Value = serde_json::from_slice(&response.body).unwrap();
    let catalog: CatalogAnswer = serde_json::from_value(full.clone()).unwrap();
    assert_eq!(catalog.tools.len(), 1);
    assert_eq!(catalog.tools[0].name, "media");
    assert_eq!(catalog.tools[0].capabilities, ["colliculus:media/v1"]);
    assert_eq!(catalog.capability_guides.len(), 1);
    assert!(full.get("presets").is_none());
    assert!(!catalog.generation.is_empty());
    assert!(!catalog.catalog_digest.is_empty());

    let response = tool_provider_request(
        &mut stream,
        99,
        "tool.catalog",
        json!({"params":{"tools":["media"],"direct":["media"]}}),
    )
    .await;
    assert_eq!(response.header.ty, FrameType::Response);
    let selected: CatalogAnswer = serde_json::from_slice(&response.body).unwrap();
    assert_eq!(selected.tools, catalog.tools);
    assert_eq!(selected.capability_guides.len(), 1);
    assert_eq!(
        selected.tools[0].input_schema["required"],
        json!(["action"])
    );

    let response = tool_provider_request(&mut stream, 101, "role.describe", json!({})).await;
    assert_eq!(response.header.ty, FrameType::Response);
    let describe: Value = serde_json::from_slice(&response.body).unwrap();
    let checked = check_describe(&describe).unwrap();
    assert_eq!(
        checked.capabilities,
        [
            "tool-views/v1",
            "image-generate/v1",
            "tool-catalog-tools/v1",
            "tool-catalog-direct/v1"
        ]
    );
    assert!(describe.get("tool_capabilities").is_none());
    assert_eq!(
        checked.major("tool-provider/v1").unwrap().ops,
        ["role.describe", "tool.catalog", "tool.views", "media"]
    );

    let response = tool_provider_request(
        &mut stream,
        102,
        "tool.catalog",
        json!({"params":{},"digest_only":true}),
    )
    .await;
    assert_eq!(response.header.ty, FrameType::Response);
    let digest: Value = serde_json::from_slice(&response.body).unwrap();
    assert_eq!(
        digest,
        json!({"generation":catalog.generation,"catalog_digest":catalog.catalog_digest})
    );

    let response = tool_provider_request(
        &mut stream,
        103,
        "tool.catalog",
        json!({"params":{},"composition":{}}),
    )
    .await;
    assert_eq!(response.header.ty, FrameType::Response);
    let catalog: CatalogAnswer = serde_json::from_slice(&response.body).unwrap();
    assert_eq!(
        catalog.composition_digest.as_deref(),
        Some("44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a")
    );

    let response = tool_provider_request(&mut stream, 104, "media.read", json!({})).await;
    assert_eq!(response.header.ty, FrameType::Error);
    let error: Value = serde_json::from_slice(&response.body).unwrap();
    assert_eq!(error["code"], "unknown_operation");
    drop(stream);
    exit_success(&mut child).await;
}

pub(in crate::service) async fn read_frame<
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
>(
    stream: &mut S,
) -> Frame {
    read_frame_with_timeout(stream, Duration::from_secs(5)).await
}

async fn read_frame_with_timeout<S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin>(
    stream: &mut S,
    wait: Duration,
) -> Frame {
    loop {
        let mut header = [0; HEADER_LEN];
        timeout(wait, stream.read_exact(&mut header))
            .await
            .unwrap()
            .unwrap();
        let header = decode_header(&header).unwrap();
        let mut body = vec![0; header.len as usize];
        timeout(wait, stream.read_exact(&mut body))
            .await
            .unwrap()
            .unwrap();
        let frame = Frame::from_wire(header, body);
        if frame.header.ty == FrameType::Request
            && frame.header.channel == 0
            && serde_json::from_slice::<Value>(&frame.body)
                .is_ok_and(|body| body["op"] == "server.describe")
        {
            // The SDK probes close-reason support before opening its first route.
            // This fake daemon advertises no optional capabilities.
            write_frame(
                stream,
                FrameType::Response,
                0,
                frame.header.corr,
                json!({"op":"server.describe", "protocol_ver":subc_protocol::PROTOCOL_VERSION,
                    "subc_ops":[], "capabilities":[], "connected_clients":1}),
            )
            .await;
        } else if frame.header.ty == FrameType::Request
            && frame.header.channel == 0
            && serde_json::from_slice::<Value>(&frame.body).is_ok_and(|body| {
                body["op"] == "route.open" && body["target"]["module_id"] == "ckbus"
            })
        {
            // This daemon has no bus. Refuse the optional connection while
            // continuing to serve the module's original peer and request paths.
            write_frame(
                stream,
                FrameType::Error,
                0,
                frame.header.corr,
                json!({"code":"unknown_module", "message":"invented bus unavailable"}),
            )
            .await;
        } else {
            return frame;
        }
    }
}

#[cfg(feature = "test-fakes")]
pub(crate) async fn with_budget_refusal<T>(
    refuse_bind: bool,
    then_silent: bool,
    refusal: Value,
    command: impl std::ops::AsyncFnOnce(colliculus_core::budget::Budget) -> T,
) -> T {
    use crate::context::{SubcContextInputs, UsageReaderCatalog};
    use colliculus_core::budget::SUBMIT_WAIT;
    use cortexkit_role_budget::{CONTRACT, LIMITS_KNOWN_CAPABILITY, VERDICT};
    use subc_client_rs::{CallOptions, ConsumerOptions, SubcConsumer};

    let daemon = Daemon::new().await;
    let (consumer, (mut socket, _)) = tokio::join!(
        SubcConsumer::connect(&daemon.path, ConsumerOptions::default()),
        daemon.accept(),
    );
    let consumer = Arc::new(consumer.unwrap());
    let options = CallOptions::default();
    let context = SubcContextInputs::new(consumer.clone(), options.clone(), Duration::from_secs(1));
    let budget = crate::budget::with_consumer(
        consumer,
        options,
        Arc::new(UsageReaderCatalog(Arc::new(context))),
    );
    let command = command(budget);
    tokio::pin!(command);
    let mut opens = 0;
    let mut verdicts = 0;
    let result = loop {
        let frame = tokio::select! {
            biased;
            result = &mut command => break result,
            frame = read_frame_with_timeout(&mut socket, SUBMIT_WAIT) => frame,
        };
        match frame.header.ty {
            FrameType::Cancel | FrameType::Goodbye => continue,
            FrameType::Ping => {
                write_bytes(
                    &mut socket,
                    FrameType::Pong,
                    0,
                    frame.header.corr,
                    false,
                    vec![],
                )
                .await;
                continue;
            }
            FrameType::Request => {}
            ty => panic!("unexpected Spending Tracker frame: {ty:?}"),
        }
        let request: Value = serde_json::from_slice(&frame.body).unwrap();
        let (ty, reply) = match request["op"].as_str() {
            Some("catalog.list") => (
                FrameType::Response,
                json!({
                    "op":"catalog.list", "generation":1, "catalog_complete":true, "subc_ops":[],
                    "modules":[{"module_id":"astrocyte", "roles":[], "control_ops":[], "nonce_verified":true,
                        "capabilities":{"provides":[CONTRACT, LIMITS_KNOWN_CAPABILITY]}}]
                }),
            ),
            Some("route.open") => {
                assert_eq!(request["target"]["module_id"], "astrocyte");
                opens += 1;
                if refuse_bind {
                    (FrameType::Error, refusal.clone())
                } else {
                    (
                        FrameType::Response,
                        json!({"op":"route.open","route_channel":30 + opens,"route_epoch":1}),
                    )
                }
            }
            None if request["method"] == VERDICT => {
                verdicts += 1;
                if then_silent && verdicts > 1 {
                    continue;
                }
                (FrameType::Error, refusal.clone())
            }
            _ => panic!("unexpected Spending Tracker request: {request}"),
        };
        write_frame(
            &mut socket,
            ty,
            frame.header.channel,
            frame.header.corr,
            reply,
        )
        .await;
    };
    if refuse_bind {
        assert!(opens > 1, "the first open only warms the route");
        assert_eq!(
            verdicts, 0,
            "a refused bind never delivers a verdict request"
        );
    } else {
        assert!(verdicts > 1, "the spend check retries a refused call");
    }
    result
}

/// Reads the next consumer frame, refusing each vault route along the way.
/// Recovery does not wait for routing's describe, so the module's engine-set
/// refresh can ask the vault again while routing's catalog read, route open
/// and describe are still in flight. These fixtures have no vault.
async fn read_peer_frame(stream: &mut TcpStream) -> Frame {
    loop {
        let frame = read_frame(stream).await;
        let vault_open = frame.header.ty == FrameType::Request
            && frame.header.channel == 0
            && serde_json::from_slice::<Value>(&frame.body).is_ok_and(|body| {
                body["op"] == "route.open" && body["target"]["module_id"] == "claustrum"
            });
        if !vault_open {
            return frame;
        }
        write_frame(
            stream,
            FrameType::Error,
            0,
            frame.header.corr,
            json!({"code":"unknown_module", "message":"invented vault unavailable"}),
        )
        .await;
    }
}

/// Usage retention checks whether the feed reader is installed, while routing
/// looks up its provider. Answer both startup lookups in either order.
async fn read_startup_routing_frame(stream: &mut TcpStream) -> Frame {
    loop {
        let frame = read_peer_frame(stream).await;
        if frame.header.ty != FrameType::Request || frame.header.channel != 0 {
            return frame;
        }
        let body: Value = serde_json::from_slice(&frame.body).unwrap();
        match body["op"].as_str() {
            Some("catalog.list") => write_catalog(stream, frame.header.corr, &["striatum"]).await,
            Some("supervisor.list") => {
                write_frame(
                    stream,
                    FrameType::Response,
                    0,
                    frame.header.corr,
                    json!({"op":"supervisor.list", "generation":1, "modules":[]}),
                )
                .await;
            }
            // An older daemon has no feed of catalog changes.
            Some("catalog.watch") => {
                write_frame(
                    stream,
                    FrameType::Error,
                    0,
                    frame.header.corr,
                    json!({"code":"unknown_op", "message":"unknown op"}),
                )
                .await;
            }
            _ => return frame,
        }
    }
}

pub(in crate::service) async fn write_frame<S: tokio::io::AsyncWrite + Unpin>(
    stream: &mut S,
    ty: FrameType,
    channel: u16,
    corr: u64,
    body: Value,
) {
    write_bytes(
        stream,
        ty,
        channel,
        corr,
        false,
        serde_json::to_vec(&body).unwrap(),
    )
    .await;
}

async fn write_bytes<S: tokio::io::AsyncWrite + Unpin>(
    stream: &mut S,
    ty: FrameType,
    channel: u16,
    corr: u64,
    binary: bool,
    body: Vec<u8>,
) {
    let frame = Frame::build(
        ty,
        Flags::new(binary, Priority::Interactive, false),
        channel,
        if channel == 0 { 0 } else { 1 },
        corr,
        body,
    )
    .unwrap();
    stream.write_all(&frame.header.encode()).await.unwrap();
    stream.write_all(&frame.body).await.unwrap();
}

async fn read_auth<S: tokio::io::AsyncRead + Unpin>(stream: &mut S) -> Value {
    let len = timeout(Duration::from_secs(5), stream.read_u32_le())
        .await
        .unwrap()
        .unwrap();
    assert!(len < 4096);
    let mut body = vec![0; len as usize];
    stream.read_exact(&mut body).await.unwrap();
    serde_json::from_slice(&body).unwrap()
}

// The local stand-in implements only the documented HMAC handshake, not daemon policy.
fn proof(key: &[u8], domain: &[u8], client: &[u8], server: &[u8], daemon: &[u8]) -> Vec<u8> {
    let mut inner = [0x36; 64];
    let mut outer = [0x5c; 64];
    for (i, byte) in key.iter().enumerate() {
        inner[i] ^= byte;
        outer[i] ^= byte;
    }
    let mut hash = Sha256::new();
    hash.update(inner);
    hash.update(domain);
    hash.update(client);
    hash.update(server);
    hash.update(daemon);
    let mut result = Sha256::new();
    result.update(outer);
    result.update(hash.finalize());
    result.finalize().to_vec()
}

pub(in crate::service) struct Daemon {
    listener: TcpListener,
    directory: tempfile::TempDir,
    pub(in crate::service) path: PathBuf,
    key: Vec<u8>,
    id: Vec<u8>,
    nonce: String,
}

impl Daemon {
    pub(in crate::service) async fn new() -> Self {
        std::fs::create_dir_all("target/scratch").unwrap();
        let directory = tempfile::tempdir_in("target/scratch").unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let key = [
            uuid::Uuid::new_v4().as_bytes().as_slice(),
            uuid::Uuid::new_v4().as_bytes().as_slice(),
        ]
        .concat();
        let id = uuid::Uuid::new_v4().as_bytes().to_vec();
        let path = directory.path().join("connection.json");
        let bytes = serde_json::to_vec(&json!({
            "schema":1, "wire_version":subc_protocol::PROTOCOL_VERSION,
            "endpoints":[{"host":"127.0.0.1","port":listener.local_addr().unwrap().port()}],
            "key":key, "daemon_id":id, "pid":std::process::id(), "daemon_ver":"0.40.0",
        }))
        .unwrap();
        // The SDK refuses a connection file other accounts can read. On Windows
        // a plain write inherits the folder's access list, which on some hosts
        // (GitHub's runners) grants other groups access.
        #[cfg(windows)]
        {
            use std::io::Write;
            subc_os::windows_acl::create_private_file(&path)
                .unwrap()
                .write_all(&bytes)
                .unwrap();
        }
        #[cfg(not(windows))]
        std::fs::write(&path, bytes).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
        }
        Self {
            listener,
            directory,
            path,
            key,
            id,
            nonce: uuid::Uuid::new_v4().to_string(),
        }
    }

    pub(in crate::service) async fn accept(&self) -> (TcpStream, String) {
        let (mut stream, _) = timeout(Duration::from_secs(5), self.listener.accept())
            .await
            .unwrap()
            .unwrap();
        let role = self.authenticate(&mut stream).await;
        (stream, role)
    }

    async fn authenticate<S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin>(
        &self,
        stream: &mut S,
    ) -> String {
        let hello = read_auth(stream).await;
        let client: Vec<u8> = serde_json::from_value(hello["client_nonce"].clone()).unwrap();
        let server = [
            uuid::Uuid::new_v4().as_bytes().as_slice(),
            uuid::Uuid::new_v4().as_bytes().as_slice(),
        ]
        .concat();
        let body = serde_json::to_vec(&json!({
            "daemon_id":self.id, "server_nonce":server, "daemon_ver":"0.40.0",
            "server_proof":proof(&self.key, b"subc-server-v1", &client, &server, &self.id),
        }))
        .unwrap();
        stream.write_u32_le(body.len() as u32).await.unwrap();
        stream.write_all(&body).await.unwrap();
        let auth = read_auth(stream).await;
        let expected = json!(proof(
            &self.key,
            b"subc-client-v1",
            &client,
            &server,
            &self.id
        ));
        assert!(auth["client_auth"] == expected);
        hello["role"].as_str().unwrap().into()
    }

    fn command(&self, mode: &str) -> Command {
        // The path is spelled out so that a wrong one makes the child ask
        // `catalog.status`, which these tests don't expect.
        let trust = self.directory.path().join("data/cortexkit/fusiform");
        std::fs::create_dir_all(&trust).unwrap();
        std::fs::write(
            trust.join("catalog-trust.json"),
            include_bytes!("../../../test-vectors/fusiform-catalog-trust-v1/verified-file.json"),
        )
        .unwrap();
        let mut command = Command::new(std::env::current_exe().unwrap());
        command
            .arg("--exact")
            .arg(CHILD)
            .arg("--nocapture")
            .arg("--")
            .arg(format!("--subc={}", self.path.display()))
            .env("COLLICULUS_SERVICE_CHILD", mode)
            .env("COLLICULUS_TEST_CONNECTION", &self.path)
            .env("SUBC_MODULE_ID", "colliculus-fixture")
            .env_remove("SUBC_LAUNCH_NONCE_PIPE")
            .env_remove("SUBC_LAUNCH_NONCE_PIPE_FALLBACK")
            .env("XDG_DATA_HOME", self.directory.path().join("data"))
            .env("XDG_RUNTIME_DIR", self.directory.path().join("run"))
            .env("XDG_CONFIG_HOME", self.directory.path().join("config"))
            .stdout(Stdio::null())
            .stderr(Stdio::inherit())
            .kill_on_drop(true);
        #[cfg(unix)]
        {
            use std::{
                io::Write,
                os::{fd::OwnedFd, unix::fs::MetadataExt},
            };
            let (reader, mut writer) = std::io::pipe().unwrap();
            let reader = std::fs::File::from(OwnedFd::from(reader));
            let inode = reader.metadata().unwrap().ino();
            writer.write_all(self.nonce.as_bytes()).unwrap();
            drop(writer);
            command
                .env("SUBC_LAUNCH_NONCE_FD", format!("0:{inode}"))
                .stdin(Stdio::from(reader))
                .env("SUBC_LAUNCH_NONCE", uuid::Uuid::new_v4().to_string());
        }
        #[cfg(not(unix))]
        {
            command
                .env_remove("SUBC_LAUNCH_NONCE_FD")
                .env("SUBC_LAUNCH_NONCE", &self.nonce);
        }
        command
    }

    async fn spawn(&self, mode: &str) -> Child {
        self.command(mode).spawn().unwrap()
    }

    /// Starts a child with a registration connection and without a launch nonce,
    /// as the daemon does while Settings protection is on.
    #[cfg(unix)]
    fn spawn_with_channel(&self, mode: &str) -> (tokio::net::UnixStream, Child) {
        use std::os::{fd::OwnedFd, unix::fs::MetadataExt};
        let (server, client) = std::os::unix::net::UnixStream::pair().unwrap();
        let file = std::fs::File::from(OwnedFd::from(client));
        let inode = file.metadata().unwrap().ino();
        let mut command = self.command(mode);
        command
            .env("SUBC_REGISTRATION_FD", format!("0:{inode}"))
            .env("SUBC_DAEMON_PID", std::process::id().to_string())
            .env_remove("SUBC_REGISTRATION_PIPE")
            .env_remove("SUBC_LAUNCH_NONCE_FD")
            .env_remove("SUBC_LAUNCH_NONCE")
            .stdin(Stdio::from(file));
        let child = command.spawn().unwrap();
        drop(command);
        server.set_nonblocking(true).unwrap();
        (tokio::net::UnixStream::from_std(server).unwrap(), child)
    }

    #[cfg(unix)]
    async fn inherited_module(&self) -> (tokio::net::UnixStream, Child) {
        let (mut stream, child) = self.spawn_with_channel("plain");
        assert_eq!(self.authenticate(&mut stream).await, "client");
        let hello = read_frame(&mut stream).await;
        assert_eq!(hello.header.ty, FrameType::Hello);
        let body: Value = serde_json::from_slice(&hello.body).unwrap();
        assert!(body.get("launch_nonce").is_none());
        assert_eq!(body["manifest"]["module_id"], "colliculus-fixture");
        assert_eq!(body["manifest"]["registration_channel"], true);
        write_frame(&mut stream, FrameType::HelloAck, 0, hello.header.corr, json!({
            "negotiated_ver":subc_protocol::PROTOCOL_VERSION, "subc_ops":[], "subc_capabilities":[],
        })).await;
        assert_eq!(health(&mut stream).await["status"], "ok");
        (stream, child)
    }

    async fn module(&self) -> TcpStream {
        let (mut stream, role) = self.accept().await;
        assert_eq!(role, "client");
        let hello = read_frame(&mut stream).await;
        assert_eq!(hello.header.ty, FrameType::Hello);
        let body: Value = serde_json::from_slice(&hello.body).unwrap();
        assert!(body["launch_nonce"] == self.nonce);
        assert_eq!(body["manifest"]["module_id"], "colliculus-fixture");
        write_frame(&mut stream, FrameType::HelloAck, 0, hello.header.corr, json!({
            "negotiated_ver":subc_protocol::PROTOCOL_VERSION, "subc_ops":[], "subc_capabilities":[],
        })).await;
        stream
    }
}

#[tokio::test]
async fn supervised_child() {
    let Ok(mode) = std::env::var("COLLICULUS_SERVICE_CHILD") else {
        return;
    };
    if matches!(
        mode.as_str(),
        "real"
            | "real-no-gate"
            | "real-broken-store"
            | "real-newer-store"
            | "real-inaccessible-store"
    ) {
        use colliculus_core::clock::{Clock, SystemClock};

        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
        let result = lifecycle::startup(SystemClock.now_ms()).await;
        match mode.as_str() {
            "real-no-gate" => assert_eq!(
                result.unwrap_err().message,
                "daemon is missing config.gate; upgrade the CortexKit daemon"
            ),
            "real-broken-store" => {
                assert_eq!(result.unwrap_err().code, "job_store_unavailable");
            }
            "real-newer-store" => assert!(result.unwrap_err().message.contains("newer")),
            "real-inaccessible-store" => {
                assert_eq!(result.unwrap_err().message, "data directory unavailable");
            }
            _ => result.unwrap(),
        }
        return;
    }
    let recording = Arc::new(Recording::default());
    let handler = assembly(&recording);
    let job_lock = if mode == "locked" {
        Some(recording.block_job.lock().await)
    } else {
        None
    };
    let peer_calls = if mode == "nonce" {
        let options = lifecycle::launch_call_options().unwrap();
        assert!(options.consumer_identity.is_none());
        let path = PathBuf::from(std::env::var_os("COLLICULUS_TEST_CONNECTION").unwrap());
        use subc_client_rs::{ConsumerOptions, SubcConsumer};
        let consumer = SubcConsumer::connect(&path, ConsumerOptions::default())
            .await
            .unwrap();
        Some(tokio::spawn(async move {
            use subc_protocol::{BindIdentity, RouteTarget};
            for module_id in ["routing", "claustrum"] {
                consumer
                    .call(
                        RouteTarget::ManagementSurface {
                            module_id: module_id.into(),
                        },
                        BindIdentity::new("colliculus", "peers"),
                        b"{}".to_vec(),
                        options.clone(),
                    )
                    .await
                    .unwrap();
            }
            consumer.close().await;
        }))
    } else {
        None
    };
    lifecycle::serve(handler).await.unwrap();
    drop(job_lock);
    if let Some(task) = peer_calls {
        task.await.unwrap();
    }
}

async fn accept_without_vault(daemon: &Daemon) -> TcpStream {
    let (mut consumer, _) = daemon.accept().await;
    let open = read_frame(&mut consumer).await;
    let body: Value = serde_json::from_slice(&open.body).unwrap();
    assert_eq!(body["target"]["module_id"], "claustrum");
    write_frame(
        &mut consumer,
        FrameType::Error,
        0,
        open.header.corr,
        json!({"code":"unknown_module", "message":"invented vault unavailable"}),
    )
    .await;
    consumer
}

#[tokio::test]
async fn supervised_startup_refuses_a_daemon_without_config_gate() {
    let daemon = Daemon::new().await;
    let mut child = daemon.spawn("real-no-gate").await;
    let _module = daemon.module().await;
    exit_success(&mut child).await;
}

/// Registers a module that can't start yet, on a daemon with managed settings.
/// The task ends when the module gives up, with its reason.
async fn serve_unstarted() -> (
    TcpStream,
    tokio::task::JoinHandle<cortexkit_role_media::errors::Refusal>,
) {
    let module =
        lifecycle::ManagedHandler::new("target/scratch".into(), "colliculus-fixture".into());
    let (handle, stream, _serving, _) = serve_module(
        super::super::manifest().unwrap(),
        module.clone(),
        &[],
        &["config.gate"],
    )
    .await;
    let ended = tokio::spawn(async move { module.cannot_start(&handle).await });
    (stream, ended)
}

/// Reads the next frame, which must be this settings request, and returns the
/// number its answer needs.
async fn settings_request(stream: &mut TcpStream, op: &str) -> u64 {
    let request = read_frame(stream).await;
    let body: Value = serde_json::from_slice(&request.body).unwrap();
    assert_eq!(body["op"], op);
    request.header.corr
}

async fn accept_declaration(stream: &mut TcpStream) {
    let corr = settings_request(stream, "config.declare").await;
    let body = json!({"op":"config.declare"});
    write_frame(stream, FrameType::Response, 0, corr, body).await;
}

async fn answer_settings(stream: &mut TcpStream, corr: u64, effective: Value) {
    use subc_client_rs::config::{ConfigGetReply, ConfigStatus, ConfigView};
    let view = ConfigView::new(
        1,
        effective,
        Default::default(),
        vec![],
        ConfigStatus::Active,
    );
    let body = json!(ConfigGetReply::new(Some(view), None));
    write_frame(stream, FrameType::Response, 0, corr, body).await;
}

async fn refuse_until_approved(stream: &mut TcpStream, corr: u64) {
    let body = json!({"code":"config_gated", "message":"invented approval pending"});
    write_frame(stream, FrameType::Error, 0, corr, body).await;
}

async fn announce_changed_settings(stream: &mut TcpStream) {
    let body = json!({"op":"config.changed", "generation":2, "fields":[]});
    write_frame(stream, FrameType::Push, 0, 0, body).await;
}

/// What the module says it waits for. By the second answer it has also dealt with
/// whatever arrived or came due before the first question.
async fn waits_for(stream: &mut TcpStream) -> Value {
    health(stream).await;
    let report = health(stream).await;
    assert_eq!(report["summary"], "Starting up");
    report["detail"].clone()
}

/// Moves the clock ahead at once. A clock that stays paused would also run ahead
/// while a socket is being waited for, and so time out healthy requests.
async fn skip(time: Duration) {
    tokio::time::pause();
    tokio::time::advance(time).await;
    tokio::time::resume();
}

#[tokio::test]
async fn startup_asks_again_when_the_settings_question_got_no_answer() {
    let (mut stream, ended) = serve_unstarted().await;
    accept_declaration(&mut stream).await;
    settings_request(&mut stream, "config.get").await;
    // The SDK gives up on the question after ten seconds.
    skip(Duration::from_secs(11)).await;
    assert_eq!(
        waits_for(&mut stream).await,
        "Waiting for the CortexKit service to answer"
    );
    skip(lifecycle::ASK_AGAIN_AFTER).await;
    let again = settings_request(&mut stream, "config.get").await;
    answer_settings(&mut stream, again, json!({})).await;
    assert_eq!(waits_for(&mut stream).await, "Waiting for startup recovery");
    // With the settings there, nothing is asked and nothing gives up any more.
    skip(Duration::from_secs(600)).await;
    waits_for(&mut stream).await;
    assert!(!ended.is_finished());
}

#[tokio::test]
async fn startup_gives_up_with_the_reason_when_the_declaration_stays_refused() {
    let (mut stream, ended) = serve_unstarted().await;
    for asked in 1..=lifecycle::UNANSWERED_LIMIT {
        // The SDK declares only once per connection; after that it can only ask.
        let op = if asked == 1 {
            "config.declare"
        } else {
            "config.get"
        };
        let corr = settings_request(&mut stream, op).await;
        assert!(!ended.is_finished());
        write_frame(
            &mut stream,
            FrameType::Error,
            0,
            corr,
            json!({"code":"declaration_refused", "message":"invented schema fault"}),
        )
        .await;
        if asked < lifecycle::UNANSWERED_LIMIT {
            assert_eq!(
                waits_for(&mut stream).await,
                "Waiting for the CortexKit service to answer"
            );
            skip(lifecycle::ASK_AGAIN_AFTER).await;
        }
    }
    let reason = timeout(Duration::from_secs(5), ended)
        .await
        .unwrap()
        .unwrap()
        .message;
    assert!(
        reason.contains("declaration_refused: invented schema fault"),
        "{reason}"
    );
}

#[tokio::test]
async fn startup_waits_for_a_person_to_approve_or_correct_the_settings() {
    let (mut stream, ended) = serve_unstarted().await;
    accept_declaration(&mut stream).await;
    for (unusable, waiting) in [
        (false, "Waiting for settings: invented approval pending"),
        (
            true,
            "Waiting for settings: /queue_depth: must be at least 1",
        ),
    ] {
        let get = settings_request(&mut stream, "config.get").await;
        if unusable {
            answer_settings(&mut stream, get, json!({"queue_depth":0})).await;
        } else {
            refuse_until_approved(&mut stream, get).await;
        }
        assert_eq!(waits_for(&mut stream).await, waiting);
        // A question sent meanwhile would be read here instead of the health report.
        skip(Duration::from_secs(600)).await;
        assert_eq!(waits_for(&mut stream).await, waiting);
        assert!(!ended.is_finished());
        announce_changed_settings(&mut stream).await;
    }
    let get = settings_request(&mut stream, "config.get").await;
    answer_settings(&mut stream, get, json!({})).await;
    assert_eq!(waits_for(&mut stream).await, "Waiting for startup recovery");
}

#[tokio::test]
async fn startup_keeps_asking_while_the_service_refuses_a_setting_and_names_it() {
    let (mut stream, ended) = serve_unstarted().await;
    accept_declaration(&mut stream).await;
    // A restart can't correct the file, so the module outlasts the limit for a
    // service that doesn't answer.
    for _ in 0..=lifecycle::UNANSWERED_LIMIT {
        let get = settings_request(&mut stream, "config.get").await;
        write_frame(
            &mut stream,
            FrameType::Error,
            0,
            get,
            json!({"code":"value_invalid", "message":"colliculus-fixture: /call_voice_openai"}),
        )
        .await;
        assert_eq!(
            waits_for(&mut stream).await,
            "Waiting for settings: /call_voice_openai: there is no such setting"
        );
        assert!(!ended.is_finished());
        skip(lifecycle::ASK_AGAIN_AFTER).await;
    }
    let get = settings_request(&mut stream, "config.get").await;
    answer_settings(&mut stream, get, json!({})).await;
    assert_eq!(waits_for(&mut stream).await, "Waiting for startup recovery");
}

#[tokio::test]
async fn supervised_startup_builds_real_durable_services_instead_of_stubs() {
    supervised_startup(false).await;
}

#[tokio::test]
async fn supervised_startup_builds_its_services_once_the_settings_are_approved() {
    supervised_startup(true).await;
}

async fn supervised_startup(approval_pending: bool) {
    use subc_client_rs::config::{ConfigDeclareRequest, Schema};

    let daemon = Daemon::new().await;
    let mut child = daemon.spawn("real").await;
    let (mut module, _) = daemon.accept().await;
    let hello = read_frame(&mut module).await;
    let hello_body: Value = serde_json::from_slice(&hello.body).unwrap();
    assert_eq!(hello_body["manifest"]["module_id"], "colliculus-fixture");
    assert_eq!(hello_body["launch_nonce"], daemon.nonce);
    assert_eq!(hello_body["manifest"]["registration_channel"], true);
    let mut expected = crate::describe::describe().unwrap();
    expected.engines.clear();
    let expected = serde_json::to_value(expected).unwrap();
    assert_eq!(
        hello_body["manifest"]["role_declarations"]["media-provider/v1"],
        expected
    );
    assert!(hello_body["manifest"]["capabilities"]["provides"]
        .as_array()
        .unwrap()
        .contains(&json!("media-provider/v1")));
    subc_protocol::manifest::validate_hello_role_declarations(&hello_body).unwrap();
    cortexkit_role_media::describe::check_describe_value(&expected).unwrap();
    write_frame(&mut module, FrameType::HelloAck, 0, hello.header.corr, json!({"negotiated_ver":subc_protocol::PROTOCOL_VERSION, "subc_ops":[], "subc_capabilities":["config.gate"]})).await;
    let mut consumer = accept_without_vault(&daemon).await;
    let declare = read_frame(&mut module).await;
    let declaration: ConfigDeclareRequest = serde_json::from_slice(&declare.body).unwrap();
    let schema = Schema::new(declaration.schema).unwrap();
    assert!(PathBuf::from(declaration.user_file).ends_with("cortexkit/colliculus.jsonc"));
    write_frame(
        &mut module,
        FrameType::Response,
        0,
        declare.header.corr,
        json!({"op":"config.declare"}),
    )
    .await;
    let get = read_frame(&mut module).await;
    assert_eq!(
        serde_json::from_slice::<Value>(&get.body).unwrap()["op"],
        "config.get"
    );
    let starting = health(&mut module).await;
    assert_eq!(starting["status"], "ok");
    assert_eq!(starting["summary"], "Starting up");
    let early_bind = bind_reply(&mut module).await;
    assert_eq!(early_bind.header.ty, FrameType::Error);
    assert_eq!(
        serde_json::from_slice::<Value>(&early_bind.body).unwrap()["code"],
        "not_ready"
    );
    let get = if approval_pending {
        refuse_until_approved(&mut module, get.header.corr).await;
        announce_changed_settings(&mut module).await;
        settings_request(&mut module, "config.get").await
    } else {
        get.header.corr
    };
    let mut effective = schema.defaults();
    effective["realtime_concurrency"] = json!(9);
    answer_settings(&mut module, get, effective).await;
    let open = read_startup_routing_frame(&mut consumer).await;
    let body: Value = serde_json::from_slice(&open.body).unwrap();
    assert_eq!(body["target"]["module_id"], "striatum");
    // This daemon fake does not bind consumers through a registration channel,
    // so the SDK supplies the cached launch identity.
    assert_eq!(body["consumer_identity"]["module_id"], "colliculus-fixture");
    assert_eq!(body["consumer_identity"]["launch_nonce"], daemon.nonce);
    write_frame(
        &mut consumer,
        FrameType::Response,
        0,
        open.header.corr,
        json!({"op":"route.open", "route_channel":30, "route_epoch":1}),
    )
    .await;
    let request = read_startup_routing_frame(&mut consumer).await;
    assert_eq!(
        serde_json::from_slice::<Value>(&request.body).unwrap()["method"],
        "role.describe"
    );
    write_frame(
        &mut consumer,
        FrameType::Response,
        30,
        request.header.corr,
        json!({"result":cortexkit_role_routing::describe::RoleDescribe::new(vec![], false)}),
    )
    .await;
    let report = timeout(Duration::from_secs(5), async {
        loop {
            let report = health(&mut module).await;
            if report["status"] == "ok" {
                break report;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(report["detail"].as_str().unwrap().contains("limit 9"));
    let bound = bind_reserved_management(&mut module, "astrocyte").await;
    assert_eq!(bound.header.ty, FrameType::Response);
    let requests = [
        ("role.describe", json!({}), None),
        (
            "media.status",
            json!({"job_id":"invented-job"}),
            Some("unknown_job"),
        ),
        ("usage.read", json!({"limit":10}), None),
        (
            "context.for_agent",
            json!({"agent_id":"invented-agent", "purpose":"bias"}),
            Some("unknown_agent"),
        ),
        (
            "media.upload_begin",
            json!({"mime":"audio/wav", "bytes":4, "sha256":"a".repeat(64)}),
            None,
        ),
    ];
    for (index, (method, params, error)) in requests.into_iter().enumerate() {
        write_frame(
            &mut module,
            FrameType::Request,
            7,
            100 + index as u64,
            json!({"method":method, "params":params}),
        )
        .await;
        let response = read_frame(&mut module).await;
        let body: Value = serde_json::from_slice(&response.body).unwrap();
        if let Some(code) = error {
            assert_eq!(response.header.ty, FrameType::Error);
            assert_eq!(body["code"], code);
        } else {
            assert_eq!(response.header.ty, FrameType::Response);
            if method == "role.describe" {
                assert_eq!(body["result"], expected);
            }
        }
    }
    assert!(daemon
        .directory
        .path()
        .join("data/cortexkit/colliculus/media.sqlite")
        .is_file());
    drop(module);
    exit_success(&mut child).await;
}

/// Registers the module and gives it its default settings.
async fn register_with_settings(module: &mut TcpStream) {
    let hello = read_frame(module).await;
    write_frame(module, FrameType::HelloAck, 0, hello.header.corr, json!({"negotiated_ver":subc_protocol::PROTOCOL_VERSION, "subc_ops":[], "subc_capabilities":["config.gate"]})).await;
    accept_declaration(module).await;
    let get = settings_request(module, "config.get").await;
    answer_settings(module, get, json!({})).await;
}

/// The settings arrive while the module still connects to the others. When that
/// fails, waiting for it must not keep the module alive.
#[tokio::test]
async fn supervised_startup_stops_when_the_other_modules_cant_be_reached() {
    let daemon = Daemon::new().await;
    let mut child = daemon.spawn("real").await;
    let (mut module, _) = daemon.accept().await;
    register_with_settings(&mut module).await;
    // The second connection opens, but nobody answers on it.
    let status = timeout(Duration::from_secs(30), child.wait()).await;
    assert!(!status.expect("the module must stop").unwrap().success());
}

/// The daemon restarts a program that ended, but not one that says it is degraded.
#[tokio::test]
async fn supervised_startup_ends_with_the_error_when_recovery_fails() {
    let daemon = Daemon::new().await;
    let mut child = daemon.spawn("real-broken-store").await;
    let (mut module, _) = daemon.accept().await;
    // The module opened and migrated its store before it connected. Recovery is the
    // first to read this table.
    let store = daemon
        .directory
        .path()
        .join("data/cortexkit/colliculus/media.sqlite");
    rusqlite::Connection::open(store)
        .unwrap()
        .execute_batch("DROP TABLE tool_jobs")
        .unwrap();
    register_with_settings(&mut module).await;
    let _consumer = accept_without_vault(&daemon).await;
    // The child checks the error itself and then exits successfully.
    let status = timeout(Duration::from_secs(30), child.wait()).await;
    assert!(status.expect("the module must stop").unwrap().success());
}

const DAMAGED_HEALTH_SUMMARY: &str = "Voice messages, calls and media don't work, because the database of Voice and Media is damaged. Run `ck doctor`.";

fn store_fixture(daemon: &Daemon) -> PathBuf {
    let path = daemon
        .directory
        .path()
        .join("data/cortexkit/colliculus/media.sqlite");
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    path
}

fn migrated_store(path: &std::path::Path) -> colliculus_core::store::Store {
    let mut store = colliculus_core::store::Store::open(path).unwrap();
    super::super::migrate(&mut store).unwrap();
    store
}

fn page_offset(connection: &rusqlite::Connection, table: &str) -> usize {
    let page: u32 = connection
        .query_row(
            "SELECT rootpage FROM sqlite_schema WHERE name = ?1",
            [table],
            |row| row.get(0),
        )
        .unwrap();
    let size: u32 = connection
        .query_row("PRAGMA page_size", [], |row| row.get(0))
        .unwrap();
    assert!(page > 1, "the fixture must damage just the named table");
    usize::try_from(u64::from(page - 1) * u64::from(size)).unwrap()
}

fn break_page(path: &std::path::Path, at: usize) {
    let mut bytes = std::fs::read(path).unwrap();
    bytes[at] = 0xff; // This is not a valid SQLite b-tree page type.
    std::fs::write(path, bytes).unwrap();
}

fn store_files(path: &std::path::Path) -> Vec<Option<Vec<u8>>> {
    [
        "media.sqlite",
        "media.sqlite-wal",
        "media.sqlite-shm",
        "media.sqlite-journal",
        "media.sqlite.usage-high-water",
        "media.sqlite.limits",
    ]
    .into_iter()
    .map(|name| match std::fs::read(path.with_file_name(name)) {
        Ok(bytes) => Some(bytes),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
        Err(error) => panic!("could not read {name}: {error}"),
    })
    .collect()
}

async fn register_store_fixture(daemon: &Daemon) -> TcpStream {
    let (mut module, _) = daemon.accept().await;
    let hello = read_frame(&mut module).await;
    assert_eq!(hello.header.ty, FrameType::Hello);
    let body: Value = serde_json::from_slice(&hello.body).unwrap();
    assert_eq!(
        body["manifest"]["role_declarations"]["media-provider/v1"]["engines"],
        json!([])
    );
    assert_eq!(body["manifest"]["ready"], Value::Null);
    write_frame(
        &mut module,
        FrameType::HelloAck,
        0,
        hello.header.corr,
        json!({
            "negotiated_ver":subc_protocol::PROTOCOL_VERSION,
            "subc_ops":["catalog.update", "catalog.update_role_declarations"],
            "subc_capabilities":["config.gate"],
        }),
    )
    .await;
    accept_declaration(&mut module).await;
    let get = settings_request(&mut module, "config.get").await;
    answer_settings(&mut module, get, json!({})).await;
    module
}

async fn assert_damaged_health_and_bind(module: &mut TcpStream) {
    let report = health(module).await;
    assert_eq!(report["status"], "failing");
    assert_eq!(report["summary"], DAMAGED_HEALTH_SUMMARY);
    assert!(report.get("detail").is_none());
    assert_eq!(report["causes"][0]["code"], "database_damaged");
    assert_eq!(report["causes"][0]["module"], "cortexkit-store");
    let bind = bind_reply(module).await;
    assert_eq!(bind.header.ty, FrameType::Error);
    let refusal: Value = serde_json::from_slice(&bind.body).unwrap();
    // Not "not_ready", which makes callers ask again for ever.
    assert_eq!(refusal["code"], "store_damaged");
    assert_eq!(refusal["message"], DAMAGED_HEALTH_SUMMARY);
    assert_eq!(refusal["detail"]["retryable"], false);
    assert_eq!(refusal["detail"]["causes"][0]["code"], "database_damaged");
}

async fn stop_store_fixture(module: &mut TcpStream, child: &mut Child) {
    assert!(child.try_wait().unwrap().is_none());
    write_bytes(module, FrameType::Goodbye, 0, 0, false, Vec::new()).await;
    exit_success(child).await;
}

async fn damaged_before_registration(
    make_damaged: impl FnOnce(&std::path::Path),
    code: rusqlite::ErrorCode,
    during_migration: bool,
) {
    let daemon = Daemon::new().await;
    let path = store_fixture(&daemon);
    make_damaged(&path);
    std::fs::write(
        path.with_file_name("media.sqlite.usage-high-water"),
        b"invented high-water mark",
    )
    .unwrap();
    std::fs::write(
        path.with_file_name("media.sqlite.limits"),
        b"invented limits",
    )
    .unwrap();
    let before = store_files(&path);
    let error = if during_migration {
        let mut store = colliculus_core::store::Store::open(&path).unwrap();
        let Err(colliculus_core::store::UpgradeError::Store(error)) =
            super::super::migrate(&mut store)
        else {
            panic!("the fixture must fail during migration");
        };
        error
    } else {
        let Err(error) = colliculus_core::store::Store::open(&path) else {
            panic!("the fixture must fail during Store::open");
        };
        error
    };
    assert_eq!(error.sqlite_error_code(), Some(code));
    assert_eq!(store_files(&path), before);

    let mut child = daemon.spawn("real").await;
    let mut module = register_store_fixture(&daemon).await;
    assert_damaged_health_and_bind(&mut module).await;

    // A settings change cannot restart recovery or take the module out of failing health.
    announce_changed_settings(&mut module).await;
    let get = settings_request(&mut module, "config.get").await;
    answer_settings(&mut module, get, json!({"realtime_concurrency":9})).await;
    assert_damaged_health_and_bind(&mut module).await;
    assert_eq!(store_files(&path), before);
    stop_store_fixture(&mut module, &mut child).await;
    assert_eq!(store_files(&path), before);
}

#[tokio::test]
async fn supervised_startup_store_not_a_database_stays_registered() {
    damaged_before_registration(
        |path| std::fs::write(path, b"not SQLite".repeat(64)).unwrap(),
        rusqlite::ErrorCode::NotADatabase,
        false,
    )
    .await;
}

#[tokio::test]
async fn supervised_startup_store_with_damaged_schema_stays_registered() {
    damaged_before_registration(
        |path| {
            drop(migrated_store(path));
            break_page(path, 100); // The schema b-tree begins after the file header.
        },
        rusqlite::ErrorCode::DatabaseCorrupt,
        false,
    )
    .await;
}

#[tokio::test]
async fn supervised_startup_store_damage_in_migration_stays_registered() {
    damaged_before_registration(
        |path| {
            let mut store = colliculus_core::store::Store::open(path).unwrap();
            let earlier: Vec<_> = super::super::store_migrations()
                .filter(|step| !(step.module == "media_tasks" && step.version == 2))
                .collect();
            store.upgrade(&earlier).unwrap();
            let at = page_offset(store.connection(), "usage_feed_identity");
            drop(store);
            break_page(path, at);
        },
        rusqlite::ErrorCode::DatabaseCorrupt,
        true,
    )
    .await;
}

async fn damaged_after_registration(table: &str, bootstrapped: bool) {
    let daemon = Daemon::new().await;
    let path = store_fixture(&daemon);
    let store = migrated_store(&path);
    let at = page_offset(store.connection(), table);
    drop(store);
    break_page(&path, at);
    let mut store = colliculus_core::store::Store::open(&path).unwrap();
    super::super::migrate(&mut store).unwrap();
    drop(store);
    std::fs::write(
        path.with_file_name("media.sqlite.usage-high-water"),
        b"invented high-water mark",
    )
    .unwrap();
    std::fs::write(
        path.with_file_name("media.sqlite.limits"),
        b"invented limits",
    )
    .unwrap();
    let before = store_files(&path);

    let mut child = daemon.spawn("real").await;
    let mut module = register_store_fixture(&daemon).await;
    let _consumer = accept_without_vault(&daemon).await;
    if bootstrapped {
        let update = read_frame(&mut module).await;
        let body: Value = serde_json::from_slice(&update.body).unwrap();
        assert_eq!(body["op"], "catalog.update_role_declarations");
        assert_eq!(
            body["role_declarations"]["media-provider/v1"]["engines"],
            json!([])
        );
        write_frame(
            &mut module,
            FrameType::Response,
            0,
            update.header.corr,
            json!({"op":"catalog.update_role_declarations"}),
        )
        .await;
    }
    // Nothing announces the moment at which start-up meets the damage.
    timeout(Duration::from_secs(5), async {
        while health(&mut module).await["status"] != "failing" {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("start-up must find the damage");
    assert_damaged_health_and_bind(&mut module).await;
    stop_store_fixture(&mut module, &mut child).await;
    let after = store_files(&path);
    assert_eq!(after[0].as_ref().unwrap()[at], 0xff);
    // Earlier startup steps can already have committed changes to the store.
    assert_eq!(after[1..], before[1..]);
}

#[tokio::test]
async fn supervised_startup_store_damage_in_bootstrap_stays_registered() {
    damaged_after_registration("engine_trials", false).await;
}

#[tokio::test]
async fn supervised_startup_store_damage_in_assembly_stays_registered() {
    damaged_after_registration("media_tasks", true).await;
}

#[tokio::test]
async fn supervised_startup_store_damage_in_recovery_stays_registered() {
    damaged_after_registration("usage_feed_identity", true).await;
}

#[tokio::test]
async fn supervised_startup_store_with_unread_startup_page_damage_still_starts() {
    let daemon = Daemon::new().await;
    let path = store_fixture(&daemon);
    let store = migrated_store(&path);
    store
        .connection()
        .execute_batch("CREATE TABLE fixture_unused (data TEXT);")
        .unwrap();
    let at = page_offset(store.connection(), "fixture_unused");
    drop(store);
    break_page(&path, at);

    let mut child = daemon.spawn("real").await;
    let mut module = register_store_fixture(&daemon).await;
    let _consumer = accept_without_vault(&daemon).await;
    timeout(Duration::from_secs(5), async {
        loop {
            let report = health(&mut module).await;
            if report["summary"] != "Starting up" {
                assert_ne!(report["status"], "failing");
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(bind_reply(&mut module).await.header.ty, FrameType::Response);
    stop_store_fixture(&mut module, &mut child).await;
    assert_eq!(std::fs::read(path).unwrap()[at], 0xff);
}

async fn startup_rejected_before_registration(daemon: &Daemon, mode: &str) {
    let mut child = daemon.spawn(mode).await;
    tokio::select! {
        result = daemon.listener.accept() => panic!("a store that prevents startup connected: {result:?}"),
        status = child.wait() => assert!(status.unwrap().success(), "the child checks the expected startup error"),
        () = tokio::time::sleep(Duration::from_secs(5)) => panic!("the child did not exit"),
    }
}

#[tokio::test]
async fn supervised_startup_store_written_by_a_newer_version_prevents_registration() {
    let daemon = Daemon::new().await;
    let path = store_fixture(&daemon);
    let store = migrated_store(&path);
    store
        .connection()
        .execute_batch("INSERT INTO colliculus_migrations VALUES ('future', 1);")
        .unwrap();
    drop(store);
    let before = store_files(&path);
    startup_rejected_before_registration(&daemon, "real-newer-store").await;
    assert_eq!(store_files(&path), before);
}

#[cfg(unix)]
#[tokio::test]
async fn supervised_startup_store_without_access_rights_prevents_registration() {
    use std::os::unix::fs::PermissionsExt;

    let daemon = Daemon::new().await;
    let path = store_fixture(&daemon);
    drop(migrated_store(&path));
    let before = store_files(&path);
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o000)).unwrap();
    // A privileged runner can open the file regardless of its permission bits.
    if let Err(error) = std::fs::OpenOptions::new().append(true).open(&path) {
        assert_eq!(error.kind(), std::io::ErrorKind::PermissionDenied);
        startup_rejected_before_registration(&daemon, "real-inaccessible-store").await;
    }
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
    assert_eq!(store_files(&path), before);
}

#[cfg(unix)]
#[tokio::test]
async fn supervised_startup_needs_no_launch_nonce_beside_the_registration_channel() {
    use subc_protocol::claim::{Claim, ClaimMintReply, ClaimPresentReply};

    let daemon = Daemon::new().await;
    let (mut module, mut child) = daemon.spawn_with_channel("real");
    assert_eq!(daemon.authenticate(&mut module).await, "client");
    let hello = read_frame(&mut module).await;
    assert_eq!(hello.header.ty, FrameType::Hello);
    let body: Value = serde_json::from_slice(&hello.body).unwrap();
    assert!(body.get("launch_nonce").is_none());
    write_frame(&mut module, FrameType::HelloAck, 0, hello.header.corr, json!({"negotiated_ver":subc_protocol::PROTOCOL_VERSION, "subc_ops":[], "subc_capabilities":["config.gate"]})).await;

    // The connection to the other modules proves itself with a claim that is
    // minted over the registration channel.
    let (mut consumer, _) = daemon.accept().await;
    let claim = uuid::Uuid::new_v4().to_string();
    let mint = timeout(Duration::from_secs(5), async {
        loop {
            let frame = read_frame(&mut module).await;
            let body: Value = serde_json::from_slice(&frame.body).unwrap();
            if body["op"] == "claim.mint" {
                assert_eq!(body["purpose"], "self");
                break frame;
            }
        }
    })
    .await
    .unwrap();
    write_frame(
        &mut module,
        FrameType::Response,
        0,
        mint.header.corr,
        json!(ClaimMintReply::new(Claim::new(&claim), 1)),
    )
    .await;
    let present = read_frame(&mut consumer).await;
    let body: Value = serde_json::from_slice(&present.body).unwrap();
    assert_eq!(body["op"], "claim.present");
    assert_eq!(body["claim"], claim);
    write_frame(
        &mut consumer,
        FrameType::Response,
        0,
        present.header.corr,
        json!(ClaimPresentReply::new()),
    )
    .await;
    let open = read_frame(&mut consumer).await;
    let body: Value = serde_json::from_slice(&open.body).unwrap();
    assert_eq!(body["target"]["module_id"], "claustrum");
    assert!(body.get("consumer_identity").is_none());
    child.kill().await.unwrap();
}

async fn bind(stream: &mut TcpStream) {
    assert_eq!(bind_reply(stream).await.header.ty, FrameType::Response);
}

async fn bind_reply(stream: &mut TcpStream) -> Frame {
    bind_reserved_management(stream, "callosum").await
}

async fn bind_reserved_management(stream: &mut TcpStream, module_id: &str) -> Frame {
    write_frame(
        stream,
        FrameType::Request,
        0,
        10,
        json!({
        "op":"route.bind", "route_channel":7, "epoch":1,
            "target":{"kind":"management_surface","module_id":"colliculus-fixture"},
            "identity":{"harness":"invented-harness", "session":"invented-session"},
            "principal":{"kind":"reserved", "module_id":module_id},
        }),
    )
    .await;
    read_frame(stream).await
}

#[tokio::test]
#[cfg(feature = "test-fakes")]
async fn engines_read_admits_only_app_readers_on_classic_routes() {
    let (handler, _) = super::super::sets::fully_declared_handler().await;
    handler.recover().await.unwrap();
    let (_handle, mut stream, serving, _) = serve_handler(handler, &[]).await;
    let callosum = json!({"kind":"reserved", "module_id":"callosum"});
    let direct = json!({"kind":"direct"});
    let required = colliculus_engines::rows::compiled_rows()
        .unwrap()
        .into_iter()
        .filter(|row| crate::describe::serves_kind(&row.engine.kind))
        .map(|row| {
            (
                row.engine.kind.as_str().to_owned(),
                row.engine.provider,
                row.engine.model,
                row.engine.local,
            )
        })
        .chain(
            crate::config::LocalSpeechModel::ALL
                .map(|model| ("transcribe".into(), "local".into(), model.id().into(), true)),
        )
        .collect::<std::collections::BTreeSet<_>>()
        .into_iter()
        .collect::<Vec<_>>();
    for (index, (principal, app, mode, refusal)) in [
        (callosum.clone(), None, "classic", None),
        (direct.clone(), Some("alfonso-desktop"), "classic", None),
        (direct.clone(), None, "classic", Some("not_admitted")),
        (direct, Some("another-app"), "classic", Some("not_admitted")),
        (
            json!({"kind":"reserved", "module_id":"astrocyte"}),
            None,
            "classic",
            Some("not_admitted"),
        ),
        (callosum.clone(), None, "flow", Some("not_admitted")),
        (callosum, None, "codemode", Some("not_admitted")),
    ]
    .into_iter()
    .enumerate()
    {
        let channel = 7 + index as u16;
        let mut bind = json!({
            "op":"route.bind", "route_channel":channel, "epoch":1,
            "target":{"kind":"management_surface","module_id":"colliculus-fixture"},
            "identity":{"harness":"invented-harness", "session":"invented-session"},
            "principal":principal, "call_mode":mode,
        });
        if let Some(app) = app {
            bind["operator_app"] = json!({"app":app,"pid":4242});
        }
        write_frame(&mut stream, FrameType::Request, 0, 10 + index as u64, bind).await;
        assert_eq!(read_frame(&mut stream).await.header.ty, FrameType::Response);
        write_frame(
            &mut stream,
            FrameType::Request,
            channel,
            100 + index as u64,
            json!({"method":"colliculus.engines", "params":{}, "principal":"reserved:callosum"}),
        )
        .await;
        let reply = read_frame(&mut stream).await;
        let body: Value = serde_json::from_slice(&reply.body).unwrap();
        if let Some(code) = refusal {
            assert_eq!(reply.header.ty, FrameType::Error, "{body}");
            assert_eq!(body["code"], code);
            assert_eq!(body["detail"]["class"], "permanent");
        } else {
            assert_eq!(reply.header.ty, FrameType::Response, "{body}");
            let actual = body["result"]["engines"]
                .as_array()
                .unwrap()
                .iter()
                .map(|row| {
                    (
                        row["kind"].as_str().unwrap().to_owned(),
                        row["provider"].as_str().unwrap().to_owned(),
                        row["model"].as_str().unwrap().to_owned(),
                        row["local"].as_bool().unwrap(),
                    )
                })
                .collect::<Vec<_>>();
            assert_eq!(actual, required);
            assert_eq!(body["result"]["automatic"], "local/qwen3-asr-1.7b");
        }
    }
    drop(stream);
    serving.await.unwrap().unwrap();
}

#[tokio::test]
async fn live_dictation_uses_route_identity_before_request_members() {
    use subc_protocol::{
        scope::{ScopeKind, ScopeStamp},
        Principal,
    };

    let handler = assembly(&Arc::new(Recording::default()));
    handler.recover().await.unwrap();
    let (_handle, mut stream, serving, _) = serve_handler(handler, &[]).await;
    let direct = Principal::Direct;
    let module = Principal::Reserved {
        module_id: "astrocyte".into(),
    };
    let devices = Principal::Reserved {
        module_id: "callosum".into(),
    };
    let scoped = |kind| ScopeStamp::new(module.clone(), "invented-scope", 1, kind);
    let denied = "not_admitted";
    let nonlocal = "stream_not_local";
    for (index, (caller, principal, app, mode, scope, expected)) in [
        (
            "Alfonso",
            &direct,
            Some("alfonso-desktop"),
            "classic",
            None,
            "invalid_params",
        ),
        ("module", &module, None, "classic", None, "invalid_params"),
        (
            "plain program or CLI",
            &direct,
            None,
            "classic",
            None,
            denied,
        ),
        (
            "different app",
            &direct,
            Some("another-app"),
            "classic",
            None,
            denied,
        ),
        (
            "Fonso",
            &module,
            None,
            "classic",
            Some(scoped(ScopeKind::Head)),
            denied,
        ),
        (
            "worker",
            &module,
            None,
            "classic",
            Some(scoped(ScopeKind::Worker)),
            denied,
        ),
        (
            "ephemeral session",
            &module,
            None,
            "classic",
            Some(scoped(ScopeKind::Ephemeral)),
            denied,
        ),
        ("code program", &module, None, "codemode", None, denied),
        ("automation", &module, None, "flow", None, denied),
        (
            "Connected Devices",
            &devices,
            None,
            "classic",
            None,
            nonlocal,
        ),
        (
            "Connected Devices automation",
            &devices,
            None,
            "flow",
            None,
            nonlocal,
        ),
        (
            "other computer",
            &direct,
            Some("alfonso-desktop"),
            "codemode",
            Some(scoped(ScopeKind::Federated)),
            nonlocal,
        ),
    ]
    .into_iter()
    .enumerate()
    {
        let channel = 7 + index as u16;
        let correlation = 10 + index as u64;
        let mut bind = json!({
            "op":"route.bind", "route_channel":channel, "epoch":1,
            "target":{"kind":"management_surface","module_id":"colliculus-fixture"},
            "identity":{"harness":"invented-harness", "session":"invented-session"},
            "principal":principal, "call_mode":mode,
        });
        if let Some(app) = app {
            bind["operator_app"] = json!({"app":app,"pid":4242});
        }
        if let Some(scope) = scope {
            bind["scope"] = json!(scope);
        }
        write_frame(&mut stream, FrameType::Request, 0, correlation, bind).await;
        assert_eq!(
            read_frame(&mut stream).await.header.ty,
            FrameType::Response,
            "{caller}"
        );

        for (i, method) in ["media.stream_transcribe", "media.stream_audio"]
            .into_iter()
            .enumerate()
        {
            // These are claims in the request, not facts attached to the route.
            let request = json!({"method":method, "params":null, "desktop_app":true,
                "operator_app":{"app":"alfonso-desktop", "pid":4242},
                "principal":{"kind":"reserved", "module_id":"astrocyte"}});
            for framed in [false, true] {
                let bytes = if framed {
                    subc_protocol::framed_body::encode(&request, b"unexpected payload").unwrap()
                } else {
                    serde_json::to_vec(&request).unwrap()
                };
                write_bytes(
                    &mut stream,
                    FrameType::Request,
                    channel,
                    100 + 4 * index as u64 + 2 * i as u64 + u64::from(framed),
                    framed,
                    bytes,
                )
                .await;
                let reply = read_frame(&mut stream).await;
                let body: Value = serde_json::from_slice(&reply.body).unwrap();
                // This fixture doesn't serve audio, so an admitted unary audio
                // request reaches the availability check, not the decoder.
                let expected =
                    if expected == "invalid_params" && method == "media.stream_audio" && !framed {
                        "unsupported"
                    } else {
                        expected
                    };
                assert_eq!(reply.header.ty, FrameType::Error, "{caller}: {method}");
                assert_eq!(body["code"], expected, "{caller}: {method}");
                if expected == denied {
                    assert_eq!(
                        body["message"],
                        "Only Alfonso and CortexKit's own modules can use live dictation."
                    );
                    assert_eq!(body["detail"]["class"], "permanent");
                    assert_eq!(body["detail"]["causes"][0]["code"], "not_allowed_here");
                }
            }
        }
    }
    drop(stream);
    serving.await.unwrap().unwrap();
}

#[tokio::test]
async fn an_automation_route_reaches_only_the_reads_of_the_module() {
    let handler = assembly(&Arc::new(Recording::default()));
    handler.recover().await.unwrap();
    let (_handle, mut stream, serving, _) = serve_handler(handler, &[]).await;
    write_frame(
        &mut stream,
        FrameType::Request,
        0,
        10,
        json!({
            "op":"route.bind", "route_channel":7, "epoch":1,
            "target":{"kind":"management_surface","module_id":"colliculus-fixture"},
            "identity":{"harness":"invented-harness", "session":"invented-session"},
            "principal":{"kind":"reserved", "module_id":"callosum"},
            "call_mode":"flow",
        }),
    )
    .await;
    assert_eq!(read_frame(&mut stream).await.header.ty, FrameType::Response);
    // `callosum` may submit and watch on an ordinary route, so the mode alone
    // is what refuses these, the streamed watch included.
    for (index, (method, admitted)) in [
        ("media.submit", false),
        ("realtime.watch", false),
        ("colliculus.engines", false),
        ("role.describe", true),
        ("colliculus.unpriced_engines", true),
    ]
    .into_iter()
    .enumerate()
    {
        write_frame(
            &mut stream,
            FrameType::Request,
            7,
            100 + index as u64,
            json!({"method":method, "params":{}}),
        )
        .await;
        let response = read_frame(&mut stream).await;
        if admitted {
            assert_eq!(response.header.ty, FrameType::Response, "{method}");
        } else {
            assert_eq!(response.header.ty, FrameType::Error, "{method}");
            let error: Value = serde_json::from_slice(&response.body).unwrap();
            assert_eq!(error["code"], "not_admitted", "{method}");
        }
    }
    drop(stream);
    let _ = serving.await;
}

#[tokio::test]
async fn image_tools_reserve_the_colliculus_principal_on_all_management_request_forms() {
    for enabled in [false, true] {
        let recording = Arc::new(Recording::default());
        let handler = assembly(&recording);
        let handler = if enabled {
            handler
        } else {
            handler.without_image_tools_for_test()
        };
        handler.recover().await.unwrap();
        let (_handle, mut stream, serving, _) = serve_handler(handler, &[]).await;
        let bound = bind_reserved_management(&mut stream, "colliculus").await;
        assert_eq!(bound.header.ty, FrameType::Response);

        let code = if enabled {
            "not_admitted"
        } else {
            "media.status"
        };
        let mut requests = vec![(
            json!({"method":"media.status", "params":{"job_id":"invented-job"}}),
            code,
        )];
        if enabled {
            for method in [
                "media.submit",
                "media.read",
                "media.stream_transcribe",
                "realtime.watch",
            ] {
                requests.push((json!({"method":method, "params":{}}), "not_admitted"));
            }
        }
        requests.push((json!({"params":{}}), "invalid_params"));
        for (index, (request, code)) in requests.into_iter().enumerate() {
            write_frame(
                &mut stream,
                FrameType::Request,
                7,
                100 + index as u64,
                request,
            )
            .await;
            let response = read_frame(&mut stream).await;
            assert_eq!(response.header.ty, FrameType::Error);
            let error: Value = serde_json::from_slice(&response.body).unwrap();
            assert_eq!(error["code"], code);
        }

        let framed = subc_protocol::framed_body::encode(
            &json!({"method":"media.upload_append", "params":{"upload_id":"invented-upload", "offset":0}}),
            b"some audio",
        ).unwrap();
        write_bytes(&mut stream, FrameType::Request, 7, 200, true, framed).await;
        let response = read_frame(&mut stream).await;
        assert_eq!(response.header.ty, FrameType::Error);
        let error: Value = serde_json::from_slice(&response.body).unwrap();
        if enabled {
            assert_eq!(error["code"], "not_admitted");
            assert!(recording.requests.lock().unwrap().is_empty());
        } else {
            assert_eq!(error["code"], "upload_append_framed");
            let requests = recording.requests.lock().unwrap();
            assert_eq!(requests.len(), 2);
            assert!(requests
                .iter()
                .all(|(principal, _)| principal == "reserved:colliculus"));
        }
        drop(stream);
        serving.await.unwrap().unwrap();
    }
}

async fn health<S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin>(stream: &mut S) -> Value {
    write_frame(
        stream,
        FrameType::Request,
        0,
        20,
        json!({"op":"health.check"}),
    )
    .await;
    let reply = read_frame(stream).await;
    assert_eq!(reply.header.corr, 20);
    assert_eq!(reply.header.ty, FrameType::Response);
    serde_json::from_slice(&reply.body).unwrap()
}

#[tokio::test]
async fn health_check_includes_startup_summary_and_omits_it_when_ready() {
    let handler = assembly(&Arc::new(Recording::default()));
    let (_handle, mut stream, serving, _) = serve_handler(handler.clone(), &[]).await;

    let report = health(&mut stream).await;
    assert_eq!(report["status"], "ok");
    assert_eq!(report["summary"], "Starting up");

    handler.recover().await.unwrap();
    let report = health(&mut stream).await;
    assert_eq!(report["status"], "ok");
    assert!(report.get("summary").is_none());

    drop(stream);
    serving.await.unwrap().unwrap();
}

async fn exit_success(child: &mut Child) {
    assert!(timeout(Duration::from_secs(5), child.wait())
        .await
        .expect("module must exit promptly")
        .unwrap()
        .success());
}

#[tokio::test]
async fn daemon_eof_ends_the_supervised_process() {
    let daemon = Daemon::new().await;
    let mut child = daemon.spawn("plain").await;
    let mut stream = daemon.module().await;
    let _ = health(&mut stream).await;
    drop(stream);
    exit_success(&mut child).await;
}

#[cfg(unix)]
#[tokio::test]
async fn inherited_registration_eof_exits_nonzero() {
    let daemon = Daemon::new().await;
    let (stream, mut child) = daemon.inherited_module().await;
    drop(stream);
    let status = timeout(Duration::from_secs(5), child.wait())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(status.code(), Some(1));
}

// On macOS, shutting down the fake daemon's read half does not fail the module's next write.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn inherited_registration_reset_exits_nonzero() {
    let daemon = Daemon::new().await;
    let (stream, mut child) = daemon.inherited_module().await;
    let stream = stream.into_std().unwrap();
    // Keep the daemon's writer open, but refuse the module's next reply so
    // the SDK observes a writer disconnect rather than an orderly read EOF.
    stream.shutdown(std::net::Shutdown::Read).unwrap();
    let mut stream = tokio::net::UnixStream::from_std(stream).unwrap();
    write_frame(
        &mut stream,
        FrameType::Request,
        0,
        21,
        json!({"op":"health.check"}),
    )
    .await;
    let status = timeout(Duration::from_secs(5), child.wait())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(status.code(), Some(1));
}

#[cfg(unix)]
#[tokio::test]
async fn inherited_registration_goodbye_exits_zero() {
    let daemon = Daemon::new().await;
    let (mut stream, mut child) = daemon.inherited_module().await;
    write_bytes(&mut stream, FrameType::Goodbye, 0, 0, false, Vec::new()).await;
    exit_success(&mut child).await;
}

#[tokio::test]
async fn health_control_stays_responsive_with_a_blocked_job() {
    let daemon = Daemon::new().await;
    let mut child = daemon.spawn("locked").await;
    let mut stream = daemon.module().await;
    bind(&mut stream).await;
    write_frame(
        &mut stream,
        FrameType::Request,
        7,
        50,
        json!({
            "method":"media.status", "params":{"job_id":"invented-job"},
        }),
    )
    .await;
    let report = health(&mut stream).await;
    assert_eq!(report["status"], "ok");
    drop(stream);
    exit_success(&mut child).await;
}

#[cfg(unix)]
#[tokio::test]
async fn supervisor_signals_keep_the_signal_exit_status() {
    use std::os::unix::process::ExitStatusExt;
    for (name, number) in [
        ("TERM", signal_hook::consts::SIGTERM),
        ("INT", signal_hook::consts::SIGINT),
    ] {
        let daemon = Daemon::new().await;
        let mut child = daemon.spawn("plain").await;
        let mut stream = daemon.module().await;
        let _ = health(&mut stream).await;
        assert!(Command::new("kill")
            .args([format!("-{name}"), child.id().unwrap().to_string()])
            .status()
            .await
            .unwrap()
            .success());
        let status = timeout(Duration::from_secs(5), child.wait())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(status.signal(), Some(number));
    }
}

#[tokio::test]
async fn sdk_supplies_legacy_launch_identity_without_explicit_call_options() {
    let daemon = Daemon::new().await;
    let mut child = daemon.spawn("nonce").await;
    let (mut consumer, role) = daemon.accept().await;
    assert_eq!(role, "client");
    let mut module = daemon.module().await;
    for (index, module_id) in ["routing", "claustrum"].iter().enumerate() {
        let open = read_frame(&mut consumer).await;
        let body: Value = serde_json::from_slice(&open.body).unwrap();
        assert_eq!(body["op"], "route.open");
        assert_eq!(body["target"]["module_id"], *module_id);
        // This daemon fake has no registration channel, so the SDK uses its
        // cached launch nonce even though Colliculus leaves call options empty.
        assert_eq!(body["consumer_identity"]["module_id"], "colliculus-fixture");
        assert_eq!(body["consumer_identity"]["launch_nonce"], daemon.nonce);
        let channel = 30 + index as u16;
        write_frame(
            &mut consumer,
            FrameType::Response,
            0,
            open.header.corr,
            json!({
                "op":"route.open", "route_channel":channel, "route_epoch":1,
            }),
        )
        .await;
        let request = read_frame(&mut consumer).await;
        assert_eq!(request.header.channel, channel);
        write_frame(
            &mut consumer,
            FrameType::Response,
            channel,
            request.header.corr,
            json!({}),
        )
        .await;
    }
    let _ = health(&mut module).await;
    drop(module);
    exit_success(&mut child).await;
}

#[tokio::test]
async fn every_management_operation_reaches_its_owner_with_the_attested_principal() {
    let daemon = Daemon::new().await;
    let mut child = daemon.spawn("plain").await;
    let mut stream = daemon.module().await;
    bind(&mut stream).await;
    let requests = [
        (
            "media.upload_begin",
            json!({"mime":"audio/wav", "bytes":4, "sha256":"a".repeat(64)}),
        ),
        (
            "media.upload_append",
            json!({"upload_id":"invented-upload", "offset":0, "data":"AP+Aew=="}),
        ),
        (
            "media.upload_commit",
            json!({"upload_id":"invented-upload"}),
        ),
        (
            "media.upload_status",
            json!({"upload_id":"invented-upload"}),
        ),
        (
            "media.read",
            json!({"object_id":"invented-object", "offset":0, "length":4}),
        ),
        (
            "media.submit",
            json!({"client_job_id":"invented-client-job", "kind":"transcribe", "model":"gpt-transcribe", "decision_id":"invented-decision", "input":{"audio":{"mime":"audio/wav","bytes":4,"sha256":"a".repeat(64),"object_id":"invented-object"}}}),
        ),
        ("media.status", json!({"job_id":"invented-job"})),
        ("media.result", json!({"job_id":"invented-job"})),
        ("media.cancel", json!({"job_id":"invented-job"})),
        (
            "context.for_agent",
            json!({"agent_id":"invented-agent", "purpose":"bias"}),
        ),
        ("usage.read", json!({"limit":10})),
        ("usage.ack", json!({"through_seq":3})),
    ];
    for (index, (method, params)) in requests.into_iter().enumerate() {
        write_frame(
            &mut stream,
            FrameType::Request,
            7,
            100 + index as u64,
            json!({"method":method, "params":params, "principal":"forged-body-principal"}),
        )
        .await;
        let response = read_frame(&mut stream).await;
        assert_eq!(response.header.ty, FrameType::Error);
        let body: Value = serde_json::from_slice(&response.body).unwrap();
        assert_eq!(body["code"], method);
        assert_eq!(body["detail"]["principal"], "reserved:callosum");
        assert_eq!(body["detail"]["request"], params);
    }
    write_frame(
        &mut stream,
        FrameType::Request,
        7,
        200,
        json!({"method":"role.describe", "params":{}}),
    )
    .await;
    let response = read_frame(&mut stream).await;
    assert_eq!(response.header.ty, FrameType::Response);
    let mut body: serde_json::Map<String, Value> = serde_json::from_slice(&response.body).unwrap();
    let answer = body
        .remove("result")
        .expect("success replies use the result envelope");
    assert!(body.is_empty(), "the envelope carries nothing but result");
    let describe: cortexkit_role_media::describe::Describe =
        serde_json::from_value(answer).unwrap();
    assert_eq!(describe, crate::describe::describe().unwrap());
    drop(stream);
    exit_success(&mut child).await;
}

#[tokio::test]
async fn framed_upload_uses_the_sdk_payload_and_refuses_mixed_forms() {
    let daemon = Daemon::new().await;
    let mut child = daemon.spawn("plain").await;
    let mut stream = daemon.module().await;
    bind(&mut stream).await;
    let params = json!({"upload_id":"invented-upload", "offset":17});
    let bytes = [0, 0xff, 0x80, b'{'];
    let body = subc_protocol::framed_body::encode(
        &json!({"method":"media.upload_append", "params":params}),
        &bytes,
    )
    .unwrap();
    write_bytes(&mut stream, FrameType::Request, 7, 300, true, body).await;
    let response = read_frame(&mut stream).await;
    assert_eq!(response.header.ty, FrameType::Error);
    let response: Value = serde_json::from_slice(&response.body).unwrap();
    assert_eq!(response["code"], "upload_append_framed");
    assert_eq!(response["detail"]["principal"], "reserved:callosum");
    assert_eq!(response["detail"]["request"], params);
    assert_eq!(response["detail"]["payload"], json!(bytes));
    for (method, params, field) in [
        (
            "media.upload_append",
            json!({"upload_id":"invented-upload", "offset":17, "data":"AA=="}),
            "data",
        ),
        ("media.submit", json!({}), "method"),
    ] {
        let body =
            subc_protocol::framed_body::encode(&json!({"method":method, "params":params}), &bytes)
                .unwrap();
        write_bytes(&mut stream, FrameType::Request, 7, 301, true, body).await;
        let response = read_frame(&mut stream).await;
        let response: Value = serde_json::from_slice(&response.body).unwrap();
        assert_eq!(response["code"], "invalid_params");
        assert_eq!(response["detail"]["field"], field);
    }
    write_bytes(&mut stream, FrameType::Request, 7, 302, true, vec![0xff]).await;
    let response = read_frame(&mut stream).await;
    let response: Value = serde_json::from_slice(&response.body).unwrap();
    assert_eq!(response["code"], "invalid_params");
    assert_eq!(response["detail"]["field"], "payload");
    drop(stream);
    exit_success(&mut child).await;
}
