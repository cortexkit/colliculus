use super::*;
use sha2::{Digest, Sha256};
use std::path::PathBuf;

const TOKEN_REF: &str = "example-token-reference";

fn directory() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../samples/phone-voice-front-v1")
}

async fn exchange(f: &FrontFixture, tag: &str, method: &str, params: Value) -> Value {
    let bytes = serde_json::to_vec(&json!({"method":method,"params":params})).unwrap();
    let (frame, answer) = match f.handler.request_as("reader", &bytes).await {
        subc_client_rs::HandlerOutcome::Response(bytes) => {
            ("response", serde_json::from_slice::<Value>(&bytes).unwrap())
        }
        subc_client_rs::HandlerOutcome::ErrorWithDetail {
            code,
            message,
            detail,
        } => (
            "error",
            json!({"code":code,"message":message,"detail":detail}),
        ),
        _ => panic!("sample must have a unary answer"),
    };
    json!({"tag":tag,"request":{"method":method,"params":params},"frame":frame,"answer":answer})
}

fn watch(tag: &str, event: cortexkit_role_media::realtime::WatchEvent) -> Value {
    cortexkit_role_media::realtime::check_watch_event(&event).unwrap();
    json!({"tag":tag,"request":{"method":"realtime.watch","params":{"call_id":"invented-call"}},"frame":"stream_data","answer":event})
}

async fn served() -> std::collections::BTreeMap<String, Vec<u8>> {
    let mut exchanges = vec![];
    for reason in ["no_head", "fork_unsupported", "fork_refused"] {
        let f = FrontFixture::new();
        f.handler.recover().await.unwrap();
        match reason {
            "no_head" => f.directory.locate.store(1, Ordering::SeqCst),
            "fork_unsupported" => f.describe(false),
            "fork_refused" => f.runner.script(
                "session.fork_prepare",
                vec![RunnerReply::Refused(json!({"code":"scope_owner_mismatch"}))],
            ),
            _ => unreachable!(),
        }
        let sample = exchange(
            &f,
            &format!("token_{reason}"),
            "realtime.token",
            serde_json::to_value(f.request()).unwrap(),
        )
        .await;
        assert_eq!(sample["answer"]["detail"]["reason"], reason);
        exchanges.push(sample);
        f.f.calls.shutdown().await;
    }
    let f = FrontFixture::new();
    f.handler.recover().await.unwrap();
    let mut minted = exchange(
        &f,
        "token_ok",
        "realtime.token",
        serde_json::to_value(f.request()).unwrap(),
    )
    .await;
    let token: TokenAnswer = serde_json::from_value(minted["answer"]["result"].clone()).unwrap();
    assert_eq!(
        token.connect_url.as_deref(),
        Some("https://127.0.0.1/v1/realtime/calls")
    );
    minted["answer"]["result"]["token"] = json!("invented-not-a-valid-secret");
    minted["answer"]["result"]["token_ref"] = json!(TOKEN_REF);
    exchanges.push(minted);
    let mut started = exchange(&f, "call_started", "realtime.call_started", json!({"call_id":"invented-call","token_ref":token.token_ref,"vendor_session_id":"invented-vendor-call"})).await;
    assert_eq!(started["frame"], "response");
    started["request"]["params"]["token_ref"] = json!(TOKEN_REF);
    exchanges.push(started);
    let mut events =
        f.f.calls
            .watch("reader", WatchRequest::new("invented-call".into()))
            .unwrap();
    exchanges.push(watch("watch_started", events.initial));
    let updates = f.adapter.calls.lock().unwrap().last().unwrap().2.clone();
    for (index, (tool, arguments)) in [
        ("ask", r#"{"question":"Invented question"}"#),
        ("hand_off", r#"{"urgent":false}"#),
    ]
    .into_iter()
    .enumerate()
    {
        updates
            .send(CallUpdate::FunctionCall(
                colliculus_engines::engine::realtime::FunctionCall {
                    response_id: format!("response-{index}"),
                    call_id: format!("tool-{index}"),
                    name: tool.into(),
                    arguments: arguments.into(),
                },
            ))
            .unwrap();
        let event = events.events.recv().await.unwrap();
        assert_eq!(event.tool.as_ref().unwrap().as_str(), tool);
        exchanges.push(watch(&format!("watch_tool_call_{tool}"), event));
    }
    exchanges.push(
        exchange(
            &f,
            "call_ended",
            "realtime.call_ended",
            json!({"call_id":"invented-call"}),
        )
        .await,
    );
    exchanges.push(watch("watch_ended", events.events.recv().await.unwrap()));
    f.f.calls.shutdown().await;
    exchanges
        .into_iter()
        .map(|sample| {
            let name = format!("{}.json", sample["tag"].as_str().unwrap());
            let mut bytes = serde_json::to_vec_pretty(&sample).unwrap();
            bytes.push(b'\n');
            (name, bytes)
        })
        .collect()
}

fn checksums() -> String {
    let mut files: Vec<_> = std::fs::read_dir(directory())
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.file_name().unwrap() != "SHA256SUMS")
        .collect();
    files.sort();
    files
        .into_iter()
        .map(|path| {
            format!(
                "{:x}  {}\n",
                Sha256::digest(std::fs::read(&path).unwrap()),
                path.file_name().unwrap().to_str().unwrap()
            )
        })
        .collect()
}

#[tokio::test(start_paused = true)]
async fn phone_voice_front_samples_replay_served_handler_bytes() {
    let served = served().await;
    let files: std::collections::BTreeSet<_> = std::fs::read_dir(directory())
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    let expected = served
        .keys()
        .cloned()
        .chain(["README.md".into(), "SHA256SUMS".into()])
        .collect();
    assert_eq!(files, expected);
    for (name, bytes) in served {
        assert_eq!(
            std::fs::read(directory().join(&name)).unwrap(),
            bytes,
            "{name}"
        );
    }
    assert_eq!(
        std::fs::read_to_string(directory().join("SHA256SUMS")).unwrap(),
        checksums()
    );
}

#[tokio::test(start_paused = true)]
#[ignore = "maintainer generator: rewrites phone voice-front samples and SHA256SUMS"]
async fn regenerate_phone_voice_front_samples() {
    for (name, bytes) in served().await {
        std::fs::write(directory().join(name), bytes).unwrap();
    }
    std::fs::write(directory().join("SHA256SUMS"), checksums()).unwrap();
}
