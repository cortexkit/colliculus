use super::*;
use crate::engine::realtime::{VoiceSessionConfig, VoiceTool};
use std::collections::BTreeSet;

// https://developers.openai.com/api/reference/resources/realtime/subresources/client_secrets/methods/create
// The API schema permits nested ASR in a realtime session. The model-specific
// guide differs; VENDOR.md records the accepted ambiguity and required live check.
// https://platform.openai.com/docs/guides/realtime-webrtc#handle-media-and-events
// WebRTC negotiates its media format through SDP; both format fields are omitted.
// https://developers.openai.com/api/docs/guides/realtime-vad documents semantic_vad
// and its eagerness; the session reference documents audio.input.noise_reduction.
fn voice_config() -> SessionConfig {
    SessionConfig::VoiceFront(VoiceSessionConfig {
        model: "invented-routed-model".into(),
        transcription_model: "invented-transcription-model".into(),
        voice: "marin".into(),
        instructions: "Invented front instructions".into(),
        tools: vec![
            VoiceTool {
                name: "ask".into(),
                description: "Look up an answer".into(),
                parameters: serde_json::json!({"type":"object","properties":{"question":{"type":"string"}},"required":["question"],"additionalProperties":false}),
            },
            VoiceTool {
                name: "hand_off".into(),
                description: "Pass on the person's words".into(),
                parameters: serde_json::json!({"type":"object","properties":{"urgent":{"type":"boolean"}},"required":["urgent"],"additionalProperties":false}),
            },
        ],
    })
}

#[tokio::test]
async fn voice_mint_uses_supplied_model_instructions_voice_and_tool_schemas() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/realtime/client_secrets"))
        .respond_with(ResponseTemplate::new(200).set_body_raw(MINT_REPLY, "application/json"))
        .expect(1)
        .mount(&server)
        .await;
    let mut request = mint_request(server.uri());
    request.session = voice_config();
    OpenAi::new().mint(request).await.unwrap();
    let requests = server.received_requests().await.unwrap();
    let body: Value = serde_json::from_slice(&requests[0].body).unwrap();
    assert_eq!(
        body,
        serde_json::json!({
            "expires_after":{"anchor":"created_at","seconds":60},
            "session": {
                "type":"realtime","model":"invented-routed-model",
                "instructions":"Invented front instructions","tool_choice":"auto",
                "audio":{"input":{"transcription":{"model":"invented-transcription-model"},
                                  "noise_reduction":{"type":"near_field"},
                                  "turn_detection":{"type":"semantic_vad","eagerness":"low"}},
                         "output":{"voice":"marin"}},
                "tools":[
                    {"type":"function","name":"ask","description":"Look up an answer",
                     "parameters":{"type":"object","properties":{"question":{"type":"string"}},"required":["question"],"additionalProperties":false}},
                    {"type":"function","name":"hand_off","description":"Pass on the person's words",
                     "parameters":{"type":"object","properties":{"urgent":{"type":"boolean"}},"required":["urgent"],"additionalProperties":false}}
                ]
            }
        })
    );
}

fn ingest(state: &mut state::State, frame: &str) -> Vec<CallUpdate> {
    let mut updates = VecDeque::new();
    state
        .ingest(common::exact_json(frame.as_bytes()).unwrap(), &mut updates)
        .unwrap();
    updates.into()
}

#[test]
fn function_calls_keep_both_vendor_shapes_and_untrusted_arguments() {
    let mut state = state::State::new(RealtimePurpose::VoiceFront);
    // https://developers.openai.com/api/reference/resources/realtime/server-events#response.function_call_arguments.done
    let arguments = ingest(
        &mut state,
        r#"{"type":"response.function_call_arguments.done","event_id":"ev_1","response_id":"resp_1","item_id":"item_1","output_index":0,"call_id":"tool_1","name":"ask","arguments":"{not JSON"}"#,
    );
    // https://developers.openai.com/api/reference/resources/realtime/server-events#response.done
    let done = ingest(
        &mut state,
        r#"{"type":"response.done","event_id":"ev_2","response":{"id":"resp_1","status":"completed","output":[{"type":"function_call","call_id":"tool_1","name":"ask","arguments":"{not JSON"}]}}"#,
    );
    for update in [&arguments[0], &done[0]] {
        let CallUpdate::FunctionCall(call) = update else {
            panic!("missing function call")
        };
        assert_eq!(call.response_id, "resp_1");
        assert_eq!(call.call_id, "tool_1");
        assert_eq!(call.name, "ask");
        assert_eq!(call.arguments, "{not JSON");
        assert!(!format!("{update:?}").contains("not JSON"));
    }
    // Deduplication across the two shapes belongs to dispatch, not this parser.
    assert!(
        matches!(&done[1], CallUpdate::ResponseDone { response_id, usage: None } if response_id == "resp_1")
    );
}

#[test]
fn transcripts_speech_and_transcription_seconds_remain_distinct() {
    let mut state = state::State::new(RealtimePurpose::VoiceFront);
    // https://developers.openai.com/api/reference/resources/realtime/server-events#conversation.item.input_audio_transcription.delta
    let delta = ingest(
        &mut state,
        r#"{"type":"conversation.item.input_audio_transcription.delta","item_id":"person_1","content_index":0,"delta":"Invented partial"}"#,
    );
    assert!(matches!(
        delta.as_slice(),
        [CallUpdate::TranscriptionActivity]
    ));
    // https://developers.openai.com/api/reference/resources/realtime/server-events#conversation.item.input_audio_transcription.completed
    let words = ingest(
        &mut state,
        r#"{"type":"conversation.item.input_audio_transcription.completed","item_id":"person_1","content_index":0,"transcript":"Invented person's words","usage":{"type":"duration","seconds":1.25}}"#,
    );
    assert!(
        matches!(&words[1], CallUpdate::InputTranscript { item_id, text } if item_id == "person_1" && text == "Invented person's words")
    );
    let CallUpdate::TranscriptionUsage(usage) = &words[2] else {
        panic!("missing ASR usage")
    };
    assert_eq!(usage[0].quantity, "1.25");
    assert!(matches!(&words[3], CallUpdate::ItemClosed(item) if item == "person_1"));
    // https://developers.openai.com/api/reference/resources/realtime/server-events#conversation.item.input_audio_transcription.failed
    let failed = ingest(
        &mut state,
        r#"{"type":"conversation.item.input_audio_transcription.failed","item_id":"person_2","content_index":0,"error":{"type":"transcription_error","message":"Invented private words"}}"#,
    );
    assert!(
        matches!(&failed[0], CallUpdate::InputTranscriptionFailed { item_id } if item_id == "person_2")
    );
    assert_eq!(failed.len(), 2);
    // https://developers.openai.com/api/reference/resources/realtime/server-events#response.output_audio_transcript.done
    let front = ingest(
        &mut state,
        r#"{"type":"response.output_audio_transcript.done","response_id":"resp_1","item_id":"front_1","output_index":0,"content_index":0,"transcript":"Invented front words"}"#,
    );
    assert!(
        matches!(&front[0], CallUpdate::FrontTranscript { item_id, text } if item_id == "front_1" && text == "Invented front words")
    );
    // https://developers.openai.com/api/reference/resources/realtime/server-events#output_audio_buffer.started
    // https://developers.openai.com/api/reference/resources/realtime/server-events#output_audio_buffer.stopped
    // https://developers.openai.com/api/reference/resources/realtime/server-events#output_audio_buffer.cleared
    for (event, started) in [("started", true), ("stopped", false), ("cleared", false)] {
        let updates = ingest(
            &mut state,
            &format!(r#"{{"type":"output_audio_buffer.{event}","response_id":"resp_1"}}"#),
        );
        assert!(
            matches!(&updates[0], CallUpdate::FrontSpeechStarted { response_id } if started && response_id == "resp_1")
                || matches!(&updates[0], CallUpdate::FrontSpeechStopped { response_id } if !started && response_id == "resp_1")
        );
    }
    for update in words.iter().chain(front.iter()).chain(failed.iter()) {
        assert!(!format!("{update:?}").contains("Invented"));
    }
}

#[test]
fn token_usage_preserves_optional_details_without_assigning_totals() {
    let mut state = state::State::new(RealtimePurpose::VoiceFront);
    // https://developers.openai.com/api/reference/resources/realtime/server-events#response.done
    // Totals include audio and cached input. Omitting details never makes them text.
    let updates = ingest(
        &mut state,
        r#"{"type":"response.done","response":{"id":"resp_totals","usage":{"input_tokens":12,"output_tokens":7,"total_tokens":19}}}"#,
    );
    let [CallUpdate::ResponseDone {
        usage: Some(usage), ..
    }] = updates.as_slice()
    else {
        panic!("missing raw usage")
    };
    assert_eq!(usage.input_tokens.as_deref(), Some("12"));
    assert_eq!(usage.output_tokens.as_deref(), Some("7"));
    assert_eq!(usage.total_tokens.as_deref(), Some("19"));
    assert!(usage.input_token_details.is_none());
    assert!(usage.output_token_details.is_none());
    assert!(usage.totals_without_details);
    assert!(state.report().measurements.is_empty());

    let updates = ingest(
        &mut state,
        r#"{"type":"response.done","response":{"id":"resp_details","usage":{"input_tokens":10,"output_tokens":3,"input_token_details":{"text_tokens":2,"audio_tokens":4,"cached_tokens":4,"cached_tokens_details":{"text_tokens":3,"audio_tokens":1}},"output_token_details":{"text_tokens":0,"audio_tokens":3}}}}"#,
    );
    let [CallUpdate::ResponseDone {
        usage: Some(usage), ..
    }] = updates.as_slice()
    else {
        panic!("missing detailed usage")
    };
    let input = usage.input_token_details.as_ref().unwrap();
    assert_eq!(input.tokens.text_tokens.as_deref(), Some("2"));
    assert_eq!(input.tokens.audio_tokens.as_deref(), Some("4"));
    // No clamping or role assignment takes place at the vendor boundary.
    assert_eq!(
        input
            .cached_tokens_details
            .as_ref()
            .unwrap()
            .text_tokens
            .as_deref(),
        Some("3")
    );
    assert_eq!(
        usage
            .output_token_details
            .as_ref()
            .unwrap()
            .text_tokens
            .as_deref(),
        Some("0")
    );
    assert!(!usage.totals_without_details);
    assert!(usage.total_tokens.is_none());

    let updates = ingest(
        &mut state,
        r#"{"type":"response.done","response":{"id":"resp_empty","usage":{}}}"#,
    );
    assert!(
        matches!(&updates[0], CallUpdate::ResponseDone { usage: Some(usage), .. } if usage == &Default::default())
    );
}

#[test]
fn voice_errors_are_metadata_updates_even_without_a_client_event_id() {
    let mut state = state::State::new(RealtimePurpose::VoiceFront);
    // https://developers.openai.com/api/reference/resources/realtime/server-events#error
    // Owner policy tolerates every error envelope; the docs promise only that most
    // are recoverable. No undocumented active-response error code is invented.
    for error in [
        r#"{"type":"error","event_id":"server_1","error":{"type":"invalid_request_error","event_id":"ck_1","message":"Invented private words"}}"#,
        r#"{"type":"error","event_id":"server_2","error":{"type":"invalid_request_error","event_id":"phone_1","message":"Invented private words"}}"#,
        r#"{"type":"error","event_id":"server_3","error":{"type":"server_error","message":"Invented private words"}}"#,
    ] {
        let updates = ingest(&mut state, error);
        assert!(matches!(&updates[0], CallUpdate::VendorError(_)));
        assert!(state.failure.is_none());
    }
    // https://developers.openai.com/api/reference/resources/realtime/server-events#response.created
    let next = ingest(
        &mut state,
        r#"{"type":"response.created","response":{"id":"resp_after_error"}}"#,
    );
    assert!(
        matches!(&next[0], CallUpdate::ResponseCreated { response_id } if response_id == "resp_after_error")
    );
    // The same envelope is still terminal for dictation.
    let mut dictation = state::State::new(RealtimePurpose::Dictation);
    assert!(dictation
        .ingest(
            common::exact_json(br#"{"type":"error","error":{"type":"server_error"}}"#).unwrap(),
            &mut VecDeque::new()
        )
        .is_err());
}

async fn voice_peer(writes: usize, reply: &'static str) -> (String, JoinHandle<Vec<Value>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}/catalog/v1", listener.local_addr().unwrap());
    let task = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut socket = accept_hdr_async(stream, check_upgrade).await.unwrap();
        let binding: Value =
            serde_json::from_str(&socket.next().await.unwrap().unwrap().into_text().unwrap())
                .unwrap();
        assert_eq!(binding["type"], "session.update");
        assert_eq!(binding["session"], serde_json::json!({"type":"realtime"}));
        assert!(binding["event_id"].as_str().is_some());
        socket.send(Message::text(BOUND)).await.unwrap();
        let mut events = vec![binding];
        for _ in 0..writes {
            events.push(
                serde_json::from_str(&socket.next().await.unwrap().unwrap().into_text().unwrap())
                    .unwrap(),
            );
        }
        socket.send(Message::text(reply)).await.unwrap();
        events
    });
    (base, task)
}

#[tokio::test]
async fn client_events_have_own_ids_and_preserve_tools_on_instruction_update() {
    // https://developers.openai.com/api/reference/resources/realtime/server-events#session.updated
    let (base, task) = voice_peer(4, r#"{"type":"session.updated","session":{"id":"sess_minted","instructions":"Invented new persona"}}"#).await;
    let mut request = attach_request(base);
    request.purpose = RealtimePurpose::VoiceFront;
    let mut session = OpenAi::new().attach(request).await.unwrap();
    let sender = session.sender();
    // https://developers.openai.com/api/reference/resources/realtime/client-events#conversation.item.create
    // https://developers.openai.com/api/reference/resources/realtime/client-events#response.create
    // https://developers.openai.com/api/reference/resources/realtime/client-events#session.update
    let output_id = sender
        .send(ClientEvent::FunctionOutput {
            call_id: "tool_1".into(),
            output: "Invented answer".into(),
        })
        .await
        .unwrap();
    let response_id = sender.send(ClientEvent::ResponseCreate).await.unwrap();
    let message_id = sender
        .send(ClientEvent::SystemMessage {
            text: "Invented update\n[7] U: Invented line".into(),
        })
        .await
        .unwrap();
    let update_id = sender
        .send(ClientEvent::SessionUpdate {
            instructions: "Invented new persona".into(),
        })
        .await
        .unwrap();
    assert!(matches!(
        session.next_update().await,
        Some(CallUpdate::SessionUpdated { instructions }) if instructions == "Invented new persona"
    ));
    let events = task.await.unwrap();
    let ids: BTreeSet<_> = events
        .iter()
        .map(|event| event["event_id"].as_str().unwrap())
        .collect();
    assert_eq!(ids.len(), 5);
    assert_eq!(
        events[1],
        serde_json::json!({"type":"conversation.item.create","event_id":output_id,"item":{"type":"function_call_output","call_id":"tool_1","output":"Invented answer"}})
    );
    assert_eq!(
        events[2],
        serde_json::json!({"type":"response.create","event_id":response_id})
    );
    assert_eq!(
        events[3],
        serde_json::json!({"type":"conversation.item.create","event_id":message_id,"item":{
            "type":"message","role":"system",
            "content":[{"type":"input_text","text":"Invented update\n[7] U: Invented line"}]}})
    );
    assert_eq!(
        events[4],
        serde_json::json!({"type":"session.update","event_id":update_id,"session":{"type":"realtime","instructions":"Invented new persona"}})
    );
}

#[tokio::test]
async fn final_speech_uses_a_separate_audio_response_without_tools() {
    // A tagged out-of-band response can be recognized independently of an
    // ordinary response already making progress on the call.
    let (base, task) = voice_peer(1, r#"{"type":"response.created","response":{"id":"resp_close","metadata":{"colliculus":"final_speech"}}}"#).await;
    let mut request = attach_request(base);
    request.purpose = RealtimePurpose::VoiceFront;
    let mut session = OpenAi::new().attach(request).await.unwrap();
    let id = session
        .sender()
        .send(ClientEvent::FinalSpeech {
            text: "Fixture closing sentence.".into(),
        })
        .await
        .unwrap();
    assert!(
        matches!(session.next_update().await, Some(CallUpdate::FinalSpeechCreated { response_id }) if response_id == "resp_close")
    );
    assert_eq!(
        task.await.unwrap()[1],
        serde_json::json!({"type":"response.create","event_id":id,"response":{
            "conversation":"none","input":[],"output_modalities":["audio"],"tool_choice":"none",
            "metadata":{"colliculus":"final_speech"},
            "instructions":"Say exactly this sentence and nothing else: Fixture closing sentence."
        }})
    );
}

#[tokio::test]
async fn any_error_during_voice_attach_still_refuses_binding() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}/catalog/v1", listener.local_addr().unwrap());
    let task = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut socket = accept_hdr_async(stream, check_upgrade).await.unwrap();
        let _ = socket.next().await.unwrap().unwrap();
        // https://developers.openai.com/api/reference/resources/realtime/server-events#error
        socket.send(Message::text(r#"{"type":"error","error":{"type":"invalid_request_error","event_id":"phone_1","message":"Invented private words"}}"#)).await.unwrap();
        let _ = socket.next().await;
    });
    let mut request = attach_request(base);
    request.purpose = RealtimePurpose::VoiceFront;
    assert!(OpenAi::new().attach(request).await.is_err());
    task.await.unwrap();
}

#[tokio::test]
async fn writes_are_bounded_nonblocking_and_cancelled_with_session() {
    let client = common::client();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    let (emit, emission) = tokio::sync::oneshot::channel();
    let (stop, stopped) = tokio::sync::oneshot::channel();
    let peer = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut socket = tokio_tungstenite::accept_async(stream).await.unwrap();
        emission.await.unwrap();
        socket.send(Message::text(BOUND)).await.unwrap();
        stopped.await.unwrap();
    });
    let handshake = url.into_client_request().unwrap();
    let (socket, _) = tls::websocket(handshake, None, None).await.unwrap();
    let (sink, stream) = socket.split();
    let (alive, closed) = watch::channel(());
    let sender = Arc::new(Sender {
        sink: tokio::sync::Mutex::new(sink),
        timeout: Duration::from_millis(40),
        closed,
    });
    let mut session = Session {
        socket: stream,
        sender: sender.clone(),
        _alive: alive,
        client,
        timeout: Duration::from_millis(40),
        hangup_request: None,
        hangup_result: None,
        state: state::State::new(RealtimePurpose::VoiceFront),
        updates: VecDeque::new(),
        finished: false,
    };
    // Holding the write lock simulates a stalled sink without filling OS buffers.
    // Receiving must still observe updates and caller end decisions independently.
    let _blocked = sender.sink.lock().await;
    let mut write = Box::pin(sender.send(ClientEvent::ResponseCreate));
    assert!(write.as_mut().now_or_never().is_none());
    emit.send(()).unwrap();
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(2), session.next_update())
            .await
            .unwrap(),
        Some(CallUpdate::SessionUpdated { .. })
    ));
    assert!(tokio::time::timeout(Duration::from_secs(2), write)
        .await
        .unwrap()
        .is_err());

    let mut write = Box::pin(sender.send(ClientEvent::ResponseCreate));
    assert!(write.as_mut().now_or_never().is_none());
    drop(session);
    assert!(write
        .now_or_never()
        .expect("session drop cancels without waiting for the write deadline")
        .is_err());
    assert!(sender
        .send(ClientEvent::ResponseCreate)
        .now_or_never()
        .expect("a dropped session rejects new writes immediately")
        .is_err());
    stop.send(()).unwrap();
    peer.await.unwrap();
}

#[test]
fn error_logs_exclude_messages_and_totals_only_logs_are_counts() {
    #[derive(Clone)]
    struct Capture(Arc<std::sync::Mutex<String>>);
    impl tracing::field::Visit for Capture {
        fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
            self.0
                .lock()
                .unwrap()
                .push_str(&format!("{}={value:?}\n", field.name()));
        }
    }
    impl tracing::Subscriber for Capture {
        fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
            true
        }
        fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
            tracing::span::Id::from_u64(1)
        }
        fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
        fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
        fn event(&self, event: &tracing::Event<'_>) {
            event.record(&mut self.clone());
        }
        fn enter(&self, _: &tracing::span::Id) {}
        fn exit(&self, _: &tracing::span::Id) {}
    }
    let logs = Arc::new(std::sync::Mutex::new(String::new()));
    const CHILD: &str = "COLLICULUS_ENGINES_ERROR_LOG_CHILD";
    if std::env::var_os(CHILD).is_none() {
        // `with_default` is per thread, but tracing caches each call site's
        // interest for the whole process. A parallel test that reaches these
        // log sites first, with no subscriber, caches them as disabled and this
        // capture sees nothing. A fresh process with a global subscriber can't
        // race that way.
        let test = format!(
            "{}::error_logs_exclude_messages_and_totals_only_logs_are_counts",
            module_path!().split_once("::").unwrap().1
        );
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", &test, "--test-threads=1", "--nocapture"])
            .env(CHILD, "1")
            .output()
            .unwrap();
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            output.status.success() && stdout.contains("1 passed"),
            "isolated capture test failed: {stdout}\n{}",
            String::from_utf8_lossy(&output.stderr)
        );
        return;
    }
    tracing::subscriber::set_global_default(Capture(logs.clone())).unwrap();
    {
        let mut state = state::State::new(RealtimePurpose::VoiceFront);
        // https://developers.openai.com/api/reference/resources/realtime/server-events#error
        ingest(
            &mut state,
            r#"{"type":"error","error":{"type":"invalid_request_error","code":"invalid_event","event_id":"ck_1","message":"Invented private spoken phrase","param":"Invented hidden parameter"}}"#,
        );
        // https://developers.openai.com/api/reference/resources/realtime/server-events#response.done
        ingest(
            &mut state,
            r#"{"type":"response.done","response":{"id":"resp_private","usage":{"total_tokens":987654}}}"#,
        );
    }
    let logs = logs.lock().unwrap();
    assert!(logs.contains("invalid_request_error"));
    assert!(logs.contains("invalid_event"));
    assert!(logs.contains("ck_1"));
    assert!(logs.contains("count=1"));
    assert!(!logs.contains("Invented"));
    assert!(!logs.contains("987654"));
    assert!(!logs.contains("resp_private"));
}
