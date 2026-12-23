//! Golden exchanges come from the real assembly; only its vendor boundary is scripted.

use super::{harness::Harness, phone_scope, Call, Exchange};
use cortexkit_role_media::{
    bias::{MediaPrivacy, PrivacyRule},
    describe::{Engine, Kind, LatencyClass},
    realtime::{CallStartedRequest, RealtimePurpose, TokenAnswer, TokenRequest, WatchRequest},
};
use cortexkit_role_media_conformance::{
    peers::{RecordingRoutingPeer, RecordingVendor},
    subject::{Agent, MediaSubject, Principals, Request, Script, ScriptStep},
};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, path::PathBuf};

const PRINCIPAL: &str = "reserved:callosum";
const AGENT: &str = "example-agent";
const MODEL: &str = "gpt-live-transcribe";
const TOKEN_REF: &str = "example-token-reference";
const SECRET: &str = "invented-not-a-valid-secret";
const EPOCH_MS: u64 = 1_800_000_000_000;

fn directory() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../samples/phone-dictation-v1")
}

fn samples() -> Vec<(PathBuf, Exchange)> {
    let mut paths: Vec<_> = std::fs::read_dir(directory())
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| {
            path.extension()
                .is_some_and(|extension| extension == "json")
        })
        .collect();
    paths.sort();
    paths
        .into_iter()
        .map(|path| {
            let sample = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
            (path, sample)
        })
        .collect()
}

/// One canonicalization step for every served frame. Opaque token bytes become
/// fixed placeholders and clock values move from the fixture epoch to an example
/// epoch. Relative times, envelopes, codes, messages and all other fields survive.
#[derive(Default)]
struct Normalization {
    replacements: Vec<(String, String)>,
}

impl Normalization {
    fn bind(&mut self, token: &TokenAnswer) {
        self.replacements.push((token.token.clone(), SECRET.into()));
        self.replacements
            .push((token.token_ref.clone(), TOKEN_REF.into()));
    }

    fn apply(&self, mut body: Value) -> Value {
        fn visit(body: &mut Value, tokens: &[(String, String)]) {
            match body {
                Value::String(value) => {
                    if let Some((_, placeholder)) =
                        tokens.iter().find(|(actual, _)| actual == value)
                    {
                        value.clone_from(placeholder);
                    }
                }
                Value::Array(values) => {
                    for value in values {
                        visit(value, tokens);
                    }
                }
                Value::Object(members) => {
                    for (key, value) in members {
                        if matches!(
                            key.as_str(),
                            "at_ms" | "expires_at_ms" | "started_at_ms" | "finished_at_ms"
                        ) {
                            let at = value.as_u64().expect("served timestamp");
                            *value = json!(EPOCH_MS.checked_add(at).expect("example timestamp"));
                        } else {
                            visit(value, tokens);
                        }
                    }
                }
                _ => {}
            }
        }
        visit(&mut body, &self.replacements);
        let bytes = serde_json::to_string(&body).unwrap();
        for (actual, placeholder) in &self.replacements {
            assert!(
                actual == placeholder || !bytes.contains(actual),
                "volatile identifiers must not enter a sample"
            );
        }
        body
    }
}

async fn subject() -> Harness {
    subject_with(MediaPrivacy::RemoteAllowed).await
}

/// `dictation` is the person's choice for live dictation audio.
async fn subject_with(dictation: MediaPrivacy) -> Harness {
    let subject = Harness::with_sample_feed_id("example-dictation-feed")
        .await
        .unwrap();
    {
        let mut config = subject.fixtures.config.write().unwrap();
        config.vendor_timeout_s = 1;
        config
            .privacy
            .insert(Kind::StreamTranscribe, PrivacyRule::new(dictation, true));
    }
    subject
        .configure_engines(vec![Engine::new(
            Kind::Realtime,
            "openai".into(),
            MODEL.into(),
            false,
            vec!["audio/wav".into()],
            LatencyClass::Realtime,
        )])
        .await
        .unwrap();
    subject
        .configure_principals(Principals::new(
            "example-usage-reader",
            vec![Agent::new(AGENT, PRINCIPAL)],
        ))
        .await
        .unwrap();
    let routing = RecordingRoutingPeer::new();
    routing.set_admission_ttl_ms(60_000);
    subject
        .configure_peers(routing, RecordingVendor::new())
        .await
        .unwrap();
    subject
}

async fn mint(subject: &Harness, call_id: &str, normalization: &mut Normalization) -> TokenAnswer {
    let params = TokenRequest::new(
        call_id.into(),
        AGENT.into(),
        RealtimePurpose::Dictation,
        MODEL.into(),
        "example-routing-decision".into(),
    );
    let reply = subject
        .call_as(
            PRINCIPAL,
            Request::new("realtime.token", serde_json::to_value(params).unwrap()),
        )
        .await
        .unwrap();
    let token: TokenAnswer = serde_json::from_value(reply["result"].clone()).unwrap();
    normalization.bind(&token);
    token
}

async fn attach(subject: &Harness, call_id: &str, token: &TokenAnswer, vendor_id: &str) {
    subject
        .fixtures
        .vendor
        .read()
        .unwrap()
        .open_session(vendor_id, &token.token_ref, json!([]));
    let params = CallStartedRequest::new(call_id.into(), token.token_ref.clone(), vendor_id.into());
    subject
        .call_as(
            PRINCIPAL,
            Request::new(
                "realtime.call_started",
                serde_json::to_value(params).unwrap(),
            ),
        )
        .await
        .unwrap();
}

async fn end(subject: &Harness, call_id: &str) {
    subject
        .call_as(
            PRINCIPAL,
            Request::new("realtime.call_ended", json!({"call_id":call_id})),
        )
        .await
        .unwrap();
}

async fn served_usage() -> Exchange {
    let subject = subject().await;
    let scope = phone_scope("example-pairing");
    let call_id = "example-phone-call";
    let mint = TokenRequest::new(
        call_id.into(),
        AGENT.into(),
        RealtimePurpose::Dictation,
        MODEL.into(),
        "example-routing-decision".into(),
    );
    let minted = subject
        .call_as_scoped(
            PRINCIPAL,
            Some(&scope),
            Request::new("realtime.token", json!(mint)),
        )
        .await
        .unwrap();
    let token = serde_json::from_value(minted["result"].clone()).unwrap();
    // Only the key request carries the device's federated scope. Attach and end
    // arrive without it, so the caller saved when the key was issued stands.
    attach(&subject, call_id, &token, "example-vendor-call").await;
    end(&subject, call_id).await;
    let witness = subject
        .fixtures
        .directory
        .path()
        .join("media.sqlite.usage-high-water");
    let witness: Value = serde_json::from_slice(&std::fs::read(witness).unwrap()).unwrap();
    assert_eq!(witness, json!({"id":"example-dictation-feed","head_seq":1}));

    let read = json!({"limit": 10});
    let page = subject
        .call_as(
            "example-usage-reader",
            Request::new("usage.read", read.clone()),
        )
        .await
        .unwrap();
    let entries = page["result"]["entries"].as_array().unwrap();
    assert_eq!(entries.len(), 1);
    let record = &entries[0]["record"];
    assert_eq!(record["call_id"], call_id);
    assert_eq!(record["principal"], PRINCIPAL);
    assert_eq!(
        record["caller"],
        json!({"agent_id":AGENT, "device": {
            "class":"phone", "fingerprint":"a".repeat(32), "pairing_id":"example-pairing", "name":"Example Phone"
        }})
    );
    subject.shutdown().await.unwrap();
    Exchange {
        tag: "usage_read_with_caller".into(),
        request: json!({"method":"usage.read", "params":read}),
        frame: "response".into(),
        answer: Normalization::default().apply(page),
    }
}

async fn replay(sample: &Exchange) -> Exchange {
    if sample.tag == "usage_read_with_caller" {
        return served_usage().await;
    }
    let subject = subject_with(match sample.tag.as_str() {
        "token_privacy_local_only" => MediaPrivacy::LocalOnly,
        _ => MediaPrivacy::RemoteAllowed,
    })
    .await;
    let mut normalization = Normalization::default();
    let mut call: Call = serde_json::from_value(sample.request.clone()).unwrap();
    let call_id = call.params["call_id"].as_str().unwrap().to_owned();

    match sample.tag.as_str() {
        "token_ok" | "token_unknown_agent" | "token_unsupported" | "token_privacy_local_only" => {}
        "token_call_id_reuse" => end(&subject, &call_id).await,
        "token_realtime_lane_full" => {
            let limit = subject.fixtures.config.read().unwrap().realtime_concurrency;
            for index in 0..limit {
                mint(
                    &subject,
                    &format!("example-occupied-call-{index}"),
                    &mut normalization,
                )
                .await;
            }
        }
        "token_vendor_unavailable" => {
            // A vendor that never returns a mint lets the real timeout produce the refusal.
            subject
                .script_engine(MODEL, Script::new(vec![ScriptStep::Pause]))
                .await
                .unwrap();
        }
        "call_started_ok"
        | "call_started_call_id_reuse"
        | "call_started_token_call_mismatch"
        | "call_started_vendor_call_mismatch" => {
            let bound_call = if sample.tag == "call_started_token_call_mismatch" {
                "example-other-phone-call"
            } else {
                &call_id
            };
            let token = mint(&subject, bound_call, &mut normalization).await;
            assert_eq!(
                call.params["token_ref"], TOKEN_REF,
                "only the documented reference placeholder is expanded"
            );
            call.params["token_ref"] = json!(token.token_ref);
            let vendor_id = call.params["vendor_session_id"].as_str().unwrap();
            match sample.tag.as_str() {
                "call_started_call_id_reuse" => end(&subject, &call_id).await,
                "call_started_vendor_call_mismatch" => {
                    let other =
                        mint(&subject, "example-other-phone-call", &mut normalization).await;
                    subject.fixtures.vendor.read().unwrap().open_session(
                        vendor_id,
                        &other.token_ref,
                        json!([]),
                    );
                }
                _ => {
                    subject.fixtures.vendor.read().unwrap().open_session(
                        vendor_id,
                        &token.token_ref,
                        json!([]),
                    );
                }
            }
        }
        "call_ended_ok" | "watch_started" | "watch_ended" => {
            let token = mint(&subject, &call_id, &mut normalization).await;
            attach(&subject, &call_id, &token, "example-vendor-call").await;
            if sample.tag == "watch_ended" {
                end(&subject, &call_id).await;
            }
        }
        tag => panic!("no served scenario for sample {tag}"),
    }

    let (frame, answer) = if call.method == "realtime.watch" {
        let request: WatchRequest = serde_json::from_value(call.params).unwrap();
        match subject.open_watch(PRINCIPAL, &request.call_id).await {
            Ok(()) => {
                // This is the real handler's initial pushed event, not a unary reply envelope.
                let watches = subject.fixtures.live.watches.lock().unwrap();
                let watch = watches.get(&(PRINCIPAL.into(), request.call_id)).unwrap();
                ("stream_data", serde_json::to_value(&watch.initial).unwrap())
            }
            Err(error) => ("error", error.refusal.expect("watch wire refusal")),
        }
    } else {
        match subject
            .call_as(PRINCIPAL, Request::new(call.method, call.params))
            .await
        {
            Ok(reply) => {
                if sample.tag == "token_ok" {
                    normalization.bind(&serde_json::from_value(reply["result"].clone()).unwrap());
                }
                ("response", reply)
            }
            Err(error) => ("error", error.refusal.expect("unary wire refusal")),
        }
    };
    let answer = normalization.apply(answer);
    subject.shutdown().await.unwrap();
    Exchange {
        tag: sample.tag.clone(),
        request: sample.request.clone(),
        frame: frame.into(),
        answer,
    }
}

fn bytes(exchange: &Exchange) -> Vec<u8> {
    let mut bytes = serde_json::to_vec_pretty(exchange).unwrap();
    bytes.push(b'\n');
    bytes
}

#[tokio::test]
async fn phone_dictation_samples_replay_served_handler_bytes() {
    for (path, sample) in samples() {
        let served = replay(&sample).await;
        assert_eq!(served.frame, sample.frame, "{}: served frame", sample.tag);
        assert_eq!(
            serde_json::to_vec_pretty(&served.answer).unwrap(),
            serde_json::to_vec_pretty(&sample.answer).unwrap(),
            "{}: served answer bytes",
            sample.tag
        );
        assert_eq!(
            bytes(&served),
            std::fs::read(path).unwrap(),
            "{}: canonical exchange bytes",
            sample.tag
        );
    }
}

#[tokio::test]
#[ignore = "maintainer generator: rewrites the committed phone-dictation JSON and SHA256SUMS"]
async fn regenerate_phone_dictation_samples() {
    for (path, sample) in samples() {
        std::fs::write(path, bytes(&replay(&sample).await)).unwrap();
    }
    let mut hashes = BTreeMap::new();
    for entry in std::fs::read_dir(directory()).unwrap() {
        let path = entry.unwrap().path();
        assert!(path.is_file());
        let name = path.file_name().unwrap().to_str().unwrap().to_owned();
        if name != "SHA256SUMS" {
            hashes.insert(
                name,
                format!("{:x}", Sha256::digest(std::fs::read(path).unwrap())),
            );
        }
    }
    let sums: String = hashes
        .into_iter()
        .map(|(name, hash)| format!("{hash}  {name}\n"))
        .collect();
    std::fs::write(directory().join("SHA256SUMS"), sums).unwrap();
}
