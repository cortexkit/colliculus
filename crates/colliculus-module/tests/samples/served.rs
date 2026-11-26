//! Golden exchanges come from the real assembly; only its vendor boundary is scripted.

use super::{harness::Harness, Call, Exchange};
use cortexkit_role_media::{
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
use subc_protocol::{
    scope::{
        FederatedAttributes, FederatedPeerClass, RemoteClaim, ScopeAttributes, ScopeKind,
        ScopeStamp,
    },
    Principal,
};

const PRINCIPAL: &str = "reserved:callosum";
const AGENT: &str = "example-agent";
const MODEL: &str = "gpt-live-transcribe";
const JOB_MODEL: &str = "example-synthesize";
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

    fn bind_job(&mut self, job_id: &str) {
        self.replacements
            .push((job_id.into(), "example-job-id".into()));
        self.replacements
            .push((format!("{job_id}/1"), "example-job-id/1".into()));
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
    let subject = Harness::new().await.unwrap();
    subject.fixtures.config.write().unwrap().vendor_timeout_s = 1;
    subject
        .configure_engines(vec![
            Engine::new(
                Kind::Realtime,
                "openai".into(),
                MODEL.into(),
                false,
                vec!["audio/wav".into()],
                LatencyClass::Realtime,
            ),
            Engine::new(
                Kind::Synthesize,
                "openai".into(),
                JOB_MODEL.into(),
                false,
                vec!["audio/wav".into()],
                LatencyClass::Batch,
            )
            .with_voices(vec!["example-voice".into()]),
        ])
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

fn phone_scope(pairing_id: &str) -> ScopeStamp {
    let facts = FederatedAttributes::new(
        FederatedPeerClass::Phone,
        "a".repeat(32),
        pairing_id.into(),
        "Example Phone".into(),
    )
    .with_remote_claim(Some(RemoteClaim::agent("not-the-stated-agent")));
    ScopeStamp::new(
        Principal::Reserved {
            module_id: "callosum".into(),
        },
        "example-relay",
        1,
        ScopeKind::Federated,
    )
    .with_attributes(ScopeAttributes::new().with_federated(Some(facts)))
}

async fn served_attributed() -> BTreeMap<String, Exchange> {
    let subject = subject().await;
    let scope = phone_scope("example-pairing");
    let submit = json!({"client_job_id":"example-client-job", "model":JOB_MODEL,
        "kind":"synthesize", "decision_id":"example-routing-decision", "agent_id":AGENT,
        "input":{"text":"Example speech.", "voice":"example-voice", "format":"audio/wav"}});
    let accepted = subject
        .call_as_scoped(
            PRINCIPAL,
            Some(&scope),
            Request::new("media.submit", submit.clone()),
        )
        .await
        .unwrap();
    let job_id = accepted["result"]["job_id"].as_str().unwrap();
    let replayed = subject
        .call_as_scoped(
            PRINCIPAL,
            Some(&phone_scope("other-pairing")),
            Request::new("media.submit", submit.clone()),
        )
        .await
        .unwrap();
    assert_eq!(replayed, accepted);
    let mut omitted = submit.clone();
    omitted.as_object_mut().unwrap().remove("agent_id");
    let refusal = subject
        .call_as_scoped(
            PRINCIPAL,
            Some(&scope),
            Request::new("media.submit", omitted),
        )
        .await
        .unwrap_err()
        .refusal
        .unwrap();
    assert_eq!(refusal["code"], "client_job_id_reuse");
    assert_eq!(refusal["detail"]["field"], "agent_id");
    let mut forged = submit.clone();
    forged["device"] = json!({"class":"phone"});
    let refusal = subject
        .call_as_scoped(
            PRINCIPAL,
            Some(&scope),
            Request::new("media.submit", forged),
        )
        .await
        .unwrap_err()
        .refusal
        .unwrap();
    assert_eq!(refusal["code"], "invalid_params");
    subject.handler().await.settle().await.unwrap();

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
    // Attach and end do not carry the mint's stamp, so they cannot replace attribution.
    attach(&subject, call_id, &token, "example-vendor-call").await;
    end(&subject, call_id).await;

    let read = json!({"limit": 10});
    let page = subject
        .call_as(
            "example-usage-reader",
            Request::new("usage.read", read.clone()),
        )
        .await
        .unwrap();
    let entries = page["result"]["entries"].as_array().unwrap();
    assert_eq!(entries.len(), 2);
    assert_eq!(entries[0]["record"]["job_id"], job_id);
    assert_eq!(entries[1]["record"]["call_id"], call_id);
    for entry in entries {
        assert_eq!(entry["record"]["principal"], PRINCIPAL);
        assert_eq!(
            entry["record"]["caller"],
            json!({"agent_id":AGENT, "device": {
                "class":"phone", "fingerprint":"a".repeat(32), "pairing_id":"example-pairing", "name":"Example Phone"
            }})
        );
    }
    let mut normalization = Normalization::default();
    normalization.bind_job(job_id);
    subject.shutdown().await.unwrap();
    [
        ("submit_ok", "media.submit", submit, accepted),
        ("usage_read_with_caller", "usage.read", read, page),
    ]
    .into_iter()
    .map(|(tag, method, params, answer)| {
        (
            tag.into(),
            Exchange {
                tag: tag.into(),
                request: json!({"method":method, "params":params}),
                frame: "response".into(),
                answer: normalization.apply(answer),
            },
        )
    })
    .collect()
}

async fn replay(sample: &Exchange) -> Exchange {
    let subject = subject().await;
    let mut normalization = Normalization::default();
    let mut call: Call = serde_json::from_value(sample.request.clone()).unwrap();
    let call_id = call.params["call_id"].as_str().unwrap().to_owned();

    match sample.tag.as_str() {
        "token_ok" | "token_unknown_agent" | "token_unsupported" => {}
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
    let mut attributed = served_attributed().await;
    for (path, sample) in samples() {
        let served = match attributed.remove(&sample.tag) {
            Some(served) => served,
            None => replay(&sample).await,
        };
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
    assert!(attributed.is_empty(), "every served exchange is pinned");
}

#[tokio::test]
#[ignore = "maintainer generator: rewrites the committed phone-dictation JSON and SHA256SUMS"]
async fn regenerate_phone_dictation_samples() {
    let attributed = served_attributed().await;
    for (path, sample) in samples() {
        if !attributed.contains_key(&sample.tag) {
            std::fs::write(path, bytes(&replay(&sample).await)).unwrap();
        }
    }
    for (tag, sample) in attributed {
        std::fs::write(directory().join(format!("{tag}.json")), bytes(&sample)).unwrap();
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
