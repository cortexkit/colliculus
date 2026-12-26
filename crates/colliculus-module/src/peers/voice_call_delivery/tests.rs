use super::*;
use serde_json::{json, Value};

macro_rules! fixture {
    ($name:literal) => {
        include_str!(concat!(
            "../../../tests/fixtures/peers/voice-call-deliver-v1/",
            $name,
            ".json"
        ))
    };
}

const FIXTURES: [(&str, Outcome); 9] = [
    (fixture!("accepted-with-card"), Outcome::Accepted),
    (fixture!("accepted-without-card"), Outcome::Accepted),
    (fixture!("repeated"), Outcome::Duplicate),
    (fixture!("agent-gone"), Outcome::Final("agent_gone")),
    (
        fixture!("not-permitted"),
        Outcome::Rejected("not_permitted"),
    ),
    (
        fixture!("request-invalid"),
        Outcome::Rejected("request_invalid"),
    ),
    (
        fixture!("voice-call-conflict"),
        Outcome::Final("voice_call_conflict"),
    ),
    (
        fixture!("voice-call-over"),
        Outcome::Final("voice_call_over"),
    ),
    (
        fixture!("voice-call-unknown"),
        Outcome::Final("voice_call_unknown"),
    ),
];

#[test]
fn voice_call_deliver_matches_agent_coordination_samples() {
    for (sample, expected) in FIXTURES {
        let sample: Value = serde_json::from_str(sample).unwrap();
        let request = &sample["request"];
        let params: Request = serde_json::from_value(request["params"].clone()).unwrap();
        assert_eq!(json!({"method": METHOD, "params": params}), *request);
        let reply = &sample["reply"];
        assert_eq!(outcome(Ok(serde_json::to_vec(reply).unwrap())), expected);
        if let Some(error) = reply.get("error") {
            assert_eq!(outcome(Err(PeerError::Refused(error.clone()))), expected);
        }
    }
    let wake: Value = serde_json::from_str(fixture!("wake-record")).unwrap();
    let record: NoticeRecord = serde_json::from_value(wake["notice_record"].clone()).unwrap();
    assert_eq!(json!(record), wake["notice_record"]);
}

#[test]
fn voice_call_deliver_retries_unknown_or_inconclusive_replies() {
    for reply in [
        Err(PeerError::Unavailable),
        Err(PeerError::Refused(json!({"code": "unavailable"}))),
        Ok(br#"{"result":{"accepted":false,"duplicate":false}}"#.to_vec()),
        Ok(b"not a reply".to_vec()),
    ] {
        assert_eq!(outcome(reply), Outcome::Retry);
    }
}
