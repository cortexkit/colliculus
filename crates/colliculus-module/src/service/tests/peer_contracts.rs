use cortexkit_role_agent_orchestrator::{
    replies::{ItemReply, ListReply, SyncReply},
    request::Request,
};
use cortexkit_role_budget::Verdict;
use cortexkit_role_routing::media_choices::{
    check_media_choices, parse_media_choices_request, MediaChoicesAnswer, MediaChoicesRequest,
};
use serde_json::Value;

macro_rules! peer_sample {
    ($path:literal) => {
        include_bytes!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures/peers/",
            $path
        ))
    };
}

#[test]
fn spending_tracker_samples_decode_with_the_pinned_budget_contract() {
    // The exported samples contain the verdict payload without the result envelope.
    let decode = |bytes: &[u8]| serde_json::from_slice::<Verdict>(bytes).unwrap();
    for sample in [
        peer_sample!("budget-media-v1.2/default-ask.reply.json").as_slice(),
        peer_sample!("budget-media-v1.2/rule-ask.reply.json"),
        peer_sample!("budget-media-v1.2/allowance-exhausted.reply.json"),
    ] {
        assert!(
            matches!(decode(sample), Verdict::Ask { card_id, .. } if card_id == "example-card")
        );
    }
    assert!(matches!(
        decode(peer_sample!("budget-media-v1.2/allowance-allow.reply.json")),
        Verdict::Allow { hold_id: Some(id), .. } if id == "example-hold"
    ));
    assert!(matches!(
        decode(peer_sample!("budget-media-v1.2/ordinary-limit.reply.json")),
        Verdict::Refuse { .. }
    ));
    assert!(matches!(
        decode(peer_sample!("budget-media-v1.2/ordinary-limit-only.reply.json")),
        Verdict::Pending { card_id, .. } if card_id == "example-card"
    ));
    assert!(matches!(
        decode(peer_sample!("budget-media-v1.2/stack.reply.json")),
        Verdict::Allow { hold_id: Some(id), .. } if id == "example-stack-hold"
    ));
}

#[test]
fn spending_tracker_media_decoder_preserves_filed_approval_ids() {
    let decode = |bytes: &[u8]| {
        let exchange: Value = serde_json::from_slice(bytes).unwrap();
        crate::budget::decode_media_verdict(Ok(serde_json::to_vec(&exchange["reply"]).unwrap()))
            .unwrap()
    };

    let before_filing = decode(peer_sample!(
        "budget-approval-v1/limit-pending-before-filing.json"
    ));
    let filed = decode(peer_sample!("budget-approval-v1/limit-pending-filed.json"));
    assert!(matches!(before_filing.verdict, Verdict::Pending { .. }));
    assert_eq!(before_filing.verdict, filed.verdict);
    assert_eq!(before_filing.approval, None);
    assert_eq!(filed.approval.unwrap().elicitation_id, "el_1");

    let ask = decode(peer_sample!("budget-approval-v1/media-ask-filed.json"));
    let declined = decode(peer_sample!("budget-approval-v1/media-declined-filed.json"));
    assert!(matches!(ask.verdict, Verdict::Ask { .. }));
    assert!(matches!(declined.verdict, Verdict::Declined { .. }));
    assert_eq!(ask.approval, declined.approval);
    assert_eq!(ask.approval.unwrap().elicitation_id, "el_2");
}

#[test]
fn routing_media_choices_samples_decode_and_match_their_requests() {
    let vectors: Value =
        serde_json::from_slice(peer_sample!("route-media-choices/route-media-choices.json"))
            .unwrap();
    let requests = vectors["requests"].as_array().unwrap();
    let answers = vectors["answers"].as_array().unwrap();
    assert_eq!(answers.len(), 3);
    for case in answers {
        let request = requests
            .iter()
            .find(|r| r["name"] == case["request"])
            .unwrap();
        let request: MediaChoicesRequest = parse_media_choices_request(&request["params"]).unwrap();
        let answer: MediaChoicesAnswer = serde_json::from_value(case["answer"].clone()).unwrap();
        check_media_choices(&request, &answer).unwrap();
    }
    let refused = vectors["refused"].as_array().unwrap();
    assert!(!refused.is_empty());
    for case in refused {
        let refusal = parse_media_choices_request(&case["params"]).unwrap_err();
        assert_eq!(
            refusal.code.as_str(),
            case["refusal"]["code"].as_str().unwrap()
        );
    }
}

/// Routing's real handler, recorded byte for byte. Each reply must decode,
/// pass the contract check against its own request, and project into the
/// tool listing without a catalog (the listing then shows no estimates).
#[test]
fn routing_media_choices_served_replies_project_into_the_listing() {
    use crate::service::media_tools::models::list;
    use cortexkit_role_media::{bias::MediaPrivacy, describe::Kind};

    for (file, kind, listed) in [
        (
            &peer_sample!("route-media-choices-v1/image.json")[..],
            Kind::Image,
            true,
        ),
        (
            peer_sample!("route-media-choices-v1/video.json"),
            Kind::Video,
            true,
        ),
        (
            peer_sample!("route-media-choices-v1/speech.json"),
            Kind::Synthesize,
            true,
        ),
        (
            peer_sample!("route-media-choices-v1/transcription.json"),
            Kind::Transcribe,
            true,
        ),
        (
            peer_sample!("route-media-choices-v1/future-kind.json"),
            Kind::Image,
            false,
        ),
    ] {
        let pair: Value = serde_json::from_slice(file).unwrap();
        let request = parse_media_choices_request(&pair["request"]["params"]).unwrap();
        let answer: MediaChoicesAnswer =
            serde_json::from_value(pair["reply"]["result"].clone()).unwrap();
        check_media_choices(&request, &answer).unwrap();
        assert_eq!(!answer.engines.is_empty(), listed);
        let models = list(
            &answer,
            &kind,
            MediaPrivacy::RemoteAllowed,
            |choice| Some(choice.provider.clone()),
            |_, _| None,
        );
        if kind != Kind::Synthesize {
            assert_eq!(models.len(), answer.engines.len());
        }
    }
}

/// The request the media tool sends for each kind is the one routing recorded,
/// and the recorded reply body reads with the decoder used for live replies.
#[test]
fn media_choices_requests_and_reply_bodies_match_what_routing_serves() {
    use crate::service::media_tools::MediaKind;

    for (kind, file) in [
        (
            MediaKind::Image,
            &peer_sample!("route-media-choices-v1/image.json")[..],
        ),
        (
            MediaKind::Video,
            peer_sample!("route-media-choices-v1/video.json"),
        ),
        (
            MediaKind::Speech,
            peer_sample!("route-media-choices-v1/speech.json"),
        ),
        (
            MediaKind::Transcription,
            peer_sample!("route-media-choices-v1/transcription.json"),
        ),
    ] {
        let pair: Value = serde_json::from_slice(file).unwrap();
        let request = MediaChoicesRequest::new(kind.consumer(), kind.choices_kind());
        assert_eq!(
            serde_json::to_value(&request).unwrap(),
            pair["request"]["params"]
        );
        let body = serde_json::to_vec(&pair["reply"]).unwrap();
        let answer: MediaChoicesAnswer = cortexkit_role_routing::wire::read_reply(&body).unwrap();
        check_media_choices(&request, &answer).unwrap();
        assert!(!answer.engines.is_empty());
    }
}

#[test]
fn awaited_work_samples_decode_all_operations_and_preserve_card_ids() {
    let requests: Value =
        serde_json::from_slice(peer_sample!("awaited-work/requests.json")).unwrap();
    let decode_request = |sample: &Value| {
        let request: Request = serde_json::from_value(sample.clone()).unwrap();
        request.validate().unwrap();
        request
    };
    let methods: Vec<_> = requests["valid"]
        .as_array()
        .unwrap()
        .iter()
        .map(|sample| decode_request(sample).method())
        .collect();
    assert_eq!(methods, cortexkit_role_agent_orchestrator::REQUIRED_OPS);
    assert!(matches!(
        decode_request(&requests["open_card_id"]),
        Request::Open(params) if params.card_id.as_deref() == Some("card!7~")
    ));
    assert!(matches!(
        decode_request(&requests["progress_card_id"]),
        Request::Progress(params) if params.card_id.as_deref() == Some("card!7~")
    ));

    let replies: Value = serde_json::from_slice(peer_sample!("awaited-work/replies.json")).unwrap();
    let items: Vec<ItemReply> = serde_json::from_value(replies["item"].clone()).unwrap();
    let sync: Vec<SyncReply> = serde_json::from_value(replies["sync"].clone()).unwrap();
    let list: Vec<ListReply> = serde_json::from_value(replies["list"].clone()).unwrap();
    assert!(items
        .iter()
        .any(|entry| entry.item.card_id.as_deref() == Some("card!7~")));
    assert_eq!(sync[0].lost, ["work!42~"]);
    assert_eq!(list[0].items[0].key, "work!42~");
}

/// Prefrontal's real handler (tag `awaited-work-v1.0`), recorded byte for byte:
/// every request decodes and validates, and every reply decodes as the type
/// Voice and Media reads for that operation, keeping `card_id` where served.
#[test]
fn awaited_work_served_samples_decode_with_the_pinned_contract() {
    let cases: Vec<Value> =
        serde_json::from_slice(peer_sample!("awaited-work-v1/requests-and-replies.json")).unwrap();
    assert_eq!(cases.len(), 10);
    let mut cards = Vec::new();
    for case in &cases {
        let request: Request = serde_json::from_value(case["request"].clone()).unwrap();
        request.validate().unwrap();
        let reply = case["reply"].clone();
        match case["request"]["method"].as_str().unwrap() {
            "awaited_work.sync" => {
                serde_json::from_value::<SyncReply>(reply).unwrap();
            }
            "awaited_work.list" => {
                serde_json::from_value::<ListReply>(reply).unwrap();
            }
            _ => {
                let item: ItemReply = serde_json::from_value(reply).unwrap();
                cards.push(item.item.card_id);
            }
        }
    }
    // open with a card, open without, progress setting one, progress
    // clearing one, then finish and cancel (both clear).
    assert_eq!(
        cards,
        [
            Some("direct-approval".into()),
            None,
            Some("program-approval".into()),
            None,
            None,
            None
        ]
    );
}
