use super::*;
use crate::{
    engine::{AuthDescriptor, AuthScheme, EngineRequest, InvalidKeyRule},
    rows::{compiled_rows, request_url, EngineRow},
};
use cortexkit_role_media::{
    bias::BiasTerm,
    describe::Kind,
    jobs::{JobInput, SubmitRequest, TranscribeInput},
};
use wiremock::{
    matchers::{method, path},
    Mock, MockServer, Request, ResponseTemplate,
};

pub const AUDIO: &[u8] = &[2, 4, 8, 16];
const DURATION_MS: u64 = 12_345;

fn fixture_bytes() -> Vec<u8> {
    (65..73).collect()
}

pub fn row(provider: &str, model: &str) -> EngineRow {
    compiled_rows()
        .unwrap()
        .into_iter()
        .find(|row| row.key() == (Kind::Transcribe, provider.into(), model.into()))
        .unwrap()
}

pub fn request(
    row: &EngineRow,
    base: &str,
    hosts: &[&str],
    scheme: AuthScheme,
    rule: InvalidKeyRule,
    language: &str,
    terms: &[&str],
) -> EngineRequest {
    let audio = common::inline_media("audio/wav", AUDIO);
    EngineRequest {
        url: request_url(base, row),
        request: SubmitRequest::new(
            "transcribe-job".into(),
            Kind::Transcribe,
            JobInput::Transcribe(TranscribeInput::new(audio).with_language(language.into())),
            row.engine.model.clone(),
        ),
        media: AUDIO.to_vec(),
        terms: terms
            .iter()
            .map(|term| BiasTerm::new((*term).into(), 1.0))
            .collect(),
        decoded_duration_ms: DURATION_MS,
        vendor_job: None,
        credential: Some(
            EngineCredential::new(
                fixture_bytes(),
                AuthDescriptor {
                    header: "authorization".into(),
                    scheme,
                },
                rule,
            )
            .with_hosts(hosts.iter().map(|host| (*host).into()).collect()),
        ),
    }
}

pub fn is_authenticated(request: &Request, scheme: AuthScheme) -> bool {
    request.headers.get("authorization").is_some_and(|header| {
        let expected = [scheme.prefix().unwrap(), &fixture_bytes()].concat();
        header.as_bytes() == expected
    })
}

pub async fn mock_reply(server: &MockServer, verb: &str, route: &str, status: u16, body: Value) {
    Mock::given(method(verb))
        .and(path(route))
        .respond_with(ResponseTemplate::new(status).set_body_json(body))
        .mount(server)
        .await;
}

pub fn assert_usage(report: &EngineReport, selector: &str, value: &str) {
    let measurements = report.measurements.as_deref().unwrap();
    assert_eq!(measurements.len(), 1);
    let m = &measurements[0];
    assert_eq!(
        (&m.role, &m.unit, m.quantity.as_str(), m.measure, m.source),
        (
            &MeasurementRole::InputAudio,
            &Unit::Second,
            "12.345",
            Measure::Billed,
            Source::RequestDerived
        )
    );
    assert_eq!(report.selectors, [(selector.into(), value.into())].into());
}
