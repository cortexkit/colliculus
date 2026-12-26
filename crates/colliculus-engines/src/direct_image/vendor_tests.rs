use super::*;
use crate::{
    engine::{AuthDescriptor, AuthScheme, EngineRequest, InvalidKeyRule},
    rows::{compiled_rows, request_url, Family},
};
use cortexkit_role_media::{
    describe::Kind,
    jobs::{ImageInput, JobInput, SubmitRequest},
};
use wiremock::{
    matchers::{method, path},
    Mock, MockServer, Request, ResponseTemplate,
};

pub(crate) const PNG: &[u8] = b"\x89PNG\r\n\x1a\n\0\0\0\rIHDR\0\0\0\x20\0\0\0\x10";

fn fake_credential() -> Vec<u8> {
    (65..73).collect()
}

pub(crate) fn credential(family: Family, hosts: &[&str], rule: InvalidKeyRule) -> EngineCredential {
    let (header, scheme) = match family {
        Family::Bfl => ("x-key", AuthScheme::Raw),
        Family::Recraft => ("authorization", AuthScheme::Bearer),
        _ => unreachable!(),
    };
    EngineCredential::new(
        fake_credential(),
        AuthDescriptor {
            header: header.into(),
            scheme,
        },
        rule,
    )
    .with_hosts(hosts.iter().map(|host| (*host).into()).collect())
}

pub(crate) fn request(
    family: Family,
    base: &str,
    input: ImageInput,
    hosts: &[&str],
    rule: InvalidKeyRule,
) -> EngineRequest {
    let row = compiled_rows()
        .unwrap()
        .into_iter()
        .find(|row| row.family == family)
        .unwrap();
    EngineRequest {
        url: request_url(base, &row),
        request: SubmitRequest::new(
            "image-job".into(),
            Kind::Image,
            JobInput::Image(input),
            row.engine.model,
        ),
        media: vec![],
        terms: vec![],
        decoded_duration_ms: 0,
        vendor_job: None,
        credential: Some(credential(family, hosts, rule)),
    }
}

pub(crate) fn transport(server: &MockServer) -> ImageHttp {
    ImageHttp {
        mock_origin: Some(Url::parse(&server.uri()).unwrap()),
        timeout: Duration::from_secs(2),
        ..ImageHttp::default()
    }
}

pub(crate) fn authenticated(request: &Request, header: &str, prefix: &[u8]) -> bool {
    request
        .headers
        .get(header)
        .is_some_and(|value| value.as_bytes() == [prefix, &fake_credential()].concat())
}

pub(crate) async fn reply(
    server: &MockServer,
    verb: &str,
    route: &str,
    response: ResponseTemplate,
) {
    Mock::given(method(verb))
        .and(path(route))
        .respond_with(response)
        .mount(server)
        .await;
}
