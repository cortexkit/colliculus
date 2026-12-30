use super::*;
use crate::{
    engine::{AuthDescriptor, AuthScheme, InvalidKeyEvidence, InvalidKeyRule},
    rows::{compiled_rows, request_url},
};
use cortexkit_role_media::{
    describe::Kind,
    jobs::{check_image_output, SubmitRequest},
};
use serde_json::json;
use wiremock::{
    matchers::{method, path},
    Mock, MockServer, ResponseTemplate,
};

pub(crate) const PNG: &[u8] = b"\x89PNG\r\n\x1a\n\0\0\0\rIHDR\0\0\x04\0\0\0\x04\0";
pub(crate) const JPEG: &[u8] = b"\xff\xd8\xff\xc0\0\x0b\x08\0\x01\0\x02\x01\x01\x11\0\xff\xd9";

pub(crate) fn transport(server: &MockServer) -> ImageHttp {
    ImageHttp {
        timeout: Duration::from_secs(2),
        poll_interval: Duration::ZERO,
        mock_origin: Some(Url::parse(&server.uri()).unwrap()),
        ..Default::default()
    }
}

pub(crate) fn request(family: Family, api: &str, header: &str, input: Value) -> EngineRequest {
    let row = compiled_rows()
        .unwrap()
        .into_iter()
        .find(|row| row.family == family)
        .unwrap();
    EngineRequest {
        url: request_url(api, &row),
        request: SubmitRequest::new(
            "image-job".into(),
            Kind::Image,
            serde_json::from_value(input).unwrap(),
            row.engine.model,
        ),
        media: vec![],
        terms: vec![],
        decoded_duration_ms: 0,
        vendor_job: None,
        credential: Some(
            EngineCredential::new(
                vec![],
                AuthDescriptor {
                    header: header.into(),
                    scheme: AuthScheme::Raw,
                },
                InvalidKeyRule::Vault(InvalidKeyEvidence {
                    status: 401,
                    error_code: None,
                    error_code_field: None,
                }),
            )
            .with_hosts(vec![Url::parse(api).unwrap().host_str().unwrap().into()]),
        ),
    }
}

pub(crate) async fn reply(server: &MockServer, verb: &str, route: &str, status: u16, body: Value) {
    Mock::given(method(verb))
        .and(path(route))
        .respond_with(ResponseTemplate::new(status).set_body_json(body))
        .mount(server)
        .await;
}

pub(crate) fn assert_image(
    report: EngineReport,
    mime: &str,
    dimensions: (u64, u64),
    id: &str,
    selectors: Value,
) {
    let JobOutput::Image(output) = report.outcome.unwrap() else {
        panic!("expected image")
    };
    check_image_output(&output).unwrap();
    let [image] = output.images.as_slice() else {
        panic!("expected one image")
    };
    assert_eq!(image.mime, mime);
    assert_eq!(image.width.zip(image.height), Some(dimensions));
    assert_eq!(report.vendor_request_id.as_deref(), Some(id));
    assert_eq!(json!(report.selectors), selectors);
    assert_eq!(json!(report.measurements), one_billed_image());
}

pub(crate) fn one_billed_image() -> Value {
    json!([
        {"role":"output_image", "unit":"image", "quantity":"1", "measure":"billed", "source":"request_derived"}
    ])
}

/// The provider made the image, and then it couldn't be fetched or read.
pub(crate) fn assert_lost_image(mut report: EngineReport, expected: Outcome) {
    assert_eq!(json!(report.measurements.take()), one_billed_image());
    assert_failure(report, expected, None);
}

pub(crate) fn assert_failure(report: EngineReport, expected: Outcome, retry: Option<u64>) {
    let EngineFailure::Classified {
        outcome,
        message,
        provider_code,
        retry_after_ms,
    } = report.outcome.unwrap_err()
    else {
        panic!("expected a classified outcome")
    };
    // The one code that an image provider's failure can carry stands for a 401.
    if let Some(code) = provider_code {
        assert_eq!(
            (code.as_str(), &outcome),
            ("unauthorized", &Outcome::Refused)
        );
    }
    assert_eq!(outcome, expected);
    assert_eq!(message, "image provider did not return usable output");
    assert_eq!(retry_after_ms, retry);
    assert!(report.measurements.is_none());
}

pub(crate) fn assert_invalid(
    result: Result<EngineReport, cortexkit_role_media::errors::Refusal>,
    field: &str,
) {
    let error = json!(result.unwrap_err());
    assert_eq!(error["code"], "invalid_request");
    assert_eq!(error["detail"]["field"], format!("input.{field}"));
}
