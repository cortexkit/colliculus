use super::*;
use cortexkit_role_media::jobs::{ImageOutput, SynthesizeOutput, VideoOutput};

#[test]
fn the_header_carries_each_schemes_prefix_and_an_unknown_scheme_sends_nothing() {
    use crate::engine::{AuthDescriptor, AuthScheme, InvalidKeyRule};
    let header = |scheme| {
        auth_header(&EngineCredential::new(
            b"invented-key".to_vec(),
            AuthDescriptor {
                header: "authorization".into(),
                scheme,
            },
            InvalidKeyRule::Never,
        ))
    };
    for (scheme, expected) in [
        (AuthScheme::Bearer, "Bearer invented-key"),
        (AuthScheme::Raw, "invented-key"),
        (AuthScheme::Key, "Key invented-key"),
        (AuthScheme::Token, "Token invented-key"),
        (AuthScheme::Basic, "Basic invented-key"),
    ] {
        let value = header(scheme).unwrap();
        assert!(value.is_sensitive());
        assert_eq!(value.to_str().unwrap(), expected);
    }
    assert!(header(AuthScheme::Unsupported).is_err());
}

#[test]
fn inline_media_integrity_describes_decoded_bytes() {
    let media = inline_media("image/png", b"abc");
    assert_eq!(media.mime, "image/png");
    assert_eq!(media.bytes, 3);
    assert_eq!(
        media.sha256,
        "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
    );
    assert_eq!(media.data.as_deref(), Some("YWJj"));
    assert_eq!(
        STANDARD.decode(media.data.as_ref().unwrap()).unwrap(),
        b"abc"
    );
    assert!(media.object_id.is_none());
    cortexkit_role_media::objects::check_media(&media).unwrap();
}

#[test]
fn pcm_wav_is_mono_16_bit_at_the_given_rate() {
    // A rate other than the usual 24 kHz catches a wrapper that assumes it.
    let pcm = [0, 1, 2, 3, 4, 5];
    let wav = pcm_wav(&pcm, 16_000).unwrap();
    assert_eq!(&wav[..4], b"RIFF");
    assert_eq!(&wav[4..8], &42_u32.to_le_bytes());
    assert_eq!(&wav[8..16], b"WAVEfmt ");
    assert_eq!(&wav[16..20], &16_u32.to_le_bytes());
    assert_eq!(&wav[20..22], &1_u16.to_le_bytes());
    assert_eq!(&wav[22..24], &1_u16.to_le_bytes());
    assert_eq!(&wav[24..28], &16_000_u32.to_le_bytes());
    assert_eq!(&wav[28..32], &32_000_u32.to_le_bytes());
    assert_eq!(&wav[32..34], &2_u16.to_le_bytes());
    assert_eq!(&wav[34..36], &16_u16.to_le_bytes());
    assert_eq!(&wav[36..40], b"data");
    assert_eq!(&wav[40..44], &6_u32.to_le_bytes());
    assert_eq!(&wav[44..], &pcm);
}

#[test]
fn pcm_wav_refuses_half_a_sample_and_rates_that_cannot_be_written() {
    assert!(pcm_wav(&[0], 16_000).is_none());
    assert!(pcm_wav(&[], 0).is_none());
    assert!(pcm_wav(&[], u32::MAX).is_none());
}

#[test]
fn generic_success_preserves_each_output_without_transcription_usage_fallback() {
    let media = inline_media("audio/wav", b"abc");
    for output in [
        JobOutput::Transcribe(TranscribeOutput::new("text".into(), vec![], false)),
        JobOutput::Synthesize(SynthesizeOutput::new(media.clone())),
        JobOutput::Image(ImageOutput::new(vec![media.clone()])),
        JobOutput::Video(VideoOutput::new(media)),
    ] {
        let report = success_report(output.clone(), vec![], Some("request-1".into()), 1234);
        assert_eq!(report.outcome.unwrap(), output);
        assert!(report.measurements.unwrap().is_empty());
        assert_eq!(report.vendor_request_id.as_deref(), Some("request-1"));
        assert_eq!(report.decoded_duration_ms, 1234);
    }
}

#[test]
fn failures_use_the_callers_kind_message_and_preserve_transcription_text() {
    for message in [
        TRANSCRIPTION_FAILURE,
        "image provider did not return a usable image",
    ] {
        let EngineFailure::Classified {
            message: actual,
            retry_after_ms,
            ..
        } = failure(Outcome::RateLimited, None, Some(123), message)
        else {
            panic!("expected classified failure")
        };
        assert_eq!(actual, message);
        assert_eq!(retry_after_ms, Some(123));
    }
    let report = transcribe_report(None, vec![], None, 1000);
    let EngineFailure::Classified { message, .. } = report.outcome.unwrap_err() else {
        panic!("expected classified failure")
    };
    assert_eq!(message, "transcription provider did not return usable text");
}

#[test]
fn an_amount_with_more_than_nine_decimals_is_rounded_and_not_dropped() {
    for (sent, billed) in [
        ("4.300000000000001", "4.3"),
        ("0.30000000000000004", "0.3"),
        ("1.0000000005", "1.000000001"),
        ("1.0000000004999", "1"),
        ("0.9999999999", "1"),
        ("12345e-12", "0.000000012"),
        ("5e-10", "0.000000001"),
        ("4e-10", "0"),
        ("1e-400", "0"),
        ("1.123456789", "1.123456789"),
        ("1.25e1", "12.5"),
        ("7e2", "700"),
        ("0.000", "0"),
    ] {
        assert_eq!(decimal(sent).as_deref(), Some(billed), "{sent}");
        let number = crate::engine::http::exact_json(sent).unwrap();
        assert_eq!(quantity(&number).as_deref(), Some(billed), "{sent}");
    }
    for not_an_amount in ["-1", "-0.00000000001", "1e19", "1e400"] {
        assert_eq!(decimal(not_an_amount), None, "{not_an_amount}");
    }
}
