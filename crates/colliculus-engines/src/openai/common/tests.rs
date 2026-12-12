use super::*;
use cortexkit_role_media::jobs::{ImageOutput, SynthesizeOutput, VideoOutput};
use rustls::{ClientConfig, NamedGroup, RootCertStore};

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
fn vendor_tls_prefers_hybrid_key_exchange_with_x25519_fallback() {
    let _client = client();
    // The HTTPS and WebSocket clients both use the process default provider.
    // Trust roots do not affect its key exchange groups.
    let config = ClientConfig::builder()
        .with_root_certificates(RootCertStore::empty())
        .with_no_client_auth();
    let groups = &config.crypto_provider().kx_groups;
    assert_eq!(
        groups.first().map(|group| group.name()),
        Some(NamedGroup::X25519MLKEM768)
    );
    assert!(groups
        .iter()
        .any(|group| group.name() == NamedGroup::X25519));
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
fn pcm_wav_uses_source_rate_channels_and_bit_depth() {
    // A non-default sample rate catches wrappers that label all PCM as 24 kHz.
    let pcm = [0, 1, 2, 3, 4, 5];
    let wav = pcm_wav(&pcm, 16_000, 2, 24).unwrap();
    assert_eq!(&wav[..4], b"RIFF");
    assert_eq!(&wav[4..8], &42_u32.to_le_bytes());
    assert_eq!(&wav[8..16], b"WAVEfmt ");
    assert_eq!(&wav[16..20], &16_u32.to_le_bytes());
    assert_eq!(&wav[20..22], &1_u16.to_le_bytes());
    assert_eq!(&wav[22..24], &2_u16.to_le_bytes());
    assert_eq!(&wav[24..28], &16_000_u32.to_le_bytes());
    assert_eq!(&wav[28..32], &96_000_u32.to_le_bytes());
    assert_eq!(&wav[32..34], &6_u16.to_le_bytes());
    assert_eq!(&wav[34..36], &24_u16.to_le_bytes());
    assert_eq!(&wav[36..40], b"data");
    assert_eq!(&wav[40..44], &6_u32.to_le_bytes());
    assert_eq!(&wav[44..], &pcm);
    assert_eq!(wav.len(), 50);
}

#[test]
fn pcm_wav_pads_odd_chunks_without_counting_padding_as_pcm() {
    let wav = pcm_wav(&[128], 8_000, 1, 8).unwrap();
    assert_eq!(&wav[4..8], &38_u32.to_le_bytes());
    assert_eq!(&wav[40..44], &1_u32.to_le_bytes());
    assert_eq!(&wav[44..], &[128, 0]);
}

#[test]
fn pcm_wav_rejects_invalid_or_unrepresentable_formats() {
    for (rate, channels, bits) in [
        (0, 1, 16),
        (16_000, 0, 16),
        (16_000, 1, 0),
        (16_000, 1, 7),
        (u32::MAX, 2, 16),
        (16_000, u16::MAX, 16),
    ] {
        assert!(pcm_wav(&[], rate, channels, bits).is_none());
    }
    assert!(pcm_wav(&[0], 16_000, 1, 16).is_none());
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
