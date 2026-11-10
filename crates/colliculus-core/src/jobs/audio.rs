use std::io::{Cursor, ErrorKind};

use symphonia::core::{
    codecs::DecoderOptions,
    errors::Error,
    formats::{FormatOptions, FormatReader},
    io::MediaSourceStream,
    meta::MetadataOptions,
    probe::Hint,
};

/// Prefer the container's frame count: decoding a long recording just to admit it
/// would otherwise tie up the submit path before it reaches the bounded queue.
pub fn duration_ms(bytes: Vec<u8>, mime: &str) -> Option<u64> {
    if mime
        .split(';')
        .next()?
        .trim()
        .eq_ignore_ascii_case("audio/L16")
    {
        return pcm_duration(bytes.len(), mime);
    }
    let source = MediaSourceStream::new(Box::new(Cursor::new(bytes)), Default::default());
    let mut hint = Hint::new();
    hint.mime_type(mime);
    let format = symphonia::default::get_probe()
        .format(
            &hint,
            source,
            &FormatOptions::default(),
            &MetadataOptions::default(),
        )
        .ok()?
        .format;
    container_duration(format)
}

fn container_duration(mut format: Box<dyn FormatReader>) -> Option<u64> {
    let track = format.default_track()?;
    if let Some(frames) = track.codec_params.n_frames {
        return milliseconds(frames, track.codec_params.sample_rate?);
    }
    let track_id = track.id;
    let mut decoder = symphonia::default::get_codecs()
        .make(&track.codec_params, &DecoderOptions::default())
        .ok()?;
    let mut frames = 0_u64;
    let mut sample_rate = None;
    loop {
        let packet = match format.next_packet() {
            Ok(packet) => packet,
            Err(Error::IoError(error)) if error.kind() == ErrorKind::UnexpectedEof => break,
            Err(_) => return None,
        };
        if packet.track_id() != track_id {
            continue;
        }
        let audio = decoder.decode(&packet).ok()?;
        let rate = audio.spec().rate;
        if sample_rate.is_some_and(|previous| previous != rate) {
            return None;
        }
        sample_rate = Some(rate);
        frames = frames.checked_add(audio.frames() as u64)?;
    }
    milliseconds(frames, sample_rate?)
}

fn pcm_duration(bytes: usize, mime: &str) -> Option<u64> {
    let mut rate = None;
    let mut channels = None;
    for parameter in mime.split(';').skip(1) {
        let (key, value) = parameter.trim().split_once('=')?;
        match key {
            "rate" => rate = value.parse::<u32>().ok(),
            "channels" => channels = value.parse::<usize>().ok(),
            _ => {}
        }
    }
    let frame_bytes = channels?.checked_mul(2).filter(|bytes| *bytes != 0)?;
    if !bytes.is_multiple_of(frame_bytes) {
        return None;
    }
    milliseconds((bytes / frame_bytes).try_into().ok()?, rate?)
}

fn milliseconds(frames: u64, rate: u32) -> Option<u64> {
    if rate == 0 {
        return None;
    }
    u64::try_from(u128::from(frames) * 1_000 / u128::from(rate)).ok()
}

#[cfg(test)]
mod tests {
    use super::*;
    use symphonia::core::io::ReadOnlySource;

    #[test]
    fn metadata_frames_do_not_require_decodable_packets() {
        let mut wav = b"RIFF".to_vec();
        wav.extend(16_036_u32.to_le_bytes());
        wav.extend(b"WAVEfmt ");
        wav.extend(16_u32.to_le_bytes());
        wav.extend(1_u16.to_le_bytes());
        wav.extend(1_u16.to_le_bytes());
        wav.extend(8_000_u32.to_le_bytes());
        wav.extend(16_000_u32.to_le_bytes());
        wav.extend(2_u16.to_le_bytes());
        wav.extend(16_u16.to_le_bytes());
        wav.extend(b"data");
        wav.extend(16_000_u32.to_le_bytes());
        // The data chunk declares 8,000 frames but contains no sample packets.
        assert_eq!(duration_ms(wav, "audio/wav"), Some(1_000));
    }

    #[test]
    fn missing_container_frame_count_decodes_and_counts_frames() {
        // Three silent MPEG-1 layer III frames, 1,152 samples each at 44,100 Hz.
        let mut frame = vec![0_u8; 417];
        frame[..4].copy_from_slice(&[0xff, 0xfb, 0x90, 0x64]);
        let bytes = frame.repeat(3);
        // A non-seekable source prevents the MP3 reader's bitrate-based estimate,
        // leaving the same absent-frame-count condition as streaming containers.
        let source = MediaSourceStream::new(
            Box::new(ReadOnlySource::new(Cursor::new(bytes))),
            Default::default(),
        );
        let format = symphonia::default::get_probe()
            .format(
                &Hint::new(),
                source,
                &FormatOptions::default(),
                &MetadataOptions::default(),
            )
            .unwrap()
            .format;
        assert_eq!(format.default_track().unwrap().codec_params.n_frames, None);
        assert_eq!(container_duration(format), Some(78));
    }

    #[test]
    fn raw_pcm_uses_frame_parameters_and_unknown_audio_is_undeterminable() {
        assert_eq!(
            duration_ms(vec![0; 48_000], "audio/L16;rate=16000;channels=1"),
            Some(1_500)
        );
        assert_eq!(
            duration_ms(vec![0; 3], "audio/L16;rate=16000;channels=1"),
            None
        );
        assert_eq!(duration_ms(vec![1, 2, 3], "audio/wav"), None);
        assert_eq!(milliseconds(u64::MAX, 1), None);
    }
}
