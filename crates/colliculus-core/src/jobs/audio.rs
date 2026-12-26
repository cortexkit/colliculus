use std::io::{Cursor, ErrorKind};

use symphonia::core::{
    codecs::{CodecParameters, DecoderOptions, CODEC_TYPE_OPUS},
    errors::Error,
    formats::{FormatOptions, FormatReader, Packet},
    io::MediaSourceStream,
    meta::MetadataOptions,
    probe::Hint,
    units::TimeBase,
};

/// How long the recording is, read from its own bytes. None if they can't be
/// measured, whatever the caller says about them.
///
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
    // Some container readers panic on a broken file instead of refusing it. To
    // the caller that is one more file that can't be measured.
    std::panic::catch_unwind(|| file_duration(bytes, mime))
        .ok()
        .flatten()
}

fn file_duration(bytes: Vec<u8>, mime: &str) -> Option<u64> {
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
    // A video file can list its pictures first; only sound has a sample rate.
    let track = format
        .tracks()
        .iter()
        .find(|track| track.codec_params.sample_rate.is_some())
        .or_else(|| format.default_track())?;
    let (track_id, params) = (track.id, track.codec_params.clone());
    // A recording that was written as it was made has no count, or a zero.
    if let Some(ticks) = params.n_frames.filter(|ticks| *ticks > 0) {
        // The container's own clock counts samples in most formats, but
        // milliseconds in WebM.
        let clock = match params.time_base {
            Some(clock) => clock,
            None => sample_clock(params.sample_rate?),
        };
        return milliseconds(ticks, clock);
    }
    let Ok(mut decoder) =
        symphonia::default::get_codecs().make(&params, &DecoderOptions::default())
    else {
        return packets_duration(format, track_id, &params);
    };
    let mut frames = 0_u64;
    let mut sample_rate = None;
    while let Some(packet) = next_packet(&mut *format, track_id).ok()? {
        let audio = decoder.decode(&packet).ok()?;
        let rate = audio.spec().rate;
        if sample_rate.is_some_and(|previous| previous != rate) {
            return None;
        }
        sample_rate = Some(rate);
        frames = frames.checked_add(audio.frames() as u64)?;
    }
    milliseconds(frames, sample_clock(sample_rate.or(params.sample_rate)?))
}

/// Without a decoder: until the end of the last packet. Browsers record Opus in
/// WebM this way, with neither a total nor a length for each packet.
fn packets_duration(
    mut format: Box<dyn FormatReader>,
    track_id: u32,
    params: &CodecParameters,
) -> Option<u64> {
    let clock = params.time_base?;
    let mut end_us = None;
    while let Some(packet) = next_packet(&mut *format, track_id).ok()? {
        let length_us = match packet.dur() {
            0 if params.codec == CODEC_TYPE_OPUS => opus_packet_us(packet.buf())?,
            0 => return None,
            ticks => scaled(ticks, clock, 1_000_000)?,
        };
        let packet_end = scaled(packet.ts(), clock, 1_000_000)?.checked_add(length_us)?;
        end_us = end_us.max(Some(packet_end));
    }
    Some(end_us? / 1_000)
}

/// The next packet of the track, or None at the end of the recording.
fn next_packet(format: &mut dyn FormatReader, track_id: u32) -> Result<Option<Packet>, Error> {
    loop {
        match format.next_packet() {
            Ok(packet) if packet.track_id() == track_id => return Ok(Some(packet)),
            Ok(_) => {}
            Err(Error::IoError(error)) if error.kind() == ErrorKind::UnexpectedEof => {
                return Ok(None)
            }
            Err(error) => return Err(error),
        }
    }
}

/// The length that an Opus packet states in its first two bytes, in microseconds:
/// https://www.rfc-editor.org/rfc/rfc6716#section-3.1
fn opus_packet_us(packet: &[u8]) -> Option<u64> {
    let toc = *packet.first()?;
    let config = usize::from(toc >> 3);
    let frame_us = match config {
        0..=11 => [10_000, 20_000, 40_000, 60_000][config % 4],
        12..=15 => [10_000, 20_000][config % 2],
        _ => [2_500, 5_000, 10_000, 20_000][config % 4],
    };
    let frames = match toc & 0b11 {
        0 => 1,
        1 | 2 => 2,
        _ => u64::from(packet.get(1)? & 0b11_1111),
    };
    Some(frame_us * frames)
}

fn pcm_duration(bytes: usize, mime: &str) -> Option<u64> {
    let mut rate = None;
    let mut channels = None;
    for parameter in mime.split(';').skip(1) {
        let (key, value) = parameter.split_once('=')?;
        let value = value.trim().trim_matches('"');
        match key.trim().to_ascii_lowercase().as_str() {
            "rate" => rate = value.parse::<u32>().ok(),
            "channels" => channels = value.parse::<usize>().ok(),
            _ => {}
        }
    }
    let frame_bytes = channels?.checked_mul(2).filter(|bytes| *bytes != 0)?;
    if !bytes.is_multiple_of(frame_bytes) {
        return None;
    }
    milliseconds((bytes / frame_bytes).try_into().ok()?, sample_clock(rate?))
}

fn sample_clock(rate: u32) -> TimeBase {
    TimeBase {
        numer: 1,
        denom: rate,
    }
}

fn milliseconds(ticks: u64, clock: TimeBase) -> Option<u64> {
    scaled(ticks, clock, 1_000)
}

fn scaled(ticks: u64, clock: TimeBase, per_second: u32) -> Option<u64> {
    let ticks = u128::from(ticks) * u128::from(clock.numer) * u128::from(per_second);
    u64::try_from(ticks.checked_div(u128::from(clock.denom))?).ok()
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
        assert_eq!(
            duration_ms(vec![0; 48_000], "Audio/l16; Channels=\"1\"; RATE=16000"),
            Some(1_500)
        );
        assert_eq!(
            duration_ms(vec![0; 48_000], "audio/L16;rate=0;channels=1"),
            None
        );
        assert_eq!(milliseconds(u64::MAX, sample_clock(1)), None);
    }

    #[test]
    fn opus_packets_state_their_length() {
        // Configuration number in the upper five bits, then stereo, then how many
        // frames the packet has: one, two, or as many as the next byte says.
        assert_eq!(opus_packet_us(&[1 << 3]), Some(20_000));
        assert_eq!(opus_packet_us(&[(3 << 3) | 0b101]), Some(120_000));
        assert_eq!(opus_packet_us(&[(12 << 3) | 0b10]), Some(20_000));
        assert_eq!(opus_packet_us(&[(16 << 3) | 0b11, 48]), Some(120_000));
        assert_eq!(opus_packet_us(&[(31 << 3) | 0b11]), None);
        assert_eq!(opus_packet_us(&[]), None);
    }
}
