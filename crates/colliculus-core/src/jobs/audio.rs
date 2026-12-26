use std::{
    io::{Cursor, ErrorKind},
    sync::Arc,
};

use symphonia::core::{
    codecs::{CodecParameters, DecoderOptions, CODEC_TYPE_OPUS},
    errors::Error,
    formats::{FormatOptions, FormatReader},
    io::{MediaSourceStream, ReadBytes},
    meta::MetadataOptions,
    probe::Instantiate,
    units::TimeBase,
};

const NANOS: u32 = 1_000_000_000;

/// How long the recording is, read from its own bytes. None if they can't be
/// measured, whatever the caller says about them.
///
/// The container's total is enough for most files. The others are read to the
/// end, and decoded only where a packet doesn't say how long it is.
pub fn duration_ms(bytes: Vec<u8>, mime: &str) -> Option<u64> {
    if mime
        .split(';')
        .next()?
        .trim()
        .eq_ignore_ascii_case("audio/L16")
    {
        return pcm_duration(bytes.len(), mime);
    }
    // A container reader can panic on a broken file instead of refusing it, for
    // example if its unit of time is zero. To the caller that is one more file that
    // can't be measured. A length that no memory can hold would end the whole
    // process instead, which can't be caught, so such a file never gets that far:
    // `file_duration` checks the lengths before a reader does.
    std::panic::catch_unwind(|| file_duration(bytes))
        .ok()
        .flatten()
}

/// The bytes of a file, for the container reader and for the checks before it.
#[derive(Clone)]
struct Shared(Arc<Vec<u8>>);

impl AsRef<[u8]> for Shared {
    fn as_ref(&self) -> &[u8] {
        &self.0
    }
}

fn file_duration(bytes: Vec<u8>) -> Option<u64> {
    let shared = Shared(Arc::new(bytes));
    let file: &[u8] = shared.as_ref();
    let mut stream =
        MediaSourceStream::new(Box::new(Cursor::new(shared.clone())), Default::default());
    // The library takes the first container whose marker it finds, whatever type
    // is declared and even if other bytes come before it. Finding the marker with
    // the library's own search means that the reader checked for is the one that runs.
    let open = loop {
        match symphonia::default::get_probe().next(&mut stream).ok()? {
            Instantiate::Format(open) => break open,
            // A tag in front of the recording.
            Instantiate::Metadata(tag) => {
                tag(&MetadataOptions::default())
                    .read_all(&mut stream)
                    .ok()?;
            }
        }
    };
    let marker = usize::try_from(stream.pos()).ok()?;
    let recording = file.get(marker..)?;
    let mut ogg_parts = None;
    if recording.starts_with(&webm::MARKER) {
        webm::check(file, marker)?;
    } else if recording.starts_with(b"ftyp") {
        // The reader goes back to the first byte of the file, so its first box has
        // to begin there: four bytes of length, then this name.
        if marker != 4 {
            return None;
        }
        check_mp4(file, b"file")?;
    } else if recording.starts_with(b"OggS") {
        ogg_parts = Some(count_ogg_parts(recording));
    }
    let format = open(stream, &FormatOptions::default()).ok()?;
    match ogg_parts {
        Some(parts) => ogg_duration(format, parts),
        None => container_duration(format),
    }
}

fn container_duration(mut format: Box<dyn FormatReader>) -> Option<u64> {
    let (_, params) = sound_track(&*format)?;
    // A recording that was written as it was made has no count, or a zero.
    if let Some(ticks) = params.n_frames.filter(|ticks| *ticks > 0) {
        return milliseconds(ticks, clock(&params)?);
    }
    let (nanos, false) = packets_length(&mut *format, false)? else {
        return None;
    };
    (nanos > 0).then_some(nanos / 1_000_000)
}

/// An Ogg file can hold several recordings, one after the other. The reader gives
/// the total of the first one only, so all packets are added up.
fn ogg_duration(mut format: Box<dyn FormatReader>, parts: usize) -> Option<u64> {
    let mut total = 0_u64;
    for part in 1..=parts {
        let (nanos, another) = packets_length(&mut *format, true)?;
        // The reader drops the sound of a part whose packets are all on one page,
        // if another part follows. It also takes a part that it can't read for the
        // end of the file. Either would make the recording look shorter than it is.
        if nanos == 0 || another != (part < parts) {
            return None;
        }
        total = total.checked_add(nanos)?;
    }
    (total > 0).then_some(total / 1_000_000)
}

/// How many recordings follow each other in an Ogg file. Each one begins with the
/// first pages of all its streams: https://www.rfc-editor.org/rfc/rfc3533#section-6
fn count_ogg_parts(mut file: &[u8]) -> usize {
    const HEADER: usize = 27;
    let mut parts = 0;
    let mut starting = false;
    while let Some(page) = file.windows(4).position(|bytes| bytes == b"OggS") {
        file = &file[page..];
        let Some(header) = file.get(..HEADER) else {
            break;
        };
        let starts_stream = header[5] & 0b10 != 0;
        if starts_stream && !starting {
            parts += 1;
        }
        starting = starts_stream;
        let body = HEADER + usize::from(header[26]);
        let Some(lengths) = file.get(HEADER..body) else {
            break;
        };
        let length: usize = lengths.iter().copied().map(usize::from).sum();
        file = file.get(body + length..).unwrap_or_default();
    }
    parts
}

fn sound_track(format: &dyn FormatReader) -> Option<(u32, CodecParameters)> {
    // A video file can list its pictures first; only sound has a sample rate.
    let track = format
        .tracks()
        .iter()
        .find(|track| track.codec_params.sample_rate.is_some())
        .or_else(|| format.default_track())?;
    Some((track.id, track.codec_params.clone()))
}

/// The clock of a container's times. It counts samples in most formats, but
/// milliseconds in WebM.
fn clock(params: &CodecParameters) -> Option<TimeBase> {
    params
        .time_base
        .or_else(|| params.sample_rate.map(sample_clock))
}

/// Adds up the packets of the sound, in nanoseconds, to the end of the recording.
/// Also says whether another recording follows in the same file.
fn packets_length(format: &mut dyn FormatReader, is_ogg: bool) -> Option<(u64, bool)> {
    let (track_id, params) = sound_track(format)?;
    let clock = clock(&params)?;
    let mut decoder = None;
    let mut total = 0_u64;
    loop {
        let packet = match format.next_packet() {
            Ok(packet) if packet.track_id() == track_id => packet,
            Ok(_) => continue,
            Err(Error::IoError(error)) if error.kind() == ErrorKind::UnexpectedEof => {
                return Some((total, false));
            }
            Err(Error::ResetRequired) => return Some((total, true)),
            Err(_) => return None,
        };
        let length = match packet.dur() {
            _ if params.codec == CODEC_TYPE_OPUS => opus_packet_us(packet.buf())? * 1_000,
            // The Ogg reader works out every length from the packet itself. A Vorbis
            // stream really begins with a packet that has no sound of its own.
            0 if is_ogg => 0,
            0 => {
                if decoder.is_none() {
                    decoder = Some(
                        symphonia::default::get_codecs()
                            .make(&params, &DecoderOptions::default())
                            .ok()?,
                    );
                }
                let audio = decoder.as_mut()?.decode(&packet).ok()?;
                scaled(
                    audio.frames() as u64,
                    sample_clock(audio.spec().rate),
                    NANOS,
                )?
            }
            ticks => scaled(ticks, clock, NANOS)?,
        };
        total = total.checked_add(length)?;
    }
}

/// Checks the boxes of an MP4 before the reader does: none may be longer than what
/// is left of the box around it, which the reader doesn't compare, and no table may
/// say that it has more entries than fit in it. The reader takes the memory for
/// either at once. `kind` is the name of the box whose content is `boxes`, or `file`.
///
/// It looks into the boxes that the reader opens, and nowhere else, because other
/// boxes can hold something else than boxes. So it never goes deeper than they do.
fn check_mp4(mut boxes: &[u8], kind: &[u8]) -> Option<()> {
    while !boxes.is_empty() {
        let name = boxes.get(4..8)?;
        let (header, length) = match number(boxes.get(..4)?)? {
            1 => (16, usize::try_from(number(boxes.get(8..16)?)?).ok()?),
            // The samples may go on to the end of the file.
            0 if kind == b"file" && name == b"mdat" => (8, boxes.len()),
            length => (8, usize::try_from(length).ok()?),
        };
        let data = boxes.get(header..length)?;
        boxes = &boxes[length..];
        match (kind, name) {
            (b"file", b"moov" | b"moof")
            | (b"moov", b"trak" | b"mvex" | b"udta")
            | (b"trak", b"mdia" | b"edts")
            | (b"mdia", b"minf")
            | (b"minf", b"stbl")
            | (b"moof", b"traf")
            | (b"meta", b"ilst") => check_mp4(data, name)?,
            // Its version comes before its boxes.
            (b"file" | b"udta", b"meta") => check_mp4(data.get(4..)?, name)?,
            // Every other child is a tag, which holds its name and value as boxes.
            (b"ilst", _) if name != b"free" && name != b"skip" => check_mp4(data, b"tag")?,
            (b"stbl", b"stco") => check_table(data, 4, 4)?,
            (b"stbl", b"stts" | b"co64") => check_table(data, 4, 8)?,
            (b"stbl", b"stsc") => check_table(data, 4, 12)?,
            // It lists the sizes only if there isn't one size for all samples.
            (b"stbl", b"stsz") if number(data.get(4..8)?)? == 0 => check_table(data, 8, 4)?,
            _ => {}
        }
    }
    Some(())
}

/// Whether an MP4 table has room for all its entries of `entry` bytes. Their number
/// is at `at`, and they follow it.
fn check_table(table: &[u8], at: usize, entry: usize) -> Option<()> {
    let entries = usize::try_from(number(table.get(at..at + 4)?)?).ok()?;
    (entries.checked_mul(entry)? <= table.len() - (at + 4)).then_some(())
}

/// A big-endian number of up to eight bytes.
fn number(bytes: &[u8]) -> Option<u64> {
    (bytes.len() <= 8).then(|| {
        bytes
            .iter()
            .fold(0, |number, byte| (number << 8) | u64::from(*byte))
    })
}

/// Checks the lengths in a WebM or Matroska file before the reader does: the reader
/// takes as much memory as an element says it has, and compares that with the
/// element around it only if the size of that one is known.
/// The format: https://www.rfc-editor.org/rfc/rfc8794 and
/// https://www.rfc-editor.org/rfc/rfc9559
mod webm {
    use super::number;

    /// The id of the element that every file begins with.
    pub const MARKER: [u8; 4] = [0x1a, 0x45, 0xdf, 0xa3];

    const EBML: u32 = u32::from_be_bytes(MARKER);
    const SEGMENT: u32 = 0x1853_8067;
    const CLUSTER: u32 = 0x1f43_b675;
    const SIMPLE_BLOCK: u32 = 0xa3;
    const BLOCK_GROUP: u32 = 0xa0;
    const BLOCK: u32 = 0xa1;
    const SEEK_HEAD: u32 = 0x114d_9b74;
    const SEEK: u32 = 0x4dbb;
    const SEEK_ID: u32 = 0x53ab;
    const SEEK_POSITION: u32 = 0x53ac;
    const INFO: u32 = 0x1549_a966;
    const TRACKS: u32 = 0x1654_ae6b;
    const TRACK_ENTRY: u32 = 0xae;
    const AUDIO: u32 = 0xe1;
    const CODEC_PRIVATE: u32 = 0x63a2;
    const CUES: u32 = 0x1c53_bb6b;
    const CUE_POINT: u32 = 0xbb;
    const CUE_TRACK_POSITIONS: u32 = 0xb7;
    const TAGS: u32 = 0x1254_c367;
    const TAG: u32 = 0x7373;
    const SIMPLE_TAG: u32 = 0x67c8;

    /// Far more than the codec's own data takes, even with a cover picture. For
    /// Vorbis, it begins with a list of sizes that the reader trusts, and that can
    /// add up to 255 times the length of the list.
    const CODEC_PRIVATE_MAX: usize = 16 * 1024 * 1024;
    /// Real files need about six levels.
    const DEPTH_MAX: usize = 16;

    struct Element {
        id: u32,
        /// Where its data begins and ends in the file. The end can be unknown.
        data: usize,
        end: Option<usize>,
    }

    /// Checks the file, whose first element is at `start`.
    pub fn check(file: &[u8], start: usize) -> Option<()> {
        let mut segment = None;
        let mut listed: Vec<(u32, usize)> = Vec::new();
        walk(file, start, file.len(), |element| {
            match element.id {
                SEGMENT => {
                    segment.get_or_insert(element.data);
                }
                SEEK => {
                    let (id, position) = seek_entry(file, element)?;
                    // The reader goes to each of these once more and keeps what it
                    // finds. Many entries for one large element would fill the memory.
                    if matches!(id, INFO | TRACKS | CUES | TAGS) {
                        if listed.iter().any(|(known, _)| *known == id) {
                            return None;
                        }
                        listed.push((id, position));
                    }
                }
                _ => {}
            }
            Some(())
        })?;
        // An entry can point anywhere, also into data that isn't an element.
        for (id, position) in listed {
            let at = segment?.checked_add(position)?;
            let target = element(file, at, file.len())?;
            if target.id != id {
                return None;
            }
            walk(file, at, target.end?, |_| Some(()))?;
        }
        Some(())
    }

    /// Goes through the elements from `at` to `end`, and through the content of
    /// those that the reader opens.
    fn walk(
        file: &[u8],
        mut at: usize,
        end: usize,
        mut visit: impl FnMut(&Element) -> Option<()>,
    ) -> Option<()> {
        let mut open = vec![end];
        while let Some(&limit) = open.last() {
            if at == limit {
                open.pop();
                continue;
            }
            let element = element(file, at, limit)?;
            visit(&element)?;
            at = element.data;
            let end = match element.end {
                Some(end) => end,
                // A recording that is written as it is made can't know these two
                // sizes. The content is then limited by what is around it.
                None if matches!(element.id, SEGMENT | CLUSTER) => continue,
                None => return None,
            };
            let data = &file[at..end];
            match element.id {
                SEGMENT | CLUSTER => open.push(end),
                EBML | BLOCK_GROUP | SEEK_HEAD | SEEK | INFO | TRACKS | TRACK_ENTRY | AUDIO
                | CUES | CUE_POINT | CUE_TRACK_POSITIONS | TAGS | TAG | SIMPLE_TAG => {
                    // The reader takes a size of zero for an unknown one, and reads
                    // on after the end.
                    if data.is_empty() {
                        return None;
                    }
                    open.push(end);
                }
                SIMPLE_BLOCK | BLOCK => {
                    check_block(data)?;
                    at = end;
                }
                CODEC_PRIVATE => {
                    // The reader never stops looking for FLAC's stream info, which
                    // has the number 0, if it doesn't come first.
                    let endless = data.starts_with(b"fLaC") && data.get(4)? & 0x7f != 0;
                    if endless || data.len() > CODEC_PRIVATE_MAX {
                        return None;
                    }
                    at = end;
                }
                _ => at = end,
            }
            if open.len() > DEPTH_MAX {
                return None;
            }
        }
        Some(())
    }

    /// The element at `at`, which has to end by `limit`.
    fn element(file: &[u8], at: usize, limit: usize) -> Option<Element> {
        let rest = file.get(at..limit)?;
        let id_len = coded_len(rest)?;
        // With a longer one the reader would look for the next id that it knows,
        // byte by byte, and go on there.
        if id_len > 4 {
            return None;
        }
        let id = u32::try_from(number(&rest[..id_len])?).ok()?;
        let (size, size_len) = coded_number(&rest[id_len..])?;
        let data = at + id_len + size_len;
        let unknown = size == max(size_len);
        let end = match usize::try_from(size).ok()? {
            _ if unknown => None,
            size if size <= limit - data => Some(data + size),
            _ => return None,
        };
        Some(Element { id, data, end })
    }

    /// The length of the number at the start of `bytes`: as many bytes as the first
    /// one has zeros in front, and one more. None if they aren't all there.
    fn coded_len(bytes: &[u8]) -> Option<usize> {
        let len = bytes.first()?.leading_zeros() as usize + 1;
        (len <= 8 && len <= bytes.len()).then_some(len)
    }

    /// The largest number of that length. As a size it means unknown.
    fn max(len: usize) -> u64 {
        (1 << (7 * len)) - 1
    }

    /// The number at the start of `bytes`, and its length.
    fn coded_number(bytes: &[u8]) -> Option<(u64, usize)> {
        let len = coded_len(bytes)?;
        Some((number(&bytes[..len])? & max(len), len))
    }

    /// The id in an entry of the index, and its place from the start of the segment.
    fn seek_entry(file: &[u8], entry: &Element) -> Option<(u32, usize)> {
        let (mut id, mut position) = (None, None);
        let (mut at, end) = (entry.data, entry.end?);
        while at < end {
            let member = element(file, at, end)?;
            at = member.end?;
            let value = &file[member.data..at];
            match member.id {
                SEEK_ID => id = Some(number(value)?),
                SEEK_POSITION => position = Some(number(value)?),
                _ => {}
            }
        }
        // The reader uses the last four bytes of a longer id.
        Some((id? as u32, usize::try_from(position?).ok()?))
    }

    /// Checks the sizes of the frames in a block that has several.
    fn check_block(block: &[u8]) -> Option<()> {
        // The track, a time of two bytes and the flags come first.
        let start = coded_len(block)? + 3;
        let flags = *block.get(start - 1)?;
        let xiph = match (flags >> 1) & 0b11 {
            0b01 => true,
            0b11 => false,
            // One frame, or frames of the same size.
            _ => return Some(()),
        };
        let (&frames, mut rest) = block[start..].split_first()?;
        let mut size = 0_i64;
        let mut total = 0_usize;
        // The last frame has no size: it takes the rest.
        for frame in 0..frames {
            if xiph {
                let len = rest.iter().position(|byte| *byte < 255)? + 1;
                let (bytes, tail) = rest.split_at(len);
                size = bytes.iter().copied().map(i64::from).sum();
                rest = tail;
            } else {
                let (value, len) = coded_number(rest)?;
                let value = i64::try_from(value).ok()?;
                // After the first one, the difference from the size before it.
                size = match frame {
                    0 => value,
                    _ => size + value - (1 << (7 * len - 1)) + 1,
                };
                rest = &rest[len..];
            }
            total = total.checked_add(usize::try_from(size).ok()?)?;
        }
        (total <= rest.len()).then_some(())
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
    use symphonia::core::{io::ReadOnlySource, probe::Hint};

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

    /// A box of an MP4.
    fn mp4_box(name: &[u8; 4], content: &[u8]) -> Vec<u8> {
        let length = content.len() as u32 + 8;
        [&length.to_be_bytes()[..], &name[..], content].concat()
    }

    fn mp4(media: &[u8]) -> Vec<u8> {
        let track = mp4_box(b"trak", &mp4_box(b"mdia", media));
        let kind = mp4_box(b"ftyp", b"M4A \0\0\0\0isom");
        [kind, mp4_box(b"moov", &track)].concat()
    }

    #[test]
    fn a_box_longer_than_its_file_is_refused_before_the_reader_takes_memory_for_it() {
        // One as its first length means that the real one follows in eight bytes.
        let mut handler = [&1_u32.to_be_bytes()[..], b"hdlr"].concat();
        handler.extend(i64::MAX.to_be_bytes());
        handler.extend([0; 32]);
        let file = mp4(&handler);
        for mime in ["audio/mp4", "audio/wav"] {
            assert_eq!(duration_ms(file.clone(), mime), None);
        }
        // The length also has to fit in the box around it, not only in the file.
        let mut inner = mp4_box(b"hdlr", &[0; 32]);
        inner[3] += 1;
        let file = [mp4(&inner), mp4_box(b"free", &[0; 32])].concat();
        assert!(check_mp4(&file, b"file").is_none());
    }

    #[test]
    fn a_table_with_more_entries_than_it_has_room_for_is_refused() {
        let file = |name: &[u8; 4], before: usize, entries: u32, room: usize| {
            let mut table = vec![0; before];
            table.extend(entries.to_be_bytes());
            table.resize(table.len() + room, 0);
            mp4(&mp4_box(b"minf", &mp4_box(b"stbl", &mp4_box(name, &table))))
        };
        for (name, before, entry) in [
            (b"stts", 4, 8),
            (b"stsc", 4, 12),
            (b"stco", 4, 4),
            (b"co64", 4, 8),
            (b"stsz", 8, 4),
        ] {
            let check = |entries, room| check_mp4(&file(name, before, entries, room), b"file");
            assert!(check(3, 3 * entry).is_some());
            assert!(check(4, 4 * entry - 1).is_none());
            assert!(check(u32::MAX, 3 * entry).is_none());
        }
    }

    /// An element of a WebM.
    fn element(id: u32, content: &[u8]) -> Vec<u8> {
        let id = id.to_be_bytes();
        let id = &id[id.iter().take_while(|byte| **byte == 0).count()..];
        let size = (1_u64 << 56) | content.len() as u64;
        [id, &size.to_be_bytes(), content].concat()
    }

    /// A recording with one block of Opus, whose index names its tags `entries` times.
    fn webm_file(entries: usize, block: &[u8]) -> Vec<u8> {
        let index = |position: usize| {
            let id = element(0x53ab, &0x1254_c367_u32.to_be_bytes());
            let place = element(0x53ac, &(position as u64).to_be_bytes());
            let entry = element(0x4dbb, &[id, place].concat());
            element(0x114d_9b74, &entry.repeat(entries))
        };
        let tag = [element(0x45a3, b"NAME"), element(0x4487, b"value")].concat();
        let tags = element(0x1254_c367, &element(0x7373, &element(0x67c8, &tag)));
        let info = element(0x1549_a966, &element(0x2a_d7b1, &[0x0f, 0x42, 0x40]));
        let track = [
            element(0xd7, &[1]),
            element(0x73c5, &[1]),
            element(0x86, b"A_OPUS"),
            element(0xe1, &element(0xb5, &48_000_f64.to_be_bytes())),
        ]
        .concat();
        let tracks = element(0x1654_ae6b, &element(0xae, &track));
        let cluster = [element(0xe7, &[0]), element(0xa3, block)].concat();
        // The tags follow the index, whose own length doesn't depend on the place.
        let parts = [
            index(index(0).len()),
            tags,
            info,
            tracks,
            element(0x1f43_b675, &cluster),
        ];
        [
            element(0x1a45_dfa3, &element(0x4282, b"webm")),
            element(0x1853_8067, &parts.concat()),
        ]
        .concat()
    }

    // The track, two bytes of time and the flags of a block, then an Opus packet of
    // 20 ms.
    const ONE_FRAME: [u8; 5] = [0x81, 0, 0, 0, 1 << 3];

    #[test]
    fn a_text_longer_than_any_memory_is_refused_before_the_reader_takes_it() {
        // The header has no known size, so the reader has nothing to compare the
        // size of the text in it with.
        let mut header = vec![0x1a, 0x45, 0xdf, 0xa3, 0xff, 0x42, 0x82, 0x01];
        header.extend([0xff; 7]);
        header.push(0);
        assert_eq!(header.len(), 16);
        for mime in ["audio/webm", "audio/wav"] {
            assert_eq!(duration_ms(header.clone(), mime), None);
        }
        // The reader also finds a header that isn't at the start.
        assert_eq!(
            duration_ms([vec![0; 100], header].concat(), "audio/webm"),
            None
        );
    }

    #[test]
    fn an_index_that_names_an_element_twice_is_refused() {
        assert_eq!(
            duration_ms(webm_file(1, &ONE_FRAME), "audio/webm"),
            Some(20)
        );
        for entries in [2, 100] {
            assert_eq!(
                duration_ms(webm_file(entries, &ONE_FRAME), "audio/webm"),
                None
            );
        }
    }

    #[test]
    fn frames_that_take_more_than_their_block_are_refused() {
        let measured = |flags: u8, frames: &[u8]| {
            let block = [&[0x81, 0, 0, flags][..], frames].concat();
            let file = webm_file(1, &block);
            let sound = webm::check(&file, 0).is_some();
            let duration = duration_ms(file, "audio/webm");
            assert!(sound || duration.is_none());
            duration
        };
        const PACKET: u8 = 1 << 3;
        // The number of sizes comes first; the last frame has none.
        const XIPH: u8 = 0b010;
        assert_eq!(measured(XIPH, &[1, 1, PACKET, PACKET]), Some(40));
        assert_eq!(measured(XIPH, &[1, 255, 255, 255, 0, PACKET]), None);
        const EBML: u8 = 0b110;
        // Two bytes, then one less, then the rest.
        let sizes = [2, 0x82, 0x80 | 62, PACKET, 0, PACKET, PACKET];
        assert_eq!(measured(EBML, &sizes), Some(60));
        let mut huge = vec![1, 0x01];
        huge.extend([0xff; 6]);
        huge.extend([0xfe, PACKET, PACKET]);
        assert_eq!(measured(EBML, &huge), None);
        // A size below zero.
        assert_eq!(measured(EBML, &[2, 0x81, 0x80, PACKET, PACKET]), None);
    }

    #[test]
    fn only_a_segment_and_a_cluster_may_leave_their_size_open() {
        let file = webm_file(1, &ONE_FRAME);
        let open_size = |id: &[u8]| {
            let mut file = file.clone();
            let at = file.windows(id.len()).rposition(|bytes| bytes == id);
            let size = at.unwrap() + id.len();
            file[size + 1..size + 8].fill(0xff);
            duration_ms(file, "audio/webm")
        };
        assert_eq!(open_size(&[0x18, 0x53, 0x80, 0x67]), Some(20));
        assert_eq!(open_size(&[0x1f, 0x43, 0xb6, 0x75]), Some(20));
        assert_eq!(open_size(&[0x16, 0x54, 0xae, 0x6b]), None);
        assert_eq!(open_size(&[0x42, 0x82]), None);
    }
}
