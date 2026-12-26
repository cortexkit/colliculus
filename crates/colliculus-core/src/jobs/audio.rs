use std::{
    collections::BTreeSet,
    io::{Cursor, ErrorKind, Read},
    sync::Arc,
};

use symphonia::core::{
    checksum::Crc32,
    codecs::{CodecParameters, DecoderOptions, CODEC_TYPE_OPUS},
    errors::{Error, Result as ReaderResult},
    formats::{FormatOptions, FormatReader},
    io::{
        MediaSource, MediaSourceStream, MediaSourceStreamOptions, Monitor, ReadBytes,
        ReadOnlySource,
    },
    probe::Instantiate,
    units::TimeBase,
};

mod mp4;
mod riff;
mod webm;

const NANOS: u32 = 1_000_000_000;

/// How long the recording is, read from its own bytes. None if they can't be
/// measured, whatever the caller says about them.
///
/// In WAV and AIFF, the sound that is really there counts. In the other formats, a
/// total that the file states is believed. Without one, the length of an MP3 or a
/// plain AAC file is estimated from its size and that of some of its packets. All
/// others are read to the end, and decoded only where a packet doesn't say how long
/// it is.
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
    // can't be measured.
    //
    // A request for more memory than the machine has would end the whole process
    // instead, which can't be caught, and the readers take as much at once as a
    // length in the file says. So `file_duration` compares these lengths with the
    // file, or hides them from the reader. Only the codec's own description in an
    // MP4 isn't checked: it can ask for up to 256 MiB. A file full of tiny entries
    // can still make the reader's lists several times as large as the file.
    std::panic::catch_unwind(|| file_duration(bytes))
        .ok()
        .flatten()
}

type Open = fn(MediaSourceStream, &FormatOptions) -> ReaderResult<Box<dyn FormatReader>>;

fn file_duration(bytes: Vec<u8>) -> Option<u64> {
    // The library doesn't know the two names of a WAV with more than 4 GiB.
    if bytes.starts_with(b"RF64") || bytes.starts_with(b"BW64") {
        return riff::wav_duration(&bytes);
    }
    let shared = Shared(Arc::new(bytes));
    let (open, start) = find_container(shared.clone())?;
    let mut file = Arc::into_inner(shared.0)?;
    let read = |source: Box<dyn MediaSource>| open(stream(source), &FormatOptions::default()).ok();

    if file[start..].starts_with(b"ftyp") {
        // The reader goes back to the first byte of the file, so its first box has
        // to begin there: four bytes of length, then this name.
        if start != 4 {
            return None;
        }
        mp4::prepare(&mut file)?;
        return container_duration(read(Box::new(Cursor::new(file)))?);
    }
    file.drain(..start);
    if file.starts_with(b"RIFF") {
        riff::wav_duration(&file)
    } else if file.starts_with(b"FORM") {
        riff::aiff_duration(&file)
    } else if file.starts_with(b"fLaC") {
        container_duration(read(flac_source(file)?)?)
    } else if file.starts_with(b"OggS") {
        let parts = prepare_ogg(&mut file)?;
        ogg_duration(read(Box::new(Cursor::new(file)))?, parts)
    } else if file.starts_with(&webm::MARKER) {
        let sound = webm::check(&file)?;
        file.truncate(sound.end);
        let format = read(Box::new(Cursor::new(file)))?;
        // The total of a file that was cut off counts what is missing, too.
        if sound.whole {
            container_duration(format)
        } else {
            packets_duration(format)
        }
    } else {
        container_duration(read(Box::new(Cursor::new(file)))?)
    }
}

/// The bytes of a file. The search for the container keeps its source, so it can't
/// just borrow them.
#[derive(Clone)]
struct Shared(Arc<Vec<u8>>);

impl AsRef<[u8]> for Shared {
    fn as_ref(&self) -> &[u8] {
        &self.0
    }
}

fn stream(source: Box<dyn MediaSource>) -> MediaSourceStream {
    // A reader that finds a damaged Ogg page goes back to its beginning. The longest
    // one takes almost 64 KiB, and 32 KiB of the buffer don't count for this.
    let buffer_len = 128 * 1024;
    MediaSourceStream::new(source, MediaSourceStreamOptions { buffer_len })
}

/// The reader for the file, and where the marker is that it goes by. The library
/// takes the first container whose marker it finds, whatever type is declared and
/// even if other bytes come before it. Finding the marker with the library's own
/// search means that the reader prepared for is the one that runs.
fn find_container(file: Shared) -> Option<(Open, usize)> {
    let mut stream = stream(Box::new(Cursor::new(file)));
    loop {
        match symphonia::default::get_probe().next(&mut stream).ok()? {
            Instantiate::Format(open) => {
                return Some((open, usize::try_from(stream.pos()).ok()?));
            }
            // Texts and pictures in front of the recording. Their size is at the end
            // of a short header, with seven bits in each byte:
            // https://id3.org/id3v2.4.0-structure
            Instantiate::Metadata(_) => {
                let mut header = [0; 10];
                ReadBytes::read_buf_exact(&mut stream, &mut header).ok()?;
                let size = header[6..]
                    .iter()
                    .fold(0, |size, byte| (size << 7) | u64::from(byte & 0x7f));
                stream.ignore_bytes(size).ok()?;
            }
        }
    }
}

fn container_duration(format: Box<dyn FormatReader>) -> Option<u64> {
    let (_, params) = sound_track(&*format)?;
    // A recording that was written as it was made has no count, or one whose bits
    // are all zeros or all ones.
    match params.n_frames {
        None | Some(0 | u64::MAX) => packets_duration(format),
        Some(ticks) => milliseconds(ticks, clock(&params)?),
    }
}

fn packets_duration(mut format: Box<dyn FormatReader>) -> Option<u64> {
    let (nanos, false) = packets_length(&mut *format, false)? else {
        return None;
    };
    (nanos > 0).then_some(nanos / 1_000_000)
}

/// What the reader needs of a FLAC: the first block, which describes the sound, and
/// the sound. The blocks between them are texts, pictures and an index, full of
/// lengths that the reader doesn't compare with anything.
/// https://www.rfc-editor.org/rfc/rfc9639#section-8
fn flac_source(file: Vec<u8>) -> Option<Box<dyn MediaSource>> {
    let mut at = 4;
    let mut description: Option<[u8; 34]> = None;
    loop {
        let header = file.get(at..at + 4)?;
        let (is_last, kind) = (header[0] & 0x80 != 0, header[0] & 0x7f);
        let end = at + 4 + usize::try_from(number(&header[1..])?).ok()?;
        let block = file.get(at + 4..end)?;
        if kind == 0 {
            description = Some(block.try_into().ok()?);
        }
        at = end;
        if is_last {
            break;
        }
    }
    // The marker, then the header of a last block of that kind and size.
    let start = [&b"fLaC\x80\0\0\x22"[..], &description?].concat();
    let mut sound = Cursor::new(file);
    sound.set_position(at as u64);
    let source = Cursor::new(start).chain(sound);
    Some(Box::new(ReadOnlySource::new(source)))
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

/// Empties the packets of an Ogg file that hold texts and pictures: the reader takes
/// as much memory as a length in them says. It never sees any others, because this
/// goes from page to page exactly as the reader does.
///
/// Also counts the recordings that follow each other in the file. Each one begins
/// with the first pages of all its streams:
/// https://www.rfc-editor.org/rfc/rfc3533#section-6
fn prepare_ogg(file: &mut [u8]) -> Option<usize> {
    const HEADER: usize = 27;
    // The search goes on inside a damaged page, so many of them within each other
    // would be read again and again.
    const DAMAGED_MAX: usize = 1_000;
    let mut parts = 0;
    let mut starting = false;
    let mut damaged = 0;
    let mut flac = BTreeSet::new();
    let mut at = 0;
    while let Some(marker) = file[at..].windows(4).position(|bytes| bytes == b"OggS") {
        at += marker;
        let Some(header) = file.get(at..at + HEADER) else {
            break;
        };
        let (version, flags) = (header[4], header[5]);
        let serial = [header[14], header[15], header[16], header[17]];
        let starts_stream = flags & 0b10 != 0;
        if starts_stream && !starting {
            parts += 1;
        }
        starting = starts_stream;
        if version != 0 || flags > 0b111 {
            at += HEADER;
            continue;
        }
        let body = HEADER + usize::from(header[26]);
        let Some(sizes) = file.get(at + HEADER..at + body) else {
            break;
        };
        let end = body + sizes.iter().copied().map(usize::from).sum::<usize>();
        let Some(page) = file.get_mut(at..at + end) else {
            break;
        };
        if page[22..26] != ogg_checksum(page).to_le_bytes() {
            damaged += 1;
            if damaged > DAMAGED_MAX {
                return None;
            }
            at += 4;
            continue;
        }
        if starts_stream && page[body..].starts_with(b"\x7fFLAC") {
            flac.insert(serial);
        }
        // A packet ends with the first size that isn't 255. The last one can go on in
        // the next page, but only after a multiple of 255 bytes, so its beginning is
        // always here. The first one can be the rest of a packet.
        let mut begins = flags & 1 == 0;
        let mut emptied = false;
        let (head, data) = page.split_at_mut(body);
        let sizes = &head[HEADER..];
        let (mut start, mut stop) = (0, 0);
        for (index, size) in sizes.iter().enumerate() {
            stop += usize::from(*size);
            if *size < 255 || index + 1 == sizes.len() {
                if begins {
                    emptied |= empty_texts(&mut data[start..stop], flac.contains(&serial));
                }
                begins = true;
                start = stop;
            }
        }
        if emptied {
            let checksum = ogg_checksum(page);
            page[22..26].copy_from_slice(&checksum.to_le_bytes());
        }
        at += end;
    }
    Some(parts)
}

/// The checksum of an Ogg page, which counts its own place as zeros.
fn ogg_checksum(page: &[u8]) -> u32 {
    let mut checksum = Crc32::new(0);
    checksum.process_buf_bytes(&page[..22]);
    checksum.process_buf_bytes(&[0; 4]);
    checksum.process_buf_bytes(&page[26..]);
    checksum.crc()
}

/// Empties a packet if it is one with texts or pictures, and says whether it was.
fn empty_texts(packet: &mut [u8], is_flac: bool) -> bool {
    let name = if packet.starts_with(b"OpusTags") {
        8
    } else if packet.starts_with(b"\x03vorbis") {
        7
    } else {
        // In FLAC, the first byte is the kind of the block. One is padding.
        let holds_texts = is_flac
            && packet
                .first()
                .is_some_and(|kind| matches!(kind & 0x7f, 4 | 6));
        if holds_texts {
            packet[0] = 1;
        }
        return holds_texts;
    };
    // Next are the length of the encoder's name and the number of texts. If both are
    // zero, the reader asks for nothing more.
    let end = packet.len().min(name + 8);
    packet[name..end].fill(0);
    true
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
///
/// Each step uses up some of the file. A packet without data wouldn't, and a few
/// bytes can say that there are billions of them.
fn packets_length(format: &mut dyn FormatReader, is_ogg: bool) -> Option<(u64, bool)> {
    let (track_id, params) = sound_track(format)?;
    let clock = clock(&params)?;
    let mut decoder = None;
    let mut total = 0_u64;
    loop {
        let packet = match format.next_packet() {
            // The Ogg reader makes no packet without reading at least a byte for it.
            Ok(packet) if packet.buf().is_empty() && !is_ogg => return None,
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

/// A big-endian number of up to eight bytes.
fn number(bytes: &[u8]) -> Option<u64> {
    (bytes.len() <= 8).then(|| {
        bytes
            .iter()
            .fold(0, |number, byte| (number << 8) | u64::from(*byte))
    })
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
    use symphonia::core::{meta::MetadataOptions, probe::Hint};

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
        let mut file = [mp4(&inner), mp4_box(b"free", &[0; 32])].concat();
        assert!(mp4::prepare(&mut file).is_none());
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
            let check = |entries, room| mp4::prepare(&mut file(name, before, entries, room));
            assert!(check(3, 3 * entry).is_some());
            assert!(check(4, 4 * entry - 1).is_none());
            assert!(check(u32::MAX, 3 * entry).is_none());
        }
    }

    #[test]
    fn a_sample_larger_than_its_file_is_refused() {
        type File = fn(u32) -> Vec<u8>;
        fn numbers(numbers: &[u32]) -> Vec<u8> {
            numbers.iter().flat_map(|n| n.to_be_bytes()).collect()
        }
        fn part(name: &[u8; 4], content: &[u32]) -> Vec<u8> {
            mp4_box(
                b"moof",
                &mp4_box(b"traf", &mp4_box(name, &numbers(content))),
            )
        }
        let files: [File; 5] = [
            |size| {
                let table = mp4_box(b"stsz", &numbers(&[0, size, 1]));
                mp4(&mp4_box(b"minf", &mp4_box(b"stbl", &table)))
            },
            |size| {
                let defaults = mp4_box(b"trex", &numbers(&[0, 1, 1, 1024, size, 0]));
                mp4_box(b"moov", &mp4_box(b"mvex", &defaults))
            },
            // With a length of its own in front of the size.
            |size| part(b"tfhd", &[0x18, 1, 1024, size]),
            |size| part(b"trun", &[0x300, 2, 1024, 1, 1024, size]),
            // The number of samples, which take at least a byte each.
            |samples| part(b"trun", &[0, samples]),
        ];
        for file in files {
            assert!(mp4::prepare(&mut file(1)).is_some());
            assert!(mp4::prepare(&mut file(1_000)).is_none());
            assert!(mp4::prepare(&mut file(u32::MAX)).is_none());
        }
        // Each run has fewer samples than the file has bytes, but not all together.
        assert!(mp4::prepare(&mut part(b"trun", &[0, 20])).is_some());
        assert!(mp4::prepare(&mut part(b"trun", &[0, 20]).repeat(100)).is_some());
        assert!(mp4::prepare(&mut part(b"trun", &[0, 40]).repeat(100)).is_none());
    }

    #[test]
    fn the_reader_never_sees_the_texts_and_pictures_of_an_mp4() {
        // The name of a picture, with a length that the box doesn't have.
        let texts = mp4_box(b"udta", &[0xff; 40]);
        let mut file = [
            mp4_box(b"moov", &texts),
            mp4_box(b"meta", &[0xff; 40]),
            mp4_box(b"mdat", b"udta"),
        ]
        .concat();
        let length = file.len();
        assert!(mp4::prepare(&mut file).is_some());
        assert_eq!(file.len(), length);
        assert_eq!(file[12..16], *b"free");
        assert_eq!(file[8 + 48 + 4..8 + 48 + 8], *b"free");
        assert!(file.ends_with(b"mdatudta"));
    }

    /// A page of an Ogg with whole packets of less than 255 bytes.
    fn ogg_page(flags: u8, sequence: u32, packets: &[&[u8]]) -> Vec<u8> {
        let mut page = b"OggS\0".to_vec();
        page.push(flags);
        // The position in the sound, the number of the stream, then the page's own.
        page.extend([0; 8]);
        page.extend(7_u32.to_le_bytes());
        page.extend(sequence.to_le_bytes());
        page.extend([0; 4]);
        page.push(packets.len() as u8);
        page.extend(packets.iter().map(|packet| packet.len() as u8));
        page.extend(packets.concat());
        let checksum = ogg_checksum(&page);
        page[22..26].copy_from_slice(&checksum.to_le_bytes());
        page
    }

    const FIRST: u8 = 0b010;
    const LAST: u8 = 0b100;

    #[test]
    fn a_text_in_an_ogg_file_that_claims_more_than_the_file_is_never_read() {
        let mut head = b"OpusHead\x01\x01".to_vec();
        head.extend([0; 9]);
        // No name of a program, then one text that would take 4 GiB.
        let mut texts = b"OpusTags".to_vec();
        texts.extend([0, 0, 0, 0, 1, 0, 0, 0, 0xff, 0xff, 0xff, 0xff]);
        // An Opus packet of 20 ms.
        let packet: &[u8] = &[1 << 3, 0];
        let file = [
            ogg_page(FIRST, 0, &[&head]),
            ogg_page(0, 1, &[&texts]),
            ogg_page(LAST, 2, &[packet, packet]),
        ]
        .concat();
        assert_eq!(duration_ms(file, "audio/ogg"), Some(40));
    }

    #[test]
    fn only_the_texts_and_pictures_of_an_ogg_file_are_emptied() {
        // In FLAC, a packet with texts or a picture begins with the kind of block.
        let packets: [&[u8]; 4] = [b"\x84text", b"\x06picture", b"\xff\xf8sound", b"\x03x"];
        let sound = ogg_page(0, 1, &packets);
        let mut flac = [ogg_page(FIRST, 0, &[b"\x7fFLAC"]), sound.clone()].concat();
        assert_eq!(prepare_ogg(&mut flac), Some(1));
        let emptied: [&[u8]; 4] = [b"\x01text", b"\x01picture", packets[2], packets[3]];
        assert!(flac.ends_with(&ogg_page(0, 1, &emptied)));

        // Another codec can begin its sound with the same bytes.
        let mut opus = [ogg_page(FIRST, 0, &[b"OpusHead"]), sound].concat();
        let before = opus.clone();
        assert_eq!(prepare_ogg(&mut opus), Some(1));
        assert_eq!(opus, before);

        let texts = b"\x03vorbis\xff\xff\xff\xff\xff\xff\xff\xffmore";
        let mut vorbis = ogg_page(0, 1, &[texts]);
        assert_eq!(prepare_ogg(&mut vorbis), Some(0));
        let emptied = b"\x03vorbis\0\0\0\0\0\0\0\0more";
        assert_eq!(vorbis, ogg_page(0, 1, &[emptied]));
    }

    #[test]
    fn an_ogg_file_of_damaged_pages_is_given_up() {
        let mut page = ogg_page(0, 1, &[]);
        page[22] ^= 1;
        assert_eq!(prepare_ogg(&mut page.repeat(1_000)), Some(0));
        assert_eq!(prepare_ogg(&mut page.repeat(1_001)), None);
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
            let sound = webm::check(&file).is_some();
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
    fn the_sizes_in_the_data_of_a_codec_have_to_fit_in_it() {
        let accepted = |codec: &[u8], private: &[u8]| {
            let track = [element(0x86, codec), element(0x63a2, private)].concat();
            let tracks = element(0x1654_ae6b, &element(0xae, &track));
            webm::check(&element(0x1853_8067, &tracks)).is_some()
        };
        // The number of sizes, the sizes, then the data. The last one has no size.
        assert!(accepted(b"A_VORBIS", &[2, 1, 2, 0, 0, 0, 0]));
        assert!(!accepted(b"A_VORBIS", &[2, 1, 3, 0, 0, 0]));
        let endless = [vec![1], vec![255; 1_000], vec![0; 200]].concat();
        assert!(!accepted(b"A_VORBIS", &endless));
        assert!(!accepted(b"A_VORBIS\0", &endless));
        assert!(accepted(b"A_OPUS", &endless));
        assert!(accepted(b"A_FLAC", b"fLaC\x80\0\0\x02ab"));
        assert!(!accepted(b"A_FLAC", b"fLaC\x80\xff\0\x02ab"));
    }

    #[test]
    fn a_webm_with_more_entries_than_any_recording_needs_is_refused() {
        let accepted = |tags: usize| {
            let tag = element(0x7373, &element(0x63c0, &[0]));
            let tags = element(0x1254_c367, &tag.repeat(tags));
            webm::check(&element(0x1853_8067, &tags)).is_some()
        };
        assert!(accepted(199_999));
        assert!(!accepted(200_000));
    }

    #[test]
    fn zeros_after_the_end_of_a_webm_are_padding() {
        let file = webm_file(1, &ONE_FRAME);
        for zeros in [1, 100] {
            let padded = [file.clone(), vec![0; zeros]].concat();
            assert_eq!(duration_ms(padded, "audio/webm"), Some(20));
        }
        // Something else follows them.
        let after = [vec![0; 100], vec![1; 20]].concat();
        assert_eq!(duration_ms([file, after].concat(), "audio/webm"), None);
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
