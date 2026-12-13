use crate::openai::common;
use cortexkit_role_media::{
    errors::{Refusal, RefusalClass, RefusalDetail},
    jobs::{JobOutput, VideoOutput},
    usage::{Measure, Measurement, MeasurementRole, Source, Unit},
};
use serde_json::json;

pub(crate) fn invalid_request(field: &str) -> Refusal {
    Refusal::new(
        "invalid_request".into(),
        "generation request has an unsupported field value".into(),
        RefusalDetail::new(RefusalClass::Permanent)
            .with_members([("field".into(), json!(field))].into()),
    )
}

pub(crate) fn billed(role: MeasurementRole, unit: Unit, quantity: u64) -> Measurement {
    Measurement::new(
        role,
        unit,
        quantity.to_string(),
        Measure::Billed,
        Source::RequestDerived,
    )
}

pub(crate) fn video_output(bytes: &[u8]) -> Option<JobOutput> {
    let (width, height, duration) = mp4_metadata(bytes)?;
    Some(JobOutput::Video(VideoOutput::new(
        common::inline_media("video/mp4", bytes)
            .with_width(width)
            .with_height(height)
            .with_duration_ms(duration),
    )))
}

// MP4 timing and dimensions come from the returned object rather than from
// requested settings, which need not match the encoded video.
pub(crate) fn mp4_metadata(bytes: &[u8]) -> Option<(u64, u64, u64)> {
    if mp4_box(bytes, b"ftyp")?.len() < 8 || mp4_box(bytes, b"mdat")?.is_empty() {
        return None;
    }
    let moov = mp4_box(bytes, b"moov")?;
    let header = mp4_box(moov, b"mvhd")?;
    let (scale, duration) = match *header.first()? {
        0 => (be32(header, 12)?, u64::from(be32(header, 16)?)),
        1 => (be32(header, 20)?, be64(header, 24)?),
        _ => return None,
    };
    let duration = duration.checked_mul(1000)?.checked_div(u64::from(scale))?;
    let mut tracks = moov;
    while let Some((kind, track, rest)) = next_box(tracks) {
        tracks = rest;
        if kind != b"trak" {
            continue;
        }
        let media = mp4_box(track, b"mdia")?;
        let handler = mp4_box(media, b"hdlr")?;
        if handler.get(8..12)? != b"vide" {
            continue;
        }
        let header = mp4_box(track, b"tkhd")?;
        let offset = match *header.first()? {
            0 => 76,
            1 => 88,
            _ => return None,
        };
        let width = u64::from(be32(header, offset)? >> 16);
        let height = u64::from(be32(header, offset + 4)? >> 16);
        return (width > 0 && height > 0 && duration > 0).then_some((width, height, duration));
    }
    None
}

fn be32(bytes: &[u8], offset: usize) -> Option<u32> {
    Some(u32::from_be_bytes(
        bytes.get(offset..offset.checked_add(4)?)?.try_into().ok()?,
    ))
}

fn be64(bytes: &[u8], offset: usize) -> Option<u64> {
    Some(u64::from_be_bytes(
        bytes.get(offset..offset.checked_add(8)?)?.try_into().ok()?,
    ))
}

fn next_box(bytes: &[u8]) -> Option<(&[u8], &[u8], &[u8])> {
    let short = be32(bytes, 0)?;
    let kind = bytes.get(4..8)?;
    let (length, header) = match short {
        0 => (bytes.len(), 8),
        1 => (usize::try_from(be64(bytes, 8)?).ok()?, 16),
        length => (usize::try_from(length).ok()?, 8),
    };
    if length < header {
        return None;
    }
    Some((kind, bytes.get(header..length)?, bytes.get(length..)?))
}

fn mp4_box<'a>(mut bytes: &'a [u8], wanted: &[u8]) -> Option<&'a [u8]> {
    while let Some((kind, contents, rest)) = next_box(bytes) {
        if kind == wanted {
            return Some(contents);
        }
        bytes = rest;
    }
    None
}

#[test]
fn mp4_box_reader_rejects_invalid_lengths() {
    assert!(next_box(&[0, 0, 0, 4, b'm', b'o', b'o', b'v']).is_none());
    assert!(next_box(&[
        0, 0, 0, 1, b'm', b'o', b'o', b'v', 255, 255, 255, 255, 255, 255, 255, 255
    ])
    .is_none());
}

#[cfg(test)]
pub(crate) fn fixture_mp4() -> Vec<u8> {
    fn pack(kind: &[u8; 4], bytes: &[u8]) -> Vec<u8> {
        [&((8 + bytes.len()) as u32).to_be_bytes()[..], kind, bytes].concat()
    }
    // The engine reads container metadata without decoding samples. Use settings
    // different from the requests so the tests distinguish metadata from usage.
    let mut movie = [0; 20];
    movie[12..16].copy_from_slice(&1000u32.to_be_bytes());
    movie[16..20].copy_from_slice(&2000u32.to_be_bytes());
    let mut track = [0; 84];
    track[76..80].copy_from_slice(&(32u32 << 16).to_be_bytes());
    track[80..84].copy_from_slice(&(16u32 << 16).to_be_bytes());
    let media = pack(b"mdia", &pack(b"hdlr", b"\0\0\0\0\0\0\0\0vide"));
    let track = pack(b"trak", &[pack(b"tkhd", &track), media].concat());
    [
        pack(b"ftyp", b"isom\0\0\0\0"),
        pack(b"moov", &[pack(b"mvhd", &movie), track].concat()),
        pack(b"mdat", &[0]),
    ]
    .concat()
}
