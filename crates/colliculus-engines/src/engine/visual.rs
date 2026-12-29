use super::common;
use cortexkit_role_media::{
    errors::{Refusal, RefusalClass, RefusalDetail},
    jobs::{JobOutput, VideoOutput},
    objects::MediaValue,
    usage::{Measure, Measurement, MeasurementRole, Source, Unit},
};
use imagesize::ImageType;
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

/// The image as inline media with the size from its own header. None if the bytes
/// aren't an image of the type the vendor named.
pub(crate) fn decoded_image(mime: &str, bytes: &[u8]) -> Option<MediaValue> {
    let (width, height) = image_dimensions(mime, bytes)?;
    Some(
        common::inline_media(mime, bytes)
            .with_width(width)
            .with_height(height),
    )
}

/// Read dimensions only after confirming the bytes match the stated image format.
pub fn image_dimensions(mime: &str, bytes: &[u8]) -> Option<(u64, u64)> {
    // The library only looks at the first bytes of a file to name its type, and
    // then reads the size from a fixed place, whatever stands there.
    let (expected, has_size) = match mime {
        "image/png" => (
            ImageType::Png,
            bytes.starts_with(b"\x89PNG\r\n\x1a\n\0\0\0\rIHDR"),
        ),
        "image/jpeg" => (ImageType::Jpeg, true),
        "image/webp" => (
            ImageType::Webp,
            match bytes.get(12..16)? {
                b"VP8X" => true,
                b"VP8L" => bytes.get(20) == Some(&0x2f),
                b"VP8 " => bytes.get(23..26)? == [0x9d, 0x01, 0x2a],
                _ => false,
            },
        ),
        _ => return None,
    };
    if !has_size || imagesize::image_type(bytes).ok()? != expected {
        return None;
    }
    let size = imagesize::blob_size(bytes).ok()?;
    (size.width > 0 && size.height > 0).then_some((size.width as u64, size.height as u64))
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

/// Takes the sound of an MP4 out of play. The box of each audio track becomes
/// free space, which players skip; no size or offset changes, so the rest of the
/// file stays valid as it is. None if the file can't be walked to its end.
pub(crate) fn mute_mp4(bytes: &mut [u8]) -> Option<()> {
    let mut tracks = Vec::new();
    for movie in boxes(bytes)? {
        if movie.kind != b"moov" {
            continue;
        }
        for track in boxes(movie.contents)? {
            if track.kind == b"trak"
                && mp4_box(mp4_box(track.contents, b"mdia")?, b"hdlr")?.get(8..12)? == b"soun"
            {
                tracks.push(movie.contents_at + track.at);
            }
        }
    }
    for at in tracks {
        // A box starts with its length in four bytes, then its type.
        bytes[at + 4..at + 8].copy_from_slice(b"free");
    }
    Some(())
}

struct Mp4Box<'a> {
    kind: &'a [u8],
    contents: &'a [u8],
    at: usize,
    contents_at: usize,
}

/// All boxes side by side in `bytes`. None if their lengths don't add up to it.
fn boxes(bytes: &[u8]) -> Option<Vec<Mp4Box<'_>>> {
    let mut found = Vec::new();
    let mut remaining = bytes;
    while !remaining.is_empty() {
        let (kind, contents, rest) = next_box(remaining)?;
        found.push(Mp4Box {
            kind,
            contents,
            at: bytes.len() - remaining.len(),
            contents_at: bytes.len() - rest.len() - contents.len(),
        });
        remaining = rest;
    }
    Some(found)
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
fn an_image_needs_the_type_it_was_named_and_a_size_from_its_own_header() {
    fn webp(kind: &[u8; 4], rest: &[u8]) -> Vec<u8> {
        [&b"RIFF\x20\0\0\0WEBP"[..], &kind[..], b"\x10\0\0\0", rest].concat()
    }
    let png = b"\x89PNG\r\n\x1a\n\0\0\0\rIHDR\0\0\0\x02\0\0\0\x01";
    // A progressive image, behind a segment to skip.
    let jpeg = b"\xff\xd8\xff\xe0\0\x04ab\xff\xc2\0\x0b\x08\0\x01\0\x02\x01\x01\x11\0";
    let extended = webp(b"VP8X", b"\0\0\0\0\x01\0\0\0\0\0");
    let lossless = webp(b"VP8L", b"\x2f\x01\0\0\0");
    let lossy = webp(b"VP8 ", b"\0\0\0\x9d\x01\x2a\x02\0\x01\0");
    let images = [
        ("image/png", png.to_vec()),
        ("image/jpeg", jpeg.to_vec()),
        ("image/webp", extended),
        ("image/webp", lossless),
        ("image/webp", lossy),
    ];
    for (mime, bytes) in &images {
        let media = decoded_image(mime, bytes).unwrap();
        assert_eq!((media.width, media.height), (Some(2), Some(1)), "{mime}");
        assert_eq!(media.mime, *mime);
        for other in ["image/png", "image/jpeg", "image/webp", "image/gif"] {
            assert_eq!(decoded_image(other, bytes).is_some(), other == *mime);
        }
        for length in [0, 11, 14] {
            assert!(decoded_image(mime, &bytes[..length]).is_none());
        }
    }
    let mut empty = png.to_vec();
    empty[19] = 0;
    assert!(decoded_image("image/png", &empty).is_none());
    let mut chunk = png.to_vec();
    chunk[12..16].copy_from_slice(b"tEXt");
    assert!(decoded_image("image/png", &chunk).is_none());
    assert!(decoded_image("image/webp", &webp(b"VP8L", &[0; 8])).is_none());
    assert!(decoded_image("image/webp", &webp(b"VP8 ", &[0; 12])).is_none());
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
