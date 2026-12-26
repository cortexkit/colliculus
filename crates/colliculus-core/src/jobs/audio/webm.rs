//! Checks the lengths in a WebM or Matroska file before the reader does: the reader
//! takes as much memory as an element says it has, and compares that with the
//! element around it only if the size of that one is known.
//! The format: https://www.rfc-editor.org/rfc/rfc8794 and
//! https://www.rfc-editor.org/rfc/rfc9559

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
const CODEC_ID: u32 = 0x86;
const CODEC_PRIVATE: u32 = 0x63a2;
const CUES: u32 = 0x1c53_bb6b;
const CUE_POINT: u32 = 0xbb;
const CUE_TRACK_POSITIONS: u32 = 0xb7;
const TAGS: u32 = 0x1254_c367;
const TAG: u32 = 0x7373;
const SIMPLE_TAG: u32 = 0x67c8;

/// Real files need about six levels.
const DEPTH_MAX: usize = 16;
/// The reader makes objects of all tags, tracks and places in the index, and each
/// can be many times as large as the few bytes that name it. An index has two for
/// each of its places, so this is enough for a day with a place for each second.
const ENTRIES_MAX: usize = 200_000;
/// The longest id and the longest size.
const HEADER_MAX: usize = 12;

struct Element {
    id: u32,
    /// Where its data begins and ends in the file. The end can be unknown, or
    /// behind the end of what is around it.
    data: usize,
    end: Option<usize>,
}

/// What the reader may see of a file.
pub struct Sound {
    /// The end of the last element that is there completely.
    pub end: usize,
    /// Whether nothing was cut off after it.
    pub whole: bool,
}

/// Checks the file, and leaves out what the reader can't use at its end.
pub fn check(file: &[u8]) -> Option<Sound> {
    let mut segment = None;
    let mut listed: Vec<(u32, usize)> = Vec::new();
    let sound = walk(file, 0, file.len(), |element| {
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
    let file = &file[..sound.end];
    for (id, position) in listed {
        let at = segment?.checked_add(position)?;
        let target = element(file, at, file.len())?;
        let end = target.end.filter(|end| *end <= file.len())?;
        if target.id != id {
            return None;
        }
        walk(file, at, end, |_| Some(()))?;
    }
    Some(sound)
}

/// Goes through the elements from `at` to `end`, and through the content of
/// those that the reader opens.
fn walk(
    file: &[u8],
    mut at: usize,
    end: usize,
    mut visit: impl FnMut(&Element) -> Option<()>,
) -> Option<Sound> {
    let mut open = vec![end];
    let mut whole = true;
    let mut entries = 0;
    while let Some(&limit) = open.last() {
        if at == limit {
            open.pop();
            continue;
        }
        // No element begins with a zero. Storage and download tools fill up a
        // file with them.
        if file[at] == 0 && file[at..].iter().all(|byte| *byte == 0) {
            whole &= open.len() == 1;
            return Some(Sound { end: at, whole });
        }
        // Only what ends with the file can have been cut off.
        let is_last = open.len() == 1 && limit == file.len();
        let cut = Sound {
            end: at,
            whole: false,
        };
        let Some(element) = element(file, at, limit) else {
            return (is_last && limit - at < HEADER_MAX).then_some(cut);
        };
        let end = match element.end {
            Some(end) if end <= limit => Some(end),
            Some(_) if is_last && matches!(element.id, SIMPLE_BLOCK | BLOCK_GROUP) => {
                return Some(cut);
            }
            // The content is then limited by what is around it.
            Some(_) if is_last && matches!(element.id, SEGMENT | CLUSTER) => {
                whole = false;
                None
            }
            // A recording that is written as it is made can't know these two
            // sizes.
            None if matches!(element.id, SEGMENT | CLUSTER) => None,
            _ => return None,
        };
        visit(&element)?;
        at = element.data;
        let Some(end) = end else {
            continue;
        };
        let data = &file[at..end];
        match element.id {
            SEGMENT | CLUSTER => open.push(end),
            EBML | BLOCK_GROUP | SEEK_HEAD | SEEK | INFO | TRACKS | TRACK_ENTRY | AUDIO | CUES
            | CUE_POINT | CUE_TRACK_POSITIONS | TAGS | TAG | SIMPLE_TAG => {
                // The reader takes a size of zero for an unknown one, and reads
                // on after the end.
                if data.is_empty() {
                    return None;
                }
                if element.id == TRACK_ENTRY {
                    check_track(file, &element)?;
                }
                // The reader keeps only one block at a time.
                if element.id != BLOCK_GROUP {
                    entries += 1;
                }
                open.push(end);
            }
            SIMPLE_BLOCK | BLOCK => {
                check_block(data)?;
                at = end;
            }
            _ => at = end,
        }
        if open.len() > DEPTH_MAX || entries > ENTRIES_MAX {
            return None;
        }
    }
    Some(Sound { end: at, whole })
}

/// The element at `at`, whose header has to end by `limit`.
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
    let end = if size == max(size_len) {
        None
    } else {
        Some(data.checked_add(usize::try_from(size).ok()?)?)
    };
    Some(Element { id, data, end })
}

/// Calls `visit` with the id and the content of everything directly in `element`.
fn members<'a>(
    file: &'a [u8],
    element: &Element,
    mut visit: impl FnMut(u32, &'a [u8]) -> Option<()>,
) -> Option<()> {
    let (mut at, end) = (element.data, element.end?);
    while at < end {
        let member = self::element(file, at, end)?;
        at = member.end.filter(|at| *at <= end)?;
        visit(member.id, &file[member.data..at])?;
    }
    Some(())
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
    members(file, entry, |member, value| {
        match member {
            SEEK_ID => id = Some(number(value)?),
            SEEK_POSITION => position = Some(number(value)?),
            _ => {}
        }
        Some(())
    })?;
    // The reader uses the last four bytes of a longer id.
    Some((id? as u32, usize::try_from(position?).ok()?))
}

/// Checks the lengths in the data that a track holds for its codec.
fn check_track(file: &[u8], track: &Element) -> Option<()> {
    let mut is_vorbis = false;
    let mut private = None;
    members(file, track, |member, value| {
        match member {
            CODEC_ID => is_vorbis |= value.starts_with(b"A_VORBIS"),
            CODEC_PRIVATE => private = Some(value),
            _ => {}
        }
        Some(())
    })?;
    let Some(private) = private else {
        return Some(());
    };
    if is_vorbis {
        return check_laced(private);
    }
    if private.starts_with(b"fLaC") {
        let block = private.get(4..8)?;
        // The reader never stops looking for the stream info, which has the
        // number 0, if it doesn't come first.
        if block[0] & 0x7f != 0 || number(&block[1..])? > private.len() as u64 {
            return None;
        }
    }
    Some(())
}

/// Checks the sizes in front of several pieces of data. There is one less than
/// pieces, because the last one takes the rest. Each size is the sum of its
/// bytes, and goes on after a byte of 255.
fn check_laced(data: &[u8]) -> Option<()> {
    let (&sizes, mut rest) = data.split_first()?;
    let mut total = 0_usize;
    for _ in 0..sizes {
        let len = rest.iter().position(|byte| *byte < 255)? + 1;
        total += rest[..len].iter().copied().map(usize::from).sum::<usize>();
        rest = &rest[len..];
    }
    (total <= rest.len()).then_some(())
}

/// Checks the sizes of the frames in a block that has several.
fn check_block(block: &[u8]) -> Option<()> {
    // The track, a time of two bytes and the flags come first.
    let start = coded_len(block)? + 3;
    let flags = *block.get(start - 1)?;
    let laced = &block[start..];
    match (flags >> 1) & 0b11 {
        0b01 => return check_laced(laced),
        0b11 => {}
        // One frame, or frames of the same size.
        _ => return Some(()),
    }
    let (&frames, mut rest) = laced.split_first()?;
    let mut size = 0_i64;
    let mut total = 0_usize;
    // The last frame has no size: it takes the rest.
    for frame in 0..frames {
        let (value, len) = coded_number(rest)?;
        let value = i64::try_from(value).ok()?;
        // After the first one, the difference from the size before it.
        size = match frame {
            0 => value,
            _ => size + value - (1 << (7 * len - 1)) + 1,
        };
        rest = &rest[len..];
        total = total.checked_add(usize::try_from(size).ok()?)?;
    }
    (total <= rest.len()).then_some(())
}
