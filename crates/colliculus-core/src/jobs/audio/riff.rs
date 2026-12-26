//! WAV and AIFF files. Both are a row of chunks with a name and a length each. Two of
//! them count here: the format, and the sound. All others are skipped, so nothing in
//! them can do harm.

use super::{container_duration, milliseconds, sample_clock, stream};
use std::io::Cursor;
use symphonia::{
    core::formats::{FormatOptions, FormatReader},
    default::formats::{AiffReader, WavReader},
};

/// Every real format chunk is much shorter.
const FORMAT_MAX: usize = 1024;

/// The length of a WAV, also of one that can be larger than 4 GiB:
/// https://www.itu.int/rec/R-REC-BS.2088
pub fn wav_duration(file: &[u8]) -> Option<u64> {
    if file.get(8..12)? != b"WAVE" {
        return None;
    }
    let mut chunks = Chunks {
        rest: &file[12..],
        number: u32::from_le_bytes,
    };
    let mut format = None;
    let mut large = u64::MAX;
    let sound = loop {
        let chunk = chunks.next()?;
        match &chunk.name {
            b"fmt " => format = Some(chunk.content()?),
            // The real length of the sound, if it takes more than 32 bits.
            b"ds64" => {
                large = u64::from_le_bytes(chunk.content()?.get(8..16)?.try_into().ok()?);
            }
            b"data" if chunk.length == u32::MAX => break chunk.sound(large),
            b"data" => break chunk.sound(chunk.length.into()),
            _ => {}
        }
    };

    let format = format?;
    let short = |at: usize| Some(u16::from_le_bytes(format.get(at..at + 2)?.try_into().ok()?));
    let long = |at: usize| Some(u32::from_le_bytes(format.get(at..at + 4)?.try_into().ok()?));
    let codec = match short(0)? {
        // The codec is the first part of a longer id.
        0xfffe => short(24)?,
        codec => codec,
    };
    // PCM, float, A-law and mu-law: every moment takes the same number of bytes.
    if matches!(codec, 1 | 3 | 6 | 7) {
        let (rate, bytes_per_second, frame) = (long(4)?, long(8)?, short(12)?);
        if bytes_per_second == 0 {
            return None;
        }
        // The bytes per second are the product of the other two. Some programs write
        // a wrong one, which players don't notice, so the length is worked out from
        // the two that they use.
        let frames = (sound.len() as u64)
            .checked_div(frame.into())
            .filter(|frames| *frames > 0)?;
        return milliseconds(frames, sample_clock(rate));
    }
    // The reader knows how much sound is in a block of the other codecs. It gets a
    // file that ends where the sound begins, and only counts what the header says.
    let start = [
        &b"RIFF\xff\xff\xff\xffWAVEfmt "[..],
        &length(format)?.to_le_bytes(),
        format,
        b"data",
        &u32::try_from(sound.len()).ok()?.to_le_bytes(),
    ]
    .concat();
    let reader = WavReader::try_new(
        stream(Box::new(Cursor::new(start))),
        &FormatOptions::default(),
    );
    container_duration(Box::new(reader.ok()?))
}

/// The two chunks of an AIFF can be in any order. The reader gets a file with only
/// them, which ends where the sound begins. It is still needed for the rate, a
/// floating-point number of 80 bits.
pub fn aiff_duration(file: &[u8]) -> Option<u64> {
    let kind = file.get(8..12)?;
    let mut chunks = Chunks {
        rest: &file[12..],
        number: u32::from_be_bytes,
    };
    let (mut format, mut sound) = (None, None);
    while format.is_none() || sound.is_none() {
        let chunk = chunks.next()?;
        match &chunk.name {
            b"COMM" => format = Some(chunk.content()?),
            b"SSND" => sound = Some(chunk.sound(chunk.length.into())),
            _ => {}
        }
    }
    let format = format?;
    // Two numbers come first, which the reader would count as sound.
    let (numbers, sound) = sound?.split_at_checked(8)?;
    let start = [
        &b"FORM\xff\xff\xff\xff"[..],
        kind,
        b"COMM",
        &length(format)?.to_be_bytes(),
        format,
        b"SSND",
        &u32::try_from(sound.len()).ok()?.to_be_bytes(),
        numbers,
    ]
    .concat();
    let reader = AiffReader::try_new(
        stream(Box::new(Cursor::new(start))),
        &FormatOptions::default(),
    );
    container_duration(Box::new(reader.ok()?))
}

fn length(format: &[u8]) -> Option<u32> {
    (format.len() <= FORMAT_MAX).then_some(format.len() as u32)
}

struct Chunks<'a> {
    rest: &'a [u8],
    number: fn([u8; 4]) -> u32,
}

struct Chunk<'a> {
    name: [u8; 4],
    length: u32,
    /// All that follows its header, also behind its own end.
    after: &'a [u8],
    number: fn([u8; 4]) -> u32,
}

impl<'a> Iterator for Chunks<'a> {
    type Item = Chunk<'a>;

    fn next(&mut self) -> Option<Self::Item> {
        let (name, rest) = self.rest.split_first_chunk()?;
        let (length, after) = rest.split_first_chunk()?;
        let length = (self.number)(*length);
        // An odd length is followed by one more byte.
        let next = usize::try_from(length)
            .ok()?
            .checked_add(length as usize % 2)?;
        self.rest = after.get(next..).unwrap_or_default();
        Some(Chunk {
            name: *name,
            length,
            after,
            number: self.number,
        })
    }
}

impl<'a> Chunk<'a> {
    fn content(&self) -> Option<&'a [u8]> {
        self.after.get(..self.length as usize)
    }

    /// The sound of the chunk that holds it, which should have this length. A program
    /// that writes into a pipe can't go back to fill in the length, and leaves a zero
    /// or the largest number there. One that was stopped wrote less than it says.
    fn sound(&self, length: u64) -> &'a [u8] {
        if length == 0 && !self.is_followed_by_chunks() {
            return self.after;
        }
        let length = usize::try_from(length).unwrap_or(usize::MAX);
        &self.after[..length.min(self.after.len())]
    }

    /// Whether nothing but chunks follows, which means that a length of zero is true.
    fn is_followed_by_chunks(&self) -> bool {
        let mut chunks = Chunks {
            rest: self.after,
            number: self.number,
        };
        while !chunks.rest.is_empty() {
            let is_chunk = chunks.next().is_some_and(|chunk| {
                chunk.name.iter().all(|byte| matches!(byte, b' '..=b'~'))
                    && chunk.content().is_some()
            });
            if !is_chunk {
                return false;
            }
        }
        true
    }
}

#[cfg(test)]
mod tests {
    use crate::jobs::audio::duration_ms;

    /// 100 ms of the sound that `format` describes.
    const SOUND: [u8; 1_600] = [0; 1_600];

    /// A codec with one channel, 8,000 times two bytes per second.
    fn format(codec: u16, bytes_per_second: u32) -> Vec<u8> {
        [
            &codec.to_le_bytes()[..],
            &1_u16.to_le_bytes(),
            &8_000_u32.to_le_bytes(),
            &bytes_per_second.to_le_bytes(),
            &2_u16.to_le_bytes(),
            &16_u16.to_le_bytes(),
        ]
        .concat()
    }

    /// A chunk that says it has `length` bytes.
    fn chunk(name: &[u8; 4], length: u32, content: &[u8]) -> Vec<u8> {
        [&name[..], &length.to_le_bytes(), content].concat()
    }

    fn whole_chunk(name: &[u8; 4], content: &[u8]) -> Vec<u8> {
        chunk(name, content.len() as u32, content)
    }

    fn duration(marker: &[u8; 4], chunks: &[Vec<u8>]) -> Option<u64> {
        let start = [&marker[..], &[0xff; 4], b"WAVE"].concat();
        duration_ms([start, chunks.concat()].concat(), "audio/wav")
    }

    /// This used to be different: the length in the header was believed, even if no
    /// sound followed. But a program that writes into a pipe can't know the length,
    /// and one minute was charged as 37 hours. So the header only counts if the sound
    /// is there.
    #[test]
    fn a_wav_is_as_long_as_the_sound_that_is_there() {
        let format = whole_chunk(b"fmt ", &format(1, 16_000));
        let measured = |length, sound: &[u8]| {
            duration(b"RIFF", &[format.clone(), chunk(b"data", length, sound)])
        };
        assert_eq!(measured(1_600, &SOUND), Some(100));
        // Not known, or cut off.
        for length in [u32::MAX, 0, 1_601, 16_000] {
            assert_eq!(measured(length, &SOUND), Some(100));
            assert_eq!(measured(length, &[]), None);
        }
        // Whatever follows the sound isn't part of it.
        assert_eq!(measured(800, &SOUND), Some(50));
        let texts = whole_chunk(b"LIST", b"INFO");
        assert_eq!(measured(0, &texts), None);
        assert_eq!(measured(0, &[&SOUND[..], &texts].concat()), Some(100));
    }

    #[test]
    fn other_chunks_of_a_wav_are_skipped_whatever_they_say() {
        let format = whole_chunk(b"fmt ", &format(1, 16_000));
        let sound = whole_chunk(b"data", &SOUND);
        // An odd length is followed by one more byte.
        let odd = [whole_chunk(b"note", b"abc"), vec![0]].concat();
        // A text that would take 4 GiB.
        let huge = whole_chunk(b"LIST", b"INFOISFT\xff\xff\xff\xff");
        let file = [odd, huge, format.clone(), sound.clone()];
        assert_eq!(duration(b"RIFF", &file), Some(100));

        let file = [format, chunk(b"note", u32::MAX, b"abc"), sound];
        assert_eq!(duration(b"RIFF", &file), None);
    }

    #[test]
    fn the_format_of_a_wav_says_how_long_its_sound_is() {
        let measured = |format: &[u8]| {
            let chunks = [whole_chunk(b"fmt ", format), whole_chunk(b"data", &SOUND)];
            duration(b"RIFF", &chunks)
        };
        for codec in [1, 3, 6, 7] {
            assert_eq!(measured(&format(codec, 16_000)), Some(100));
        }
        // A wrong number of bytes per second doesn't matter to a player.
        assert_eq!(measured(&format(1, 8_000)), Some(100));
        assert_eq!(measured(&format(1, 0)), None);
        // MP3, which the reader doesn't know in a WAV.
        assert_eq!(measured(&format(0x55, 16_000)), None);
        // The size of the rest, the bits that count, the places of the channels, then
        // an id that begins with the codec.
        let mut extended = format(0xfffe, 16_000);
        extended.extend([22, 0, 16, 0, 4, 0, 0, 0, 1, 0]);
        extended.extend([0; 14]);
        assert_eq!(measured(&extended), Some(100));
        assert_eq!(measured(&extended[..20]), None);
    }

    #[test]
    fn a_wav_over_four_gib_has_its_length_in_another_chunk() {
        // The length of the file, of the sound and of a table.
        let lengths = [&[0xff; 8][..], &800_u64.to_le_bytes(), &[0; 12]].concat();
        let chunks = [
            whole_chunk(b"ds64", &lengths),
            whole_chunk(b"fmt ", &format(1, 16_000)),
            chunk(b"data", u32::MAX, &SOUND),
        ];
        assert_eq!(duration(b"RF64", &chunks), Some(50));
        assert_eq!(duration(b"BW64", &chunks), Some(50));
    }

    #[test]
    fn a_compressed_wav_without_a_length_is_measured_by_its_blocks() {
        // IMA ADPCM, with 505 samples in each block of 256 bytes.
        let format = [
            &0x11_u16.to_le_bytes()[..],
            &1_u16.to_le_bytes(),
            &8_000_u32.to_le_bytes(),
            &4_055_u32.to_le_bytes(),
            &256_u16.to_le_bytes(),
            &4_u16.to_le_bytes(),
            &2_u16.to_le_bytes(),
            &505_u16.to_le_bytes(),
        ]
        .concat();
        for length in [512, u32::MAX] {
            let chunks = [
                whole_chunk(b"fmt ", &format),
                chunk(b"data", length, &[0; 512]),
            ];
            assert_eq!(duration(b"RIFF", &chunks), Some(1_010 / 8));
        }
    }

    #[test]
    fn an_aiff_is_as_long_as_the_sound_that_is_there() {
        let chunk = |name: &[u8; 4], length: u32, content: &[u8]| {
            [&name[..], &length.to_be_bytes(), content].concat()
        };
        // One channel, a number of frames that isn't used, 16 bits, then 8,000 Hz as
        // a floating-point number of 80 bits.
        let format = [
            0, 1, 0, 0, 0, 0, 0, 16, 0x40, 0x0b, 0xfa, 0, 0, 0, 0, 0, 0, 0,
        ];
        let format = chunk(b"COMM", 18, &format);
        // Two numbers come before the sound.
        let content = [&[0; 8][..], &SOUND].concat();
        let sound = |length| chunk(b"SSND", length, &content);
        let measured = |chunks: &[Vec<u8>]| {
            let start = [&b"FORM"[..], &[0xff; 4], b"AIFF"].concat();
            duration_ms([start, chunks.concat()].concat(), "audio/aiff")
        };
        for length in [1_608, u32::MAX, 0, 16_000] {
            assert_eq!(measured(&[format.clone(), sound(length)]), Some(100));
        }
        assert_eq!(measured(&[sound(1_608), format.clone()]), Some(100));
        assert_eq!(measured(&[sound(u32::MAX), format]), None);
    }
}
