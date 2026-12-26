use super::number;

/// Gets an MP4 ready for the reader. No box may be longer than what is left of the box
/// around it, which the reader doesn't compare, and no table may say that it has more
/// entries than fit in it. The reader takes the memory for either at once. Texts and
/// pictures are hidden from it.
pub fn prepare(file: &mut Vec<u8>) -> Option<()> {
    let mut samples = Samples {
        file: file.len(),
        left: file.len(),
    };
    let padding = check_boxes(file, b"file", &mut samples)?;
    file.truncate(file.len() - padding);
    Some(())
}

/// Checks `boxes`, the content of the box named `kind`, or of the `file`. Returns how
/// many zeros follow the last box of a file. Storage and download tools add them, and
/// the reader would take them for a box.
///
/// It looks into the boxes that the reader opens, and nowhere else, because other
/// boxes can hold something else than boxes. So it never goes deeper than they do.
fn check_boxes(mut boxes: &mut [u8], kind: &[u8], samples: &mut Samples) -> Option<usize> {
    while !boxes.is_empty() {
        if kind == b"file" && boxes.iter().all(|byte| *byte == 0) {
            return Some(boxes.len());
        }
        let name: [u8; 4] = boxes.get(4..8)?.try_into().ok()?;
        let (header, length) = match number(&boxes[..4])? {
            1 => (16, usize::try_from(number(boxes.get(8..16)?)?).ok()?),
            // The samples may go on to the end of the file.
            0 if kind == b"file" && name == *b"mdat" => (8, boxes.len()),
            length => (8, usize::try_from(length).ok()?),
        };
        let (current, rest) = std::mem::take(&mut boxes).split_at_mut_checked(length)?;
        boxes = rest;
        if matches!((kind, &name), (b"file" | b"moov", b"meta" | b"udta")) {
            // The reader skips a box with this name.
            current.get_mut(4..8)?.copy_from_slice(b"free");
            continue;
        }
        let data = current.get_mut(header..)?;
        match (kind, &name) {
            (b"file", b"moov" | b"moof")
            | (b"moov", b"trak" | b"mvex")
            | (b"trak", b"mdia" | b"edts")
            | (b"mdia", b"minf")
            | (b"minf", b"stbl")
            | (b"moof", b"traf") => {
                check_boxes(data, &name, samples)?;
            }
            (b"edts", b"elst") => check_table(data, 4, 12)?,
            (b"stbl", b"stco") => check_table(data, 4, 4)?,
            (b"stbl", b"stts" | b"co64") => check_table(data, 4, 8)?,
            (b"stbl", b"stsc") => check_table(data, 4, 12)?,
            (b"stbl", b"stsz") => match data.get(4..8)? {
                // It lists the sizes only if there isn't one size for all samples.
                [0, 0, 0, 0] => check_table(data, 8, 4)?,
                size => samples.check_size(size)?,
            },
            // The size of all samples that don't have one of their own.
            (b"mvex", b"trex") => samples.check_size(data.get(16..20)?)?,
            (b"traf", b"tfhd") => samples.check_defaults(data)?,
            (b"traf", b"trun") => samples.check_run(data)?,
            _ => {}
        }
    }
    Some(0)
}

/// What a recording in parts may say about its samples. The boxes are described in
/// ISO/IEC 14496-12, sections 8.8.3 to 8.8.8.
struct Samples {
    file: usize,
    /// How many more can fit in the file, with a byte for each.
    left: usize,
}

impl Samples {
    fn check_size(&self, size: &[u8]) -> Option<()> {
        (number(size)? <= self.file as u64).then_some(())
    }

    fn check_defaults(&self, header: &[u8]) -> Option<()> {
        let flags = number(header.get(1..4)?)?;
        if flags & 0x10 == 0 {
            return Some(());
        }
        // Each of these flags adds a field in front of the size.
        let at = 8 + [(0x1, 8), (0x2, 4), (0x8, 4)]
            .into_iter()
            .map(|(flag, length)| if flags & flag != 0 { length } else { 0 })
            .sum::<usize>();
        self.check_size(header.get(at..at + 4)?)
    }

    fn check_run(&mut self, run: &[u8]) -> Option<()> {
        let flags = number(run.get(1..4)?)?;
        let count = usize::try_from(number(run.get(4..8)?)?).ok()?;
        self.left = self.left.checked_sub(count)?;
        let fields = |flags: u64| 4 * flags.count_ones() as usize;
        let samples = run.get(8 + fields(flags & 0x5)..)?;
        let sample = fields(flags & 0xf00);
        if count.checked_mul(sample)? > samples.len() {
            return None;
        }
        if flags & 0x200 != 0 {
            let at = fields(flags & 0x100);
            for sample in samples.chunks_exact(sample).take(count) {
                self.check_size(&sample[at..at + 4])?;
            }
        }
        Some(())
    }
}

/// Whether an MP4 table has room for all its entries of `entry` bytes. Their number
/// is at `at`, and they follow it.
fn check_table(table: &[u8], at: usize, entry: usize) -> Option<()> {
    let entries = usize::try_from(number(table.get(at..at + 4)?)?).ok()?;
    (entries.checked_mul(entry)? <= table.len() - (at + 4)).then_some(())
}
