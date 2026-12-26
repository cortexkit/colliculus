use base64::{engine::general_purpose::STANDARD, Engine as _};
use cortexkit_role_media::{
    describe::mime_matches,
    jobs::{ImageInput, JobOutput},
    objects::verify_object,
};

const MAX_SIDE_PX: usize = 16_384;

/// Verify that the engine supplied exactly one inline image, and replace its
/// reported dimensions with the ones from the image header. This probes the
/// header without decompressing the pixels.
pub fn normalize_tool_image(input: &ImageInput, output: &mut JobOutput) -> Option<()> {
    let JobOutput::Image(output) = output else {
        return None;
    };
    let [image] = output.images.as_mut_slice() else {
        return None;
    };
    if image.object_id.is_some() {
        return None;
    }
    let bytes = STANDARD.decode(image.data.as_ref()?).ok()?;
    verify_object(&bytes, image.bytes, &image.sha256).ok()?;

    let matches_magic = match image.mime.as_str() {
        "image/png" => bytes.starts_with(b"\x89PNG\r\n\x1a\n\0\0\0\rIHDR") && bytes.len() >= 33,
        "image/jpeg" => bytes.starts_with(b"\xff\xd8\xff"),
        "image/webp" => bytes.starts_with(b"RIFF") && bytes.get(8..12) == Some(b"WEBP"),
        _ => false,
    };
    if !matches_magic
        || input
            .format
            .as_ref()
            .is_some_and(|wanted| !mime_matches(&image.mime, wanted))
    {
        return None;
    }
    let size = imagesize::blob_size(&bytes).ok()?;
    if !(1..=MAX_SIDE_PX).contains(&size.width) || !(1..=MAX_SIDE_PX).contains(&size.height) {
        return None;
    }
    let (width, height) = input
        .size
        .as_deref()
        .or(input.aspect_ratio.as_deref())?
        .split_once(['x', ':'])?;
    if size.width.cmp(&size.height) != width.parse::<u32>().ok()?.cmp(&height.parse().ok()?) {
        return None;
    }
    image.width = Some(size.width as u64);
    image.height = Some(size.height as u64);
    Some(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use cortexkit_role_media::{jobs::ImageOutput, objects::MediaValue};
    use sha2::{Digest, Sha256};

    fn normalize(mime: &str, bytes: &[u8], size: &str, format: &str) -> Option<(u64, u64)> {
        let media = MediaValue::new(
            mime.into(),
            bytes.len() as u64,
            format!("{:x}", Sha256::digest(bytes)),
        )
        .with_width(99)
        .with_height(99)
        .with_data(STANDARD.encode(bytes));
        let mut output = JobOutput::Image(ImageOutput::new(vec![media]));
        normalize_tool_image(
            &ImageInput::new("a fox".into())
                .with_size(size.into())
                .with_format(format.into()),
            &mut output,
        )?;
        let JobOutput::Image(output) = output else {
            unreachable!()
        };
        Some((output.images[0].width?, output.images[0].height?))
    }

    fn png_header(width: u32, height: u32) -> Vec<u8> {
        [
            b"\x89PNG\r\n\x1a\n\0\0\0\rIHDR".as_slice(),
            &width.to_be_bytes(),
            &height.to_be_bytes(),
            b"\x08\x02\0\0\0\0\0\0\0",
        ]
        .concat()
    }

    #[test]
    fn tool_image_dimensions_come_from_png_jpeg_and_webp_headers() {
        let png = png_header(2, 1);
        let jpeg = b"\xff\xd8\xff\xc0\0\x0b\x08\0\x01\0\x02\x01\x01\x11\0\xff\xd9";
        let webp = b"RIFF\x16\0\0\0WEBPVP8X\x0a\0\0\0\0\0\0\0\x01\0\0\0\0\0";
        for (mime, bytes) in [
            ("image/png", png.as_slice()),
            ("image/jpeg", jpeg.as_slice()),
            ("image/webp", webp.as_slice()),
        ] {
            assert_eq!(normalize(mime, bytes, "3:2", mime), Some((2, 1)), "{mime}");
            assert_eq!(normalize(mime, bytes, "1024x1536", mime), None, "{mime}");
        }
        // A request may spell the type in its own way.
        assert_eq!(
            normalize("image/png", &png, "3:2", "Image/PNG"),
            Some((2, 1))
        );
        assert_eq!(normalize("image/jpeg", &png, "3:2", "image/jpeg"), None);
        assert_eq!(normalize("image/jpeg", jpeg, "3:2", "image/webp"), None);
    }

    #[test]
    fn tool_image_rejects_bad_headers_and_dimensions_not_in_range() {
        let at_limit = png_header(16_384, 1);
        assert_eq!(
            normalize("image/png", &at_limit, "3:2", "image/png"),
            Some((16_384, 1))
        );
        let mut bad_signature = at_limit.clone();
        bad_signature[7] = 0;
        for bad in [
            &at_limit[..20],
            bad_signature.as_slice(),
            png_header(16_385, 1).as_slice(),
            png_header(1, 0).as_slice(),
        ] {
            assert_eq!(normalize("image/png", bad, "3:2", "image/png"), None);
        }
    }
}
