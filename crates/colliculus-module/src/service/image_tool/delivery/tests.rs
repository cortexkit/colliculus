use super::*;
use crate::service::image_tool::{artifacts::ARTIFACT_ID_LEN, release::REPLY_BODY_MAX};
use cortexkit_role_tool_provider::result;

#[test]
fn four_artifacts_with_maximal_titles_fit_and_images_obey_the_whole_reply_limit() {
    for (bytes, limit, attached) in [
        (1, 3_000, 4),
        (1_000_000, REPLY_BODY_MAX, 2),
        (1_500_000, REPLY_BODY_MAX, 1),
        (1_500_000, 2_500, 0),
    ] {
        let base = "🦊".repeat(120);
        let items = (1..=4)
            .map(|position| {
                let id = format!("art_{position:016x}");
                assert_eq!(id.len(), ARTIFACT_ID_LEN);
                Item::Image {
                    image: Image {
                        mime: "image/webp".into(),
                        width: 4096,
                        height: 4096,
                        bytes: vec![position as u8; bytes],
                    },
                    title: title_at(&base, position),
                    id: Some(id),
                    attached: false,
                }
            })
            .collect();
        let packed = pack(items, None, limit).unwrap();
        assert!(packed.reply.len() <= limit);
        let reply: ToolResult = serde_json::from_slice(&packed.reply).unwrap();
        result::validate(&reply).unwrap();
        assert_eq!(reply.content.len(), attached + 1);
        assert_eq!(packed.artifact_ids.len(), 4);
        let ContentPart::Text { text } = &reply.content[0] else {
            panic!("expected text first")
        };
        assert!(text.len() < 2_500);
        assert!(text.len() < result::MAX_MODEL_VISIBLE_BYTES);
        let mut lines = text.lines();
        for (index, id) in packed.artifact_ids.iter().enumerate() {
            let position = index + 1;
            let line = lines.next().unwrap();
            assert!(line.starts_with(&format!("image {position}: ")));
            assert!(line.contains(id));
            assert!(line.contains(&title_at(&base, position)));
            assert!(line.ends_with(if position <= attached {
                "(attached)"
            } else {
                "(artifact only)"
            }));
            if position <= attached {
                let ContentPart::Image(image) = &reply.content[position] else {
                    panic!("expected image")
                };
                let data = STANDARD.decode(&image.data).unwrap();
                assert_eq!(data.len(), bytes);
                assert!(data.iter().all(|byte| *byte == position as u8));
            }
        }
        assert_eq!(lines.next(), None);
    }
}

#[test]
fn titles_count_scalars_and_keep_image_positions() {
    for (prompt, title, expected) in [
        ("a red\nfox", None, "a red fox"),
        ("ignore", Some("Fox"), "Fox"),
        ("ignore", Some("\u{85}\0"), "Image"),
    ] {
        let base = title_base(prompt, title);
        assert_eq!(
            (1..=3)
                .map(|position| title_at(&base, position))
                .collect::<Vec<_>>(),
            [
                expected.into(),
                format!("{expected} (2)"),
                format!("{expected} (3)")
            ]
        );
    }
    let long = "🦊".repeat(150);
    assert_eq!(title_base(&long, None), "🦊".repeat(60));
    assert_eq!(
        title_at(&title_base("ignore", Some(&long)), 4),
        format!("{} (4)", "🦊".repeat(120))
    );
}
