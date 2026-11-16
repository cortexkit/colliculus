use super::*;
use serde_json::json;

fn recent(text: &str, through: u64, summarized: Option<u64>, cut: bool) -> RecentLines {
    RecentLines {
        text: text.into(),
        from_message: Some(1),
        through_message: Some(through),
        tokens: 10,
        summarized_through: summarized,
        cut,
    }
}

fn summary(start: u64, end: u64) -> Summary {
    Summary {
        title: format!("Part {start}"),
        text: format!("## {start}-{end} · Part {start}\nWhat happened in {start}-{end}."),
    }
}

fn board() -> Board {
    Board {
        board_seq: 7,
        lanes: vec![BoardLane {
            title: "Parser".into(),
            status: "active".into(),
            items: vec![BoardItem {
                text: "Fix the off-by-one".into(),
                state: "open".into(),
                waiting_on: Some(json!("review")),
                eta: None,
            }],
            done: 2,
        }],
    }
}

fn front(answer: ContextAnswer) -> cortexkit_role_media::bias::FrontPack {
    let ContextAnswer::Front(pack) = answer else {
        panic!("expected front pack")
    };
    pack
}

#[test]
fn lines_covered_by_the_newest_summary_are_dropped_and_a_straddling_line_is_kept() {
    let lines = recent(
        "[1] U: Please fix it.\n[2-6] A: Looking. / TC: read(src/parse.rs)\n[7] U: Explain\nthe fix, please.\n[5-8] A: The fix.\n[9] Relayed note",
        9,
        Some(6),
        false,
    );
    assert_eq!(
        lines.after(Some(6)),
        "[7] U: Explain\nthe fix, please.\n[5-8] A: The fix.\n[9] Relayed note"
    );
    assert_eq!(lines.after(Some(8)), "[9] Relayed note");
    assert_eq!(lines.after(Some(9)), "");
    assert_eq!(lines.after(None), lines.text);
}

#[test]
fn a_cut_line_is_kept_as_magic_context_marks_it() {
    let cut = recent("[10] A: … step148 parser step149 parser", 10, Some(6), true);
    let parts = FrontParts {
        recent: Some(cut),
        ..Default::default()
    };
    assert_eq!(
        parts.recent(),
        FrontRecent {
            summaries: None,
            lines: Some("[10] A: … step148 parser step149 parser".into()),
            through_message: Some(10),
            summarized_through: Some(6),
            cut: true,
        }
    );
}

#[test]
fn front_pack_holds_summaries_oldest_first_new_lines_and_board_in_its_version() {
    let builder = ContextBuilder::new(ContextConfig::default());
    let parts = FrontParts {
        // Magic Context answers newest first.
        summaries: Some(vec![summary(5, 6), summary(3, 4)]),
        recent: Some(recent("[2-6] A: Old.\n[7] U: New.", 7, Some(6), false)),
        board: Some(board()),
    };
    let pack = front(builder.build_front("Aster", &parts, 100).unwrap());
    assert_eq!(pack.persona, "Aster");
    assert!(pack.memories.is_empty());
    assert_eq!(
        pack.recent,
        json!({
            "summaries": [
                "## 3-4 · Part 3\nWhat happened in 3-4.",
                "## 5-6 · Part 5\nWhat happened in 5-6.",
            ],
            "lines": "[7] U: New.",
            "through_message": 7,
            "summarized_through": 6,
        })
    );
    assert_eq!(
        pack.board,
        json!({"board_seq":7,"lanes":[{"title":"Parser","status":"active","items":[
            {"text":"Fix the off-by-one","state":"open","waiting_on":"review"}],"done":2}]})
    );
    let empty = front(
        builder
            .build_front("Aster", &FrontParts::default(), 100)
            .unwrap(),
    );
    assert_eq!(empty.recent, json!({}));
    assert_eq!(empty.board, json!({}));
    assert_ne!(pack.version, empty.version);
    // The build time is not content: an unchanged pack keeps its version.
    let later = front(builder.build_front("Aster", &parts, 999).unwrap());
    assert_eq!(later.version, pack.version);
    for changed in [
        FrontParts {
            board: None,
            ..parts.clone()
        },
        FrontParts {
            recent: Some(recent("[7] U: Newer.", 7, Some(6), false)),
            ..parts.clone()
        },
        FrontParts {
            summaries: Some(vec![summary(5, 6)]),
            ..parts.clone()
        },
    ] {
        let other = front(builder.build_front("Aster", &changed, 100).unwrap());
        assert_ne!(other.version, pack.version);
    }
}

#[test]
fn front_pack_has_its_own_cap_and_sheds_the_board_before_failing() {
    let builder = ContextBuilder::new(ContextConfig {
        pack_max_bytes: 1024,
        ..ContextConfig::default()
    });
    // Larger than the bias-pack cap, well inside the front pack's own.
    let parts = FrontParts {
        recent: Some(recent(
            &format!("[7] U: {}", "x".repeat(4096)),
            7,
            None,
            false,
        )),
        ..Default::default()
    };
    let pack = front(builder.build_front("Aster", &parts, 100).unwrap());
    assert!(pack.recent["lines"].as_str().unwrap().len() > 4096);
    let mut huge = board();
    huge.lanes[0].items[0].text = "x".repeat(FRONT_PACK_MAX_BYTES);
    let parts = FrontParts {
        board: Some(huge),
        ..parts
    };
    let pack = front(builder.build_front("Aster", &parts, 100).unwrap());
    assert_eq!(pack.board, json!({}));
    assert_eq!(pack.recent["through_message"], 7);
}
