use super::*;

#[test]
fn repairs_names_that_parakeet_spelled_by_sound() {
    for (heard, name) in [
        ("Fuzziform", "Fusiform"),
        ("Fuzzyform", "Fusiform"),
        ("Broka", "Broca"),
        ("Ocipital", "Occipital"),
        ("VCPs", "vCPUs"),
        ("Basel", "Basal"),
        ("OmaiPy", "oh-my-pi"),
        ("Bernicke", "Wernicke"),
        ("Carlosum", "Callosum"),
        ("LM runner", "llm-runner"),
    ] {
        assert_eq!(
            repair(&format!("Open {heard}, please."), [name]),
            format!("Open {name}, please.")
        );
    }
}

#[test]
fn respects_plain_words_exact_names_plural_names_and_punctuation() {
    let text = "a Fonso and Alfonsos. you can do that. cuando, quando, historial. \
                FUSIFORM and LLm‑runner need no changes. LM runner does not begin \
                with two capitals. LM, Runner is interrupted. Then go to bazel.";
    let names = [
        "Alfonso",
        "Fusiform",
        "Fuzziform",
        "llm-runner",
        "Quando",
        "Quantro",
        "Historial",
        "Basal",
    ];
    assert_eq!(repair(text, names), text);
    assert_eq!(repair("See Pi.", ["Bi"]), "See Pi.");
    assert_eq!(repair("Fuzziform", []), "Fuzziform");
}

#[test]
fn keeps_possessives_and_repairs_two_names_in_one_sentence() {
    assert_eq!(
        repair(
            "Fuzziform's plan met Carlosum’s notes.",
            ["Fusiform", "Callosum"]
        ),
        "Fusiform's plan met Callosum’s notes."
    );
    assert_eq!(
        repair("LM Runner is here.", ["llm-runner"]),
        "llm-runner is here."
    );
    assert_eq!(repair("Ask a Fonso.", ["Alfonso"]), "Ask a Fonso.");
}

#[test]
fn nearest_window_wins_but_exact_names_block_overlapping_repairs() {
    assert_eq!(
        repair("Ask Fuzziform.", ["Fasiform", "Fusiform"]),
        "Ask Fusiform."
    );
    assert_eq!(
        repair("Ask FAZIFORM.", ["Fusiform", "Faziform"]),
        "Ask FAZIFORM."
    );
    assert_eq!(repair("Ask Abc Def.", ["Def", "Abc-Daf"]), "Ask Abc Def.");
    assert_eq!(
        repair("Ask Fuzziform Plan.", ["Fusiform", "Fusiform plan"]),
        "Ask Fusiform plan."
    );
}

#[test]
fn bounds_compared_pairs_for_an_hour_of_speech() {
    let names: Vec<_> = (0..199)
        .map(|i| format!("Qwerty{i:03}ssonQwerty"))
        .collect();
    let names: Vec<_> = names
        .iter()
        .map(String::as_str)
        .chain(["Callosum"])
        .collect();
    let sentence = "Read the notes from Carlosum before making the change today. ";
    let text = sentence.repeat(1_000);
    let (fixed, comparisons) = repair_inner(&text, names.iter().copied());
    assert_eq!(
        fixed,
        sentence.replace("Carlosum", "Callosum").repeat(1_000)
    );
    assert!(
        (1..=400).contains(&comparisons),
        "{comparisons} compared pairs"
    );

    let dense: String = (0..10_000)
        .map(|i| format!("Qwarty{i:04}ssonQwerty "))
        .collect();
    let (_, comparisons) = repair_inner(&dense, names.iter().copied());
    assert!(
        (1_000..=MAX_PAIRS).contains(&comparisons),
        "{comparisons} compared pairs"
    );
    assert!(comparisons < 200 * 10_000 / 20);
}
