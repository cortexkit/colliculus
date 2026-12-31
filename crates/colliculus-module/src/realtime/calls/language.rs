//! The language in which the voice begins a call.

/// Told by the app, because the voice alone gets it wrong: Google's model took "Hello"
/// for "Hallo" and went on in German, although the whole context was in English.
pub(super) fn instruction(languages: &[String]) -> String {
    let Some(first) = languages.first() else {
        return "Speak the language of your latest conversation, and change it only when the person says a whole sentence in another one: a greeting alone, such as \"Hallo\", can be misheard.".into();
    };
    let first = name(first);
    let mut others: Vec<_> = languages[1..].iter().map(|tag| name(tag)).collect();
    others.retain(|other| *other != first);
    others.dedup();
    let others = if others.is_empty() {
        String::new()
    } else {
        format!(" They may also speak {}.", others.join(" or "))
    };
    format!(
        "The person's language is {first}. Speak {first} from your first word on, and change only when they say a whole sentence in another language: a greeting alone, such as \"Hallo\", can be misheard.{others}"
    )
}

/// The English name, because that's how the instructions are written. A language that
/// isn't listed keeps its tag, which the models know as well.
fn name(tag: &str) -> &str {
    let primary = tag.split(['-', '_']).next().unwrap_or(tag);
    match primary.to_ascii_lowercase().as_str() {
        "ar" => "Arabic",
        "bg" => "Bulgarian",
        "bn" => "Bengali",
        "ca" => "Catalan",
        "cs" => "Czech",
        "da" => "Danish",
        "de" => "German",
        "el" => "Greek",
        "en" => "English",
        "es" => "Spanish",
        "fa" => "Persian",
        "fi" => "Finnish",
        "fr" => "French",
        "he" => "Hebrew",
        "hi" => "Hindi",
        "hr" => "Croatian",
        "hu" => "Hungarian",
        "id" => "Indonesian",
        "it" => "Italian",
        "ja" => "Japanese",
        "ko" => "Korean",
        "nb" | "nn" | "no" => "Norwegian",
        "nl" => "Dutch",
        "pl" => "Polish",
        "pt" => "Portuguese",
        "ro" => "Romanian",
        "ru" => "Russian",
        "sk" => "Slovak",
        "sr" => "Serbian",
        "sv" => "Swedish",
        "th" => "Thai",
        "tr" => "Turkish",
        "uk" => "Ukrainian",
        "ur" => "Urdu",
        "vi" => "Vietnamese",
        "yue" => "Cantonese",
        "zh" => "Chinese",
        _ => tag,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn told(tags: &[&str]) -> String {
        instruction(&tags.iter().map(|tag| (*tag).to_owned()).collect::<Vec<_>>())
    }

    #[test]
    fn the_voice_begins_in_the_first_language_and_knows_the_others() {
        let text = told(&["en-ES", "tr-TR", "en-GB", "gsw"]);
        assert!(text.starts_with(
            "The person's language is English. Speak English from your first word on"
        ));
        assert!(
            text.ends_with("They may also speak Turkish or gsw."),
            "{text}"
        );
        assert!(!told(&["tr"]).contains("may also"));
        assert!(told(&["zh-Hans-CN"]).contains("Speak Chinese"));
    }

    #[test]
    fn without_a_language_the_voice_follows_the_conversation() {
        assert!(told(&[]).starts_with("Speak the language of your latest conversation"));
    }
}
