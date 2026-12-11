//! Estimated quantities for spend reservations, not vendor billing facts.

// Both compiled Gemini transcription rows estimate audio at 32 tokens/second.
pub const GEMINI_TRANSCRIBE_TOKENS_PER_SECOND: u64 = 32;
// Gemini TTS estimates text at four characters/token and speech at 15 characters/second.
pub const GEMINI_TTS_CHARS_PER_TOKEN: u64 = 4;
pub const GEMINI_TTS_CHARS_PER_SECOND: u64 = 15;
pub const GEMINI_TTS_OUTPUT_TOKENS_PER_SECOND: u64 = 25;

// Dimension order does not change the estimate. Auto reserves for the larger image.
const GPT_IMAGE_2_6_FLARE_TOKENS: (u64, u64) = (1664, 2496);
// Aspect ratio alone does not change the fixed estimate for these rows.
const GEMINI_3_1_FLASH_IMAGE_TOKENS: u64 = 1290;
const GEMINI_NANO_BANANA_3_TOKENS_BY_SIZE: (u64, u64, u64) = (1120, 2240, 4480);

// A full minute reserves tokens for both sides of the conversation.
pub const GPT_REALTIME_2_1_AUDIO_TOKENS_PER_MINUTE: (u64, u64) = (600, 1200);

pub fn image_tokens(provider: &str, model: &str, size: &str, quality: Option<&str>) -> Option<u64> {
    Some(match (provider, model) {
        ("openai", "gpt-image-2.6-flare") => {
            if size == "1024x1024" {
                GPT_IMAGE_2_6_FLARE_TOKENS.0
            } else {
                GPT_IMAGE_2_6_FLARE_TOKENS.1
            }
        }
        ("google", "gemini-3.1-flash-image") => GEMINI_3_1_FLASH_IMAGE_TOKENS,
        ("google", "gemini-nano-banana-3") => match quality {
            Some("4K") => GEMINI_NANO_BANANA_3_TOKENS_BY_SIZE.2,
            Some("2K") => GEMINI_NANO_BANANA_3_TOKENS_BY_SIZE.1,
            _ => GEMINI_NANO_BANANA_3_TOKENS_BY_SIZE.0,
        },
        _ => return None,
    })
}
