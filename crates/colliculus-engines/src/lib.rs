//! Engine execution and vendor adapters.

pub mod assemblyai;
mod bria;
pub mod deepgram;
pub mod elevenlabs;
pub mod engine;
pub mod fal;
pub mod gemini;
pub mod gemini_interactions;
mod ideogram;
mod inline_speech;
pub mod murf;
pub mod openai;
pub mod replicate;
pub mod revai;
pub mod rime;
pub mod rows;
pub mod speechmatics;

mod batch_transcription;
mod direct_image;
mod transcription;
