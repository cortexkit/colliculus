use super::{
    super::*,
    token::{binding, live_model},
};
use colliculus_core::realtime::GeminiEnd;

impl Calls {
    pub(in crate::realtime::calls) fn recover_gemini(
        self: &Arc<Self>,
        record: Record,
    ) -> Result<(), Refusal> {
        let engine = live_model(&record)
            .and_then(|model| self.gemini_engine(model))
            .ok();
        if record.terminal {
            // The end and usage are already durable. Unfinished duties can
            // resume without changing either, even if the vendor is busy.
            self.resume_gemini_duties(record, engine);
        } else if binding(&record)?.attached.is_none() {
            self.recover_gemini_pending(record, engine)?;
        } else {
            self.commit_gemini_end(&record, GeminiEnd::Restart)?
                .ok_or_else(storage)?;
        }
        Ok(())
    }
}
