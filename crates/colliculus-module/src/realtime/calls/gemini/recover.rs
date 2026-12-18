use super::{super::*, token::binding};
use colliculus_core::realtime::GeminiEnd;

impl Calls {
    pub(in crate::realtime::calls) fn recover_gemini(
        self: &Arc<Self>,
        record: Record,
    ) -> Result<(), Refusal> {
        if record.terminal {
            // The end and usage are already durable. Unfinished duties can
            // resume without changing either, even if the vendor is busy.
            self.resume_gemini_duties(record, self.gemini_engine().ok());
        } else if binding(&record)?.attached.is_none() {
            self.recover_gemini_pending(record, self.gemini_engine().ok())?;
        } else {
            self.commit_gemini_end(&record, GeminiEnd::Restart)?
                .ok_or_else(storage)?;
        }
        Ok(())
    }
}
