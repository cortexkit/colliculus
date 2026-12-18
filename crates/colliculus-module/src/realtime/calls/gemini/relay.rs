use super::super::*;
use colliculus_core::realtime::GeminiBinding;

pub(in crate::realtime::calls) fn voice_front_binding(
    record: &Record,
) -> Result<&GeminiBinding, Refusal> {
    match &record.work {
        Work::Gemini(binding) if binding.purpose == RealtimePurpose::VoiceFront => Ok(binding),
        _ => Err(permanent("unknown_call")),
    }
}

impl Calls {
    pub(in crate::realtime::calls) fn gemini_relay_record(
        &self,
        principal: &str,
        call_id: &str,
    ) -> Result<Record, Refusal> {
        id(call_id, "call_id")?;
        let record = self
            .store
            .gemini_binding(principal, call_id)?
            .ok_or_else(|| permanent("unknown_call"))?;
        voice_front_binding(&record)?;
        Ok(record)
    }

    pub(super) fn attached_gemini_relay(
        &self,
        principal: &str,
        call_id: &str,
    ) -> Result<Record, Refusal> {
        let record = self.gemini_relay_record(principal, call_id)?;
        if voice_front_binding(&record)?.attached.is_none() {
            return Err(permanent("unknown_call"));
        }
        Ok(record)
    }
}
