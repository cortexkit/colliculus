//! `openai_live` calls found at startup, as Gemini's are: an ended call
//! resumes its unfinished teardown; a call with no session to join ends at
//! once; a call with a session ends with `module_restarted` after recovery
//! joins that session, closes it and waits for the phone. The lines of a call
//! that was still running are lost, so the Fonso gets a fixed line instead.

use super::{
    binding,
    end::EndTranscript,
    ending::{add_camera_time, EndCause, Ending},
    token::JOIN_WINDOW,
    *,
};
use colliculus_core::realtime::OpenaiLiveEnd;

impl Calls {
    pub(in crate::realtime::calls) fn recover_openai_live(
        self: &Arc<Self>,
        mut record: Record,
    ) -> Result<(), Refusal> {
        if record.terminal {
            let live = binding(&record)?;
            if live.transcript_pending && record.end_message.is_none() {
                // A version that didn't keep the message ended the call.
                let lost = EndTranscript::lost().keep(&record.usage, live.video_ms);
                record.end_message = Some(Box::new(lost));
            }
            self.resume_openai_live_teardown(record, None);
            return Ok(());
        }
        let attached = binding(&record)?.attached.clone();
        let Some(session_id) = attached
            .as_ref()
            .and_then(|attached| attached.vendor_session_id.clone())
        else {
            // Reserved, or created with an unknown outcome: there is no
            // session to close, and no conversation was joined.
            let mut end = OpenaiLiveEnd {
                failure: EndCause::Restart.failure(),
                incomplete: attached.is_some(),
                ..Default::default()
            };
            let now = self.now();
            add_camera_time(&mut end, &record, now)?;
            let (ended, first) = self
                .store
                .end_openai_live(&record.usage.record_id, end, now)?;
            if first {
                self.resume_openai_live_teardown(ended, None);
            }
            return Ok(());
        };
        let ending = Arc::new(Ending::new());
        ending.request(EndCause::Restart);
        self.openai_live_ends
            .lock()
            .unwrap()
            .insert(record.usage.record_id.clone(), ending.clone());
        let service = self.clone();
        self.spawn(async move {
            let connection = match service.openai_live_engine() {
                Ok(engine) => service
                    .connect_openai_live(
                        &record,
                        &engine,
                        &session_id,
                        JOIN_WINDOW,
                        KeyUse::Cleanup,
                    )
                    .await
                    .ok(),
                Err(_) => None,
            };
            tracing::info!(
                call_id = record.usage.call_id.as_deref().unwrap_or_default(),
                outcome = if connection.is_some() {
                    "joined"
                } else {
                    "join_failed"
                },
                "GPT-Live call recovered"
            );
            let settled = service
                .settle_openai_live(
                    &record,
                    &ending,
                    &EndCause::Restart,
                    connection,
                    None,
                    &mut |_, _| {},
                )
                .await;
            service
                .commit_openai_live_end(
                    &record,
                    &ending,
                    &EndCause::Restart,
                    settled,
                    Some(EndTranscript::lost()),
                )
                .await;
        });
        Ok(())
    }
}
