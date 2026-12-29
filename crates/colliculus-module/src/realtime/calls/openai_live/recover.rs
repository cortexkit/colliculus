//! `openai_live` calls found at startup, as Gemini's are: an ended call
//! resumes its unfinished teardown; a call with no session to join ends at
//! once; a call with a session ends with `module_restarted` after recovery
//! joins that session, closes it and waits for the phone. The checkpoint gives
//! the Fonso the conversation up to the restart, even if the join fails.

use super::{
    binding,
    end::EndTranscript,
    ending::{add_camera_time, EndCause, Ending},
    lines::Lines,
    token::JOIN_WINDOW,
    *,
};
use colliculus_core::realtime::OpenaiLiveEnd;

const RESTARTED: &str =
    "Voice and Media restarted during the call, so the last seconds may be missing.\n";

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
        let live = binding(&record)?;
        let attached = live.attached.clone();
        let checkpoint = live
            .transcript
            .clone()
            .filter(|saved| !saved.lines.is_empty());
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
            if attached.is_some() {
                let mut usage = record.usage.clone();
                usage.finished_at_ms = now;
                end.message = Some(EndTranscript::lost().keep(&usage, live.video_ms));
            }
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
            let mut lines = checkpoint.as_ref().map(Lines::restore).unwrap_or_default();
            let settled = service
                .settle_openai_live(
                    &record,
                    &ending,
                    &EndCause::Restart,
                    connection,
                    None,
                    &mut |kind, event| {
                        if let Some(checkpoint) = &checkpoint {
                            lines.heard_after(checkpoint, kind, event);
                        }
                    },
                )
                .await;
            let transcript = checkpoint.and_then(|checkpoint| {
                let marks = checkpoint
                    .marks
                    .into_iter()
                    .map(|(id, mark)| (id, mark.into()))
                    .collect();
                lines.end_transcript(&marks, &checkpoint.passed_on, RESTARTED)
            });
            service
                .commit_openai_live_end(
                    &record,
                    &ending,
                    &EndCause::Restart,
                    settled,
                    Some(transcript.unwrap_or_else(EndTranscript::lost)),
                )
                .await;
        });
        Ok(())
    }
}
