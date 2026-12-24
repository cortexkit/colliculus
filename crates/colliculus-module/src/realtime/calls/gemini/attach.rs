use super::{
    super::*,
    token::{binding, live_model},
    GeminiLive,
};
use colliculus_core::budget::LiveHold;

type AttachedResources = (Record, Arc<GeminiLive>, Option<LiveHold>);

impl Calls {
    pub(in crate::realtime::calls) async fn gemini_started(
        self: &Arc<Self>,
        record: Record,
        request: CallStartedRequest,
    ) -> Result<CallStartedAnswer, Refusal> {
        if let Some(answer) = replay(&record, &request)? {
            return Ok(answer);
        }
        let mut claim = self.claim(&record.usage.principal, &request.call_id);
        let (send, receive) = oneshot::channel();
        let service = self.clone();
        self.spawn(async move {
            claim.wait().await;
            let result = service.attach_gemini(&record, request);
            // A repeat may go on now: it doesn't wait for the start report.
            drop(claim);
            match result {
                Ok((answer, attached)) => {
                    let _ = send.send(Ok(answer));
                    if let Some((record, live, hold)) = attached {
                        service.start_gemini_call(record, live, hold).await;
                    }
                }
                Err(error) => {
                    let _ = send.send(Err(error));
                }
            }
        });
        receive.await.map_err(|_| unavailable())?
    }

    fn attach_gemini(
        &self,
        record: &Record,
        request: CallStartedRequest,
    ) -> Result<(CallStartedAnswer, Option<AttachedResources>), Refusal> {
        // The expiry task can end a pending binding while a token request holds
        // the per-call lock. Use the resource lock shared with expiry for the
        // durable attach and transfer, so expiry cannot take the same resources.
        let mut pending = self.gemini_pending.lock().unwrap();
        let record = self.current_gemini(record)?;
        if let Some(answer) = replay(&record, &request)? {
            return Ok((answer, None));
        }
        let reference = Reference::decode(&request.token_ref, &self.key)?;
        let mismatch = || permanent("token_call_mismatch");
        let binding = binding(&record)?;
        let now = self.now();
        if reference.principal != record.usage.principal
            || reference.request.call_id != request.call_id
            || reference.request.model != record.usage.model
            || reference.request.agent_id != binding.agent_id
            || reference.request.purpose != binding.purpose
            || reference.provider != record.usage.provider
            || Some(reference.request.decision_id.as_str()) != record.usage.decision_id.as_deref()
            || reference.admission.admission.id != record.admission.admission.id
            || reference.interaction_id.is_none()
            || reference.interaction_id != binding.interaction_id
            || now >= reference.expires_at_ms
        {
            return Err(mismatch());
        }
        if binding.interaction_id.as_deref() != Some(request.vendor_session_id.as_str()) {
            return Err(permanent("vendor_call_mismatch"));
        }
        let id = &record.usage.record_id;
        let resources = pending.get(id).ok_or_else(mismatch)?;
        if resources.permit.is_none()
            || reference.fork_id.as_deref() != Some(resources.fork.id.as_str())
        {
            return Err(mismatch());
        }
        let answer =
            CallStartedAnswer::new(request.call_id.clone(), request.vendor_session_id.clone());
        let vendor_session_id = request.vendor_session_id.clone();
        let model = live_model(&record)?;
        let mut live_calls = self.gemini_live.lock().unwrap();
        let attached = self.store.attach_gemini(
            id,
            CallBinding {
                request,
                answer: answer.clone(),
                vendor_session_id,
            },
            now,
        )?;
        let mut resources = pending.remove(id).expect("attached resources were checked");
        if let Some(hold) = &mut resources.hold {
            hold.admitted(&attached.admission.account.credential_id, now);
        }
        let fork = call_fork::CallFork::new(id, &answer.call_id, resources.fork);
        let live = Arc::new(GeminiLive::new(
            model,
            resources.trust_id,
            resources.permit,
            answer.call_id.clone(),
            Arc::new(fork),
            resources.renewing,
        ));
        live_calls.insert(id.clone(), live.clone());
        Ok((answer, Some((attached, live, resources.hold))))
    }
}

fn replay(
    record: &Record,
    request: &CallStartedRequest,
) -> Result<Option<CallStartedAnswer>, Refusal> {
    if let Some(attach) = &binding(record)?.attached {
        if attach.request == *request {
            return Ok(Some(attach.answer.clone()));
        }
        return Err(permanent("call_id_reuse"));
    }
    if record.terminal {
        return Err(permanent("call_id_reuse"));
    }
    Ok(None)
}
