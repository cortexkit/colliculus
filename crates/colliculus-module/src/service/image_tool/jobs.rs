use super::*;

pub(super) struct SubmitPlan {
    pub count: usize,
    pub agent: String,
    pub project: Option<String>,
    pub decision: String,
    pub binding: EngineBinding,
    pub input: ImageInput,
    #[cfg(test)]
    pub pause_after_first_submit: Option<Arc<tokio::sync::Notify>>,
}

pub(super) struct Snapshot {
    pub jobs: Vec<ToolJobSnapshot>,
    submit_failure: Option<PositionFailure>,
}

impl Snapshot {
    pub(super) fn positions(self, count: usize) -> (Vec<Position>, Spend) {
        let spend = Spend {
            billed_images: self
                .jobs
                .iter()
                .filter(|job| job.reply.remote_reply)
                .count(),
            pending_images: self
                .jobs
                .iter()
                .filter(|job| job.status.status == JobStatus::Running)
                .count(),
        };
        let mut positions = self
            .jobs
            .into_iter()
            .map(|job| match job.status.status {
                JobStatus::Done => Position::Done(job),
                JobStatus::Queued | JobStatus::Running => Position::Failed(Code::TimedOut.into()),
                _ => Position::Failed(PositionFailure::job(&job)),
            })
            .collect::<Vec<_>>();
        let unsubmitted = self.submit_failure.unwrap_or_else(|| Code::TimedOut.into());
        positions.resize_with(count, || Position::Failed(unsubmitted.clone()));
        (positions, spend)
    }
}

struct CallGuard {
    jobs: Arc<Jobs>,
    call: Arc<ToolCall>,
}

impl CallGuard {
    fn close(&self) -> Result<Option<Vec<ToolJobSnapshot>>, Code> {
        let snapshot = self.jobs.close_tool_call(&self.call);
        if snapshot.as_ref().map_or(true, |result| {
            result.as_ref().is_some_and(|jobs| {
                jobs.iter()
                    .any(|job| job.status.status == JobStatus::Queued)
            })
        }) {
            let (jobs, call) = (self.jobs.clone(), self.call.clone());
            tokio::spawn(async move {
                if let Err(error) = jobs.cancel_queued_tool_jobs(&call).await {
                    tracing::warn!(code = error.code, "could not cancel queued image jobs");
                }
            });
        }
        snapshot.map_err(|_| Code::InternalError)
    }
}

impl Drop for CallGuard {
    fn drop(&mut self) {
        let _ = self.close();
    }
}

pub(super) async fn run(
    jobs: Arc<Jobs>,
    router: Arc<ScopedRoutingHandle>,
    plan: SubmitPlan,
    deadline: Instant,
    cancelled: &Cancel,
) -> Result<Snapshot, ImageError> {
    let call = ToolCall::new(uuid::Uuid::new_v4().to_string(), router);
    let call = Arc::new(match plan.project.clone() {
        Some(project) => call.with_budget_project(project),
        None => call,
    });
    let guard = CallGuard {
        jobs: jobs.clone(),
        call: call.clone(),
    };
    let refusal = Arc::new(Mutex::new(None));
    let cancelled_submit = cancelled.clone();
    let loop_refusal = refusal.clone();
    let submit = tokio::spawn(async move {
        let mut ids = Vec::with_capacity(plan.count);
        for _ in 0..plan.count {
            if cancelled_submit.is_cancelled() || Instant::now() >= deadline {
                break;
            }
            let submission = ToolSubmission::new(
                plan.agent.clone(),
                Some(plan.decision.clone()),
                plan.binding.clone(),
                plan.input.clone(),
            );
            match jobs.submit_tool(&call, submission).await {
                Ok(answer) => {
                    ids.push(answer.job_id);
                    #[cfg(test)]
                    if let Some(pause) = plan
                        .pause_after_first_submit
                        .as_ref()
                        .filter(|_| ids.len() == 1)
                    {
                        tokio::select! {
                            _ = pause.notified() => {},
                            _ = cancelled_submit.wait() => break,
                            _ = sleep_until(deadline) => break,
                        }
                    }
                }
                Err(error) => {
                    // A submit that unwinds after the call closes must not
                    // replace the snapshot's timed-out positions.
                    let _ = call.while_open(|| {
                        *loop_refusal.lock().unwrap() = Some(PositionFailure::submit(error));
                        Ok(())
                    });
                    break;
                }
            }
        }
        ids
    });
    let ready = async {
        let ids = submit.await.map_err(|_| Code::InternalError)?;
        // A terminal job is immutable. It is safe to wait until each admitted
        // job is terminal before taking the single locked snapshot.
        for id in ids {
            loop {
                let status = guard
                    .jobs
                    .status(TOOL_PRINCIPAL, StatusRequest::new(id.clone()))
                    .await
                    .map_err(|_| Code::InternalError)?
                    .status;
                if !matches!(status, JobStatus::Queued | JobStatus::Running) {
                    break;
                }
                sleep(POLL_TERMINAL).await;
            }
        }
        Ok::<(), Code>(())
    };
    tokio::select! {
        biased;
        _ = cancelled.wait() => {},
        _ = sleep_until(deadline) => {},
        result = ready => result?,
    }
    // Let an in-flight submit finish without delaying the reply: if the lane
    // refuses the insert, the submit still releases its routing admission.
    let jobs = guard.close()?.ok_or(Code::InternalError)?;
    let submit_failure = refusal.lock().unwrap().take();
    Ok(Snapshot {
        jobs,
        submit_failure,
    })
}
