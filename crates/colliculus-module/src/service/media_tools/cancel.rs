use cortexkit_role_media::jobs::CancelRequest;
use serde_json::Value;
use subc_protocol::ErrorBody;

use super::restart::Child;
use super::{
    admission::{MediaTools, Subject},
    codes::Code,
    delivery::abandon,
    store::{Status, Task},
};
use colliculus_core::jobs::TOOL_PRINCIPAL;

impl MediaTools {
    pub(super) async fn cancel(&self, owner: &Subject, task: Task) -> Result<Value, ErrorBody> {
        let _gate = self.actions.lock().await;
        loop {
            let mut current = self.owned(owner, &task.id)?;
            match current.status {
                Status::Accepted | Status::WaitingApproval => {
                    current.end(Status::Cancelled, None, self.clock.now_ms());
                    if !self.tasks.save(&mut current)? {
                        continue;
                    }
                    self.settle_terminal(&mut current).await?;
                }
                Status::Running => {
                    if !current.run.cancel_decided && !current.run.gone {
                        current.run.cancel_decided = true;
                        if !self.tasks.save(&mut current)? {
                            continue;
                        }
                    }
                    self.finish_stop(&mut current).await?;
                }
                _ => {}
            }
            return Ok(current.reply());
        }
    }

    pub(super) async fn mark_gone(&self, task: &mut Task) -> Result<(), Code> {
        task.run.gone = true;
        abandon(task, "scope_unavailable");
        // Keep the child ids until cancellation is complete so recovery can
        // stop the same jobs if the process exits during this loop.
        if !self.tasks.save(task)? {
            return Ok(());
        }
        self.finish_stop(task).await
    }

    pub(super) async fn finish_stop(&self, task: &mut Task) -> Result<(), Code> {
        if let Some(lane) = &self.lane {
            // Look up every id, including children inserted before a lost reply.
            // Use the managed lane so it also cancels the vendor request.
            for child in lane.children(task)? {
                if let Child::Live(id) = child {
                    lane.managed
                        .cancel(TOOL_PRINCIPAL, CancelRequest::new(id))
                        .await
                        .map_err(|_| Code::TaskUnavailable)?;
                }
            }
        }
        let (status, code) = if task.run.gone {
            task.run.checked = None;
            (Status::Failed, Some(Code::ScopeUnavailable))
        } else {
            (Status::Cancelled, None)
        };
        self.finish_task(task, status, code).await
    }
}
