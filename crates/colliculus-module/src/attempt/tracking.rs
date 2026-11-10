use std::{
    collections::BTreeMap,
    future::Future,
    pin::Pin,
    sync::{Arc, Mutex},
    task::{Context, Poll, Wake, Waker},
};
use tokio::sync::Notify;

#[derive(Default)]
pub(super) struct Progress {
    pub jobs: Mutex<BTreeMap<String, Activity>>,
    pub changed: Notify,
}

#[derive(Default)]
pub(super) struct Activity {
    pub epoch: u64,
    pub paused: bool,
    pub ended: bool,
    pub aborted: bool,
}

struct Signal {
    progress: Arc<Progress>,
    job: String,
    parent: Waker,
}

impl Wake for Signal {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }
    fn wake_by_ref(self: &Arc<Self>) {
        if let Some(state) = self.progress.jobs.lock().unwrap().get_mut(&self.job) {
            state.epoch = state.epoch.wrapping_add(1);
            state.paused = false;
        }
        self.progress.changed.notify_waiters();
        self.parent.wake_by_ref();
    }
}

/// A wake invalidates the paused snapshot before the executor polls again. The
/// injected-clock barrier can therefore distinguish a script pause from runnable work.
pub(super) struct Tracked<F> {
    pub future: Pin<Box<F>>,
    pub progress: Arc<Progress>,
    pub job: String,
}

impl<F: Future> Future for Tracked<F> {
    type Output = F::Output;
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let epoch = this
            .progress
            .jobs
            .lock()
            .unwrap()
            .get(&this.job)
            .unwrap()
            .epoch;
        let waker = Waker::from(Arc::new(Signal {
            progress: this.progress.clone(),
            job: this.job.clone(),
            parent: cx.waker().clone(),
        }));
        let result = this.future.as_mut().poll(&mut Context::from_waker(&waker));
        let mut jobs = this.progress.jobs.lock().unwrap();
        let state = jobs.get_mut(&this.job).unwrap();
        if result.is_ready() {
            state.ended = true;
        } else if state.epoch == epoch {
            state.paused = true;
        }
        drop(jobs);
        this.progress.changed.notify_waiters();
        result
    }
}

impl<F> Drop for Tracked<F> {
    fn drop(&mut self) {
        if let Some(state) = self.progress.jobs.lock().unwrap().get_mut(&self.job) {
            if !state.ended {
                state.aborted = true;
            }
        }
        self.progress.changed.notify_waiters();
    }
}
