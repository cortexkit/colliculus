use std::{
    future::Future,
    pin::Pin,
    sync::{Arc, Mutex, MutexGuard},
    task::{Context, Poll, Wake, Waker},
};
use tokio::sync::Notify;

/// How far one dispatched attempt has got. The lane creates it before the task
/// that runs the attempt, and everyone who waits for the attempt holds it. So a
/// waiter never has to tell a task that hasn't run yet from one that is gone.
pub struct Attempt {
    job_id: String,
    state: Mutex<State>,
    changed: Notify,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Progress {
    /// Not polled yet, being polled, or woken to be polled again.
    Running,
    /// Waiting for something outside the attempt.
    Paused,
    /// Stopped halfway. The runner still has to finish what it left open.
    Aborted,
    Ended,
}

#[derive(Default)]
struct State {
    phase: Phase,
    polled: bool,
    paused: bool,
    wakes: u64,
    joined: bool,
}

#[derive(Default, PartialEq)]
enum Phase {
    #[default]
    Live,
    Aborted,
    CleaningUp,
    Ended,
}

impl State {
    fn progress(&self) -> Progress {
        match self.phase {
            Phase::Live if self.paused => Progress::Paused,
            Phase::Live => Progress::Running,
            Phase::Aborted | Phase::CleaningUp => Progress::Aborted,
            Phase::Ended => Progress::Ended,
        }
    }
}

impl Attempt {
    pub fn new(job_id: String) -> Arc<Self> {
        Arc::new(Self {
            job_id,
            state: Mutex::default(),
            changed: Notify::new(),
        })
    }

    pub fn job_id(&self) -> &str {
        &self.job_id
    }

    pub fn progress(&self) -> Progress {
        self.state().progress()
    }

    /// Wait for a moment at which none of these attempts is running, and return
    /// how far each of them is then.
    pub async fn rest(attempts: &[Arc<Self>]) -> Vec<Progress> {
        let look = || -> Vec<_> {
            attempts
                .iter()
                .map(|attempt| {
                    let state = attempt.state();
                    (state.progress(), state.wakes)
                })
                .collect()
        };
        loop {
            for attempt in attempts {
                attempt
                    .until(|state| (state.progress() != Progress::Running).then_some(()))
                    .await;
            }
            // An attempt can wake another one that was already looked at. If
            // nothing changed between two looks, all of them rested in between.
            let seen = look();
            if seen
                .iter()
                .all(|(progress, _)| *progress != Progress::Running)
                && seen == look()
            {
                return seen.into_iter().map(|(progress, _)| progress).collect();
            }
        }
    }

    /// Take over an aborted attempt, or wait for the caller that already has.
    /// `None` means that the attempt has ended and nothing is left to do.
    pub async fn clean_up(self: &Arc<Self>) -> Option<Cleanup> {
        let taken = self
            .until(|state| match state.phase {
                Phase::Aborted => {
                    state.phase = Phase::CleaningUp;
                    Some(true)
                }
                Phase::Ended => Some(false),
                Phase::Live | Phase::CleaningUp => None,
            })
            .await;
        taken.then(|| Cleanup(self.clone()))
    }

    /// Whether the attempt has run at all. One that is stopped before that leaves
    /// nothing open that its runner knows of.
    pub(super) fn began(&self) -> bool {
        self.state().polled
    }

    /// Wait until the attempt's task is gone, with everything it held.
    pub async fn joined(&self) {
        self.until(|state| state.joined.then_some(())).await;
    }

    pub(super) fn mark_joined(&self) {
        self.state().joined = true;
        self.changed.notify_waiters();
    }

    /// Record the progress of this future, which runs the attempt. If it is
    /// dropped before its first poll, the attempt has ended: it did nothing.
    pub(super) fn track<F: Future>(self: &Arc<Self>, future: F) -> Tracked<F> {
        Tracked {
            future: Box::pin(future),
            attempt: self.clone(),
        }
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap()
    }

    async fn until<T>(&self, mut look: impl FnMut(&mut State) -> Option<T>) -> T {
        loop {
            let changed = self.changed.notified();
            let found = look(&mut self.state());
            if let Some(found) = found {
                return found;
            }
            changed.await;
        }
    }
}

/// The sole right to finish what an aborted attempt left open. A caller that
/// stops halfway gives it back by dropping it, so that the next one goes on.
pub struct Cleanup(Arc<Attempt>);

impl Cleanup {
    pub fn finish(self) {
        self.0.state().phase = Phase::Ended;
    }
}

impl Drop for Cleanup {
    fn drop(&mut self) {
        {
            let mut state = self.0.state();
            if state.phase == Phase::CleaningUp {
                state.phase = Phase::Aborted;
            }
        }
        self.0.changed.notify_waiters();
    }
}

struct Signal {
    attempt: Arc<Attempt>,
    parent: Waker,
}

impl Wake for Signal {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }
    fn wake_by_ref(self: &Arc<Self>) {
        {
            let mut state = self.attempt.state();
            state.wakes = state.wakes.wrapping_add(1);
            state.paused = false;
        }
        self.attempt.changed.notify_waiters();
        self.parent.wake_by_ref();
    }
}

/// A wake ends the pause before the executor polls again. So a clock that tests
/// move by hand can tell an attempt that waits from one that is about to run.
pub(super) struct Tracked<F> {
    future: Pin<Box<F>>,
    attempt: Arc<Attempt>,
}

impl<F: Future> Future for Tracked<F> {
    type Output = F::Output;
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let wakes = {
            let mut state = this.attempt.state();
            state.polled = true;
            state.wakes
        };
        let waker = Waker::from(Arc::new(Signal {
            attempt: this.attempt.clone(),
            parent: cx.waker().clone(),
        }));
        let result = this.future.as_mut().poll(&mut Context::from_waker(&waker));
        {
            let mut state = this.attempt.state();
            if result.is_ready() {
                state.phase = Phase::Ended;
            } else if state.wakes == wakes {
                state.paused = true;
            }
        }
        this.attempt.changed.notify_waiters();
        result
    }
}

impl<F> Drop for Tracked<F> {
    fn drop(&mut self) {
        {
            let mut state = self.attempt.state();
            if state.phase == Phase::Live {
                state.phase = if state.polled {
                    Phase::Aborted
                } else {
                    Phase::Ended
                };
            }
        }
        self.attempt.changed.notify_waiters();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn pending<F: Future>(mut future: Pin<&mut F>) {
        std::future::poll_fn(|cx| {
            assert!(future.as_mut().poll(cx).is_pending());
            Poll::Ready(())
        })
        .await;
    }

    #[tokio::test]
    async fn an_attempt_dropped_before_its_first_poll_has_ended() {
        let attempt = Attempt::new("job".into());
        let work = attempt.track(std::future::pending::<()>());
        let attempts = [attempt.clone()];
        let mut rest = std::pin::pin!(Attempt::rest(&attempts));
        pending(rest.as_mut()).await;
        drop(work);
        assert_eq!(rest.await, [Progress::Ended]);
        assert!(attempt.clean_up().await.is_none());
    }

    #[tokio::test]
    async fn an_aborted_attempt_is_cleaned_up_by_one_caller_while_the_others_wait() {
        let attempt = Attempt::new("job".into());
        let mut work = Box::pin(attempt.track(std::future::pending::<()>()));
        pending(work.as_mut()).await;
        assert_eq!(attempt.progress(), Progress::Paused);
        drop(work);
        assert_eq!(attempt.progress(), Progress::Aborted);

        let first = attempt.clean_up().await.unwrap();
        let mut second = std::pin::pin!(attempt.clean_up());
        pending(second.as_mut()).await;
        // The first caller stops halfway, so the second one takes over.
        drop(first);
        let second = second.await.unwrap();
        let mut third = std::pin::pin!(attempt.clean_up());
        pending(third.as_mut()).await;
        second.finish();
        assert!(third.await.is_none());
        assert_eq!(attempt.progress(), Progress::Ended);
    }
}
