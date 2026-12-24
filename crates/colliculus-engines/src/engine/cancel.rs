use std::{future::Future, pin::Pin, sync::Mutex};

use cortexkit_tls::Fault;

#[derive(Debug)]
pub enum CancelError {
    Refused,
    /// With the reason for the log, if it's known why the provider wasn't reached.
    Unavailable(Option<Fault>),
    Status(u16),
}

type Work = Pin<Box<dyn Future<Output = Result<(), CancelError>> + Send>>;

/// A queued vendor request can leave one unpolled cancel operation for its attempt owner.
/// Taking the work transfers ownership of any credential it holds.
#[derive(Default)]
pub struct CancelSlot(Mutex<Option<Work>>);

impl CancelSlot {
    pub fn register(&self, work: impl Future<Output = Result<(), CancelError>> + Send + 'static) {
        *self.0.lock().unwrap() = Some(Box::pin(work));
    }

    pub fn take(&self) -> Option<Work> {
        self.0.lock().unwrap().take()
    }
}
