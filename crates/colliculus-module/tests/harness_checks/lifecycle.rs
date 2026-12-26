use super::*;
use std::sync::atomic::{AtomicUsize, Ordering};
use subc_client_rs::HandlerOutcome;
use tokio::{sync::Notify, task::JoinHandle};

#[derive(Default)]
struct Lifecycle {
    next_id: AtomicUsize,
    events: Mutex<Vec<String>>,
    writes: Mutex<Vec<usize>>,
    release: Notify,
}

struct TaskOwner {
    id: usize,
    state: Arc<Lifecycle>,
    tasks: Mutex<Vec<JoinHandle<()>>>,
}

struct TaskGuard(usize, Arc<Lifecycle>);
impl Drop for TaskGuard {
    fn drop(&mut self) {
        self.1
            .events
            .lock()
            .unwrap()
            .push(format!("task dropped {}", self.0));
    }
}

#[async_trait]
impl JobService for TaskOwner {
    async fn startup(&self) -> Result<(), Refusal> {
        self.state
            .events
            .lock()
            .unwrap()
            .push(format!("startup {}", self.id));
        let entered = Arc::new(Notify::new());
        let task = tokio::spawn({
            let entered = entered.clone();
            let state = self.state.clone();
            let id = self.id;
            async move {
                let _guard = TaskGuard(id, state.clone());
                let released = state.release.notified();
                tokio::pin!(released);
                released.as_mut().enable();
                entered.notify_one();
                released.await;
                state.writes.lock().unwrap().push(id);
            }
        });
        self.tasks.lock().unwrap().push(task);
        entered.notified().await;
        Ok(())
    }
    async fn shutdown(&self) -> Result<(), Refusal> {
        let tasks = std::mem::take(&mut *self.tasks.lock().unwrap());
        for task in &tasks {
            task.abort();
        }
        for task in tasks {
            let _ = task.await;
        }
        self.state
            .events
            .lock()
            .unwrap()
            .push(format!("shutdown {}", self.id));
        Ok(())
    }
}

#[tokio::test]
async fn restart_joins_old_tasks_before_replacement_startup() {
    let state = Arc::new(Lifecycle::default());
    let subject = Harness::with_factory(Arc::new({
        let state = state.clone();
        move |fixtures| {
            let mut services = empty_services(fixtures);
            let id = state.next_id.fetch_add(1, Ordering::SeqCst) + 1;
            services.jobs = Arc::new(TaskOwner {
                id,
                state: state.clone(),
                tasks: Mutex::default(),
            });
            services
        }
    }))
    .await
    .unwrap();
    let old_handler = subject.handler().await;
    subject.restart().await.unwrap();
    assert_eq!(
        *state.events.lock().unwrap(),
        ["startup 1", "task dropped 1", "shutdown 1", "startup 2"]
    );
    assert!(matches!(
        old_handler
            .request_as("alice", br#"{"method":"role.describe"}"#)
            .await,
        HandlerOutcome::ErrorWithDetail { .. }
    ));
    state.release.notify_waiters();
    tokio::task::yield_now().await;
    assert_eq!(*state.writes.lock().unwrap(), [2]);
    subject.restart().await.unwrap();
    assert!(state
        .events
        .lock()
        .unwrap()
        .windows(2)
        .any(|events| events == ["shutdown 2", "startup 3"]));
    subject.shutdown().await.unwrap();
}
