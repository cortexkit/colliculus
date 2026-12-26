//! What a stream has to tell its caller, kept until the caller's connection
//! takes it. If a caller falls far behind, new drafts replace older ones, so that
//! what waits for it can't grow without end.

use std::{
    collections::VecDeque,
    sync::{Arc, Mutex},
};

use cortexkit_role_media::streams::StreamEvent;
use tokio::sync::{mpsc::error::TryRecvError, Notify};

/// From this many unsent events on, a new draft replaces the one before it.
const FAR_BEHIND: usize = 32;

#[derive(Default)]
struct Shared {
    unsent: Mutex<Unsent>,
    changed: Notify,
}

#[derive(Default)]
struct Unsent {
    events: VecDeque<StreamEvent>,
    ended: bool,
}

pub(super) fn channel() -> (EventSender, StreamEvents) {
    let shared = Arc::new(Shared::default());
    (EventSender(shared.clone()), StreamEvents(shared))
}

/// Dropping it ends the events once the unsent ones are taken.
pub(super) struct EventSender(Arc<Shared>);

impl EventSender {
    pub fn send(&self, event: StreamEvent) {
        let mut unsent = self.0.unsent.lock().unwrap();
        // Every draft holds its segment's whole text so far. The drafts of a
        // segment come after the final of the one before and before its own
        // final, so an unsent draft of the same segment can only be the newest
        // unsent event.
        let superseded = unsent.events.len() >= FAR_BEHIND
            && matches!(
                (unsent.events.back(), &event),
                (
                    Some(StreamEvent::Partial { segment: old, .. }),
                    StreamEvent::Partial { segment: new, .. },
                ) if old == new
            );
        if superseded {
            unsent.events.pop_back();
        }
        unsent.events.push_back(event);
        drop(unsent);
        self.0.changed.notify_one();
    }
}

impl Drop for EventSender {
    fn drop(&mut self) {
        self.0.unsent.lock().unwrap().ended = true;
        self.0.changed.notify_one();
    }
}

/// The events of an open stream, in order.
pub struct StreamEvents(Arc<Shared>);

impl StreamEvents {
    /// The next event, or None after the last one. A cancelled wait loses nothing.
    pub async fn recv(&mut self) -> Option<StreamEvent> {
        loop {
            match self.try_recv() {
                Ok(event) => return Some(event),
                Err(TryRecvError::Disconnected) => return None,
                // A change between the look and the wait leaves a permit, so
                // the wait returns at once.
                Err(TryRecvError::Empty) => self.0.changed.notified().await,
            }
        }
    }

    pub fn try_recv(&mut self) -> Result<StreamEvent, TryRecvError> {
        let mut unsent = self.0.unsent.lock().unwrap();
        match unsent.events.pop_front() {
            Some(event) => Ok(event),
            None if unsent.ended => Err(TryRecvError::Disconnected),
            None => Err(TryRecvError::Empty),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cortexkit_role_media::streams::Segment;

    fn draft(segment: u64, text: &str) -> StreamEvent {
        StreamEvent::partial(segment, text.into())
    }

    fn last(segment: u64, text: &str) -> StreamEvent {
        StreamEvent::final_segment(Segment::new(segment, text.into(), vec![]))
    }

    #[tokio::test]
    async fn a_reader_far_behind_gets_the_newest_draft_and_every_final_in_order() {
        let (sender, mut events) = channel();
        let drafts: Vec<_> = (0..FAR_BEHIND)
            .map(|number| draft(0, &format!("a{number}")))
            .collect();
        for event in &drafts {
            sender.send(event.clone());
        }
        for event in [
            draft(0, "a b"),
            draft(0, "a b c"),
            last(0, "A b c."),
            last(1, ""),
            draft(2, "d"),
            draft(2, "d e"),
            last(2, "D e."),
            last(3, "F."),
            draft(4, "g"),
        ] {
            sender.send(event);
        }
        drop(sender);
        for event in &drafts[..FAR_BEHIND - 1] {
            assert_eq!(events.recv().await.as_ref(), Some(event));
        }
        for event in [
            draft(0, "a b c"),
            last(0, "A b c."),
            last(1, ""),
            draft(2, "d e"),
            last(2, "D e."),
            last(3, "F."),
            draft(4, "g"),
        ] {
            assert_eq!(events.recv().await, Some(event));
        }
        assert_eq!(events.recv().await, None);
        assert_eq!(events.try_recv(), Err(TryRecvError::Disconnected));
    }

    #[tokio::test]
    async fn a_waiting_reader_wakes_for_an_event_and_for_the_end() {
        let (sender, mut events) = channel();
        {
            let mut wait = std::pin::pin!(events.recv());
            assert!(futures_util::poll!(&mut wait).is_pending());
            sender.send(draft(0, "a"));
            assert_eq!(wait.await, Some(draft(0, "a")));
        }
        let mut wait = std::pin::pin!(events.recv());
        assert!(futures_util::poll!(&mut wait).is_pending());
        drop(sender);
        assert_eq!(wait.await, None);
    }
}
