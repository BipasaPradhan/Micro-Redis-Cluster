//! What a blocked client's task holds while it waits
use std::time::Duration;
use tokio::sync::oneshot;

use super::error::WrongType;
use crate::storage::waitlist::Delivery;

use super::{Db, Popped};

/// A client blocked in BLPOP/BRPOP
pub struct Waiter {
    db: Db,
    id: u64,
    timeout: Option<Duration>,
    receiver: oneshot::Receiver<Delivery>,
    registered: bool,
}

impl Waiter {
    pub(super) fn new(
        db: Db,
        id: u64,
        timeout: Option<Duration>,
        receiver: oneshot::Receiver<Delivery>,
    ) -> Self {
        Self {
            db,
            id,
            timeout,
            receiver,
            registered: true,
        }
    }

    /// Wait until client gets item or the timeout happens
    pub async fn wait(mut self) -> Result<Option<Popped>, WrongType> {
        let delivered = match self.timeout {
            None => (&mut self.receiver).await.ok(),
            Some(limit) => match tokio::time::timeout(limit, &mut self.receiver).await {
                Ok(result) => result.ok(),
                Err(_elapsed) => None,
            },
        };

        match delivered {
            Some(delivery) => {
                self.registered = false;
                delivery.map(Some)
            }
            None => self.give_up(),
        }
    }

    fn give_up(&mut self) -> Result<Option<Popped>, WrongType> {
        self.db.cancel_wait(self.id);
        self.registered = false;

        match self.receiver.try_recv() {
            Ok(delivery) => delivery.map(Some),
            Err(_nothing_sent) => Ok(None),
        }
    }
}

impl Drop for Waiter {
    fn drop(&mut self) {
        if self.registered {
            self.db.cancel_wait(self.id);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::End;
    use super::*;

    fn keys(names: &[&str]) -> Vec<Vec<u8>> {
        names.iter().map(|n| n.as_bytes().to_vec()).collect()
    }

    fn waiter(db: &Db, key: &str, timeout: Option<Duration>) -> Waiter {
        match db.pop_or_wait(&keys(&[key]), End::Left, timeout).unwrap() {
            super::super::PopOrWait::Wait(w) => w,
            super::super::PopOrWait::Popped(_) => panic!("expected to block"),
        }
    }

    #[tokio::test]
    async fn a_push_wakes_the_waiter() {
        let db = Db::new();
        let w = waiter(&db, "k", None);
        let task = tokio::spawn(w.wait());
        tokio::task::yield_now().await;
        db.push(b"k".to_vec(), keys(&["v"]), End::Right).unwrap();
        assert_eq!(
            task.await.unwrap(),
            Ok(Some((b"k".to_vec(), b"v".to_vec())))
        );
    }

    #[tokio::test]
    async fn timeout_returns_none_and_unregisters() {
        let db = Db::new();
        let w = waiter(&db, "k", Some(Duration::from_millis(20)));
        assert_eq!(w.wait().await, Ok(None));
        assert!(db.no_waiters());
        // A later push stays in the list instead of going to the timed-out client.
        assert_eq!(db.push(b"k".to_vec(), keys(&["v"]), End::Right), Ok(1));
        assert_eq!(db.list_contents(b"k"), Some(keys(&["v"])));
    }

    #[tokio::test]
    async fn item_delivered_just_before_giving_up_is_kept() {
        let db = Db::new();
        let mut w = waiter(&db, "k", None);
        db.push(b"k".to_vec(), keys(&["v"]), End::Right).unwrap(); // served, not yet received
        assert_eq!(w.give_up(), Ok(Some((b"k".to_vec(), b"v".to_vec()))));
        assert_eq!(db.list_contents(b"k"), None);
    }

    #[tokio::test]
    async fn wrongtype_delivered_just_before_giving_up_is_kept() {
        let db = Db::new();
        let mut w = waiter(&db, "k", None);
        db.set_string(b"k".to_vec(), b"now a string".to_vec());
        assert_eq!(w.give_up(), Err(WrongType));
    }

    #[tokio::test]
    async fn dropping_a_waiter_unregisters_it() {
        let db = Db::new();
        let w = waiter(&db, "k", None);
        drop(w); // e.g. the client disconnected
        assert!(db.no_waiters());
        assert_eq!(db.push(b"k".to_vec(), keys(&["v"]), End::Right), Ok(1));
        assert_eq!(db.list_contents(b"k"), Some(keys(&["v"])));
    }
}
