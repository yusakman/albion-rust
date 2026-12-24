//! Background media fetch worker for the desktop view (icons + item names).
//!
//! One blocking HTTP client and a small pool of worker threads serve both
//! caches, so a 200-row search no longer spawns 200 threads and 200 TLS
//! clients. Requests are deduplicated by key and PNG decoding happens on the
//! worker thread; the UI thread only uploads the finished `ColorImage` to
//! egui once per frame.
//!
//! In the lightweight build (`desktop-lite`) the `media` feature is off: no
//! worker threads, no HTTP client, no image decoding. The caches are inert and
//! only the shared result types remain so `app.rs` compiles unchanged.

#[cfg(not(feature = "media"))]
use std::sync::mpsc::Receiver;

use eframe::egui;

/// A finished fetch: which cache it belongs to, the original item id/key, and
/// the payload already decoded off the UI thread.
#[derive(Debug)]
pub enum MediaResult {
    Icon {
        key: String,
        image: Option<egui::ColorImage>,
    },
    Name {
        id: String,
        name: Option<String>,
    },
}

#[cfg(feature = "media")]
pub use live::{MediaReceiver, MediaSender, media_channel, shared_client};

/// Inert handle used when icons/names are compiled out.
#[cfg(not(feature = "media"))]
#[derive(Debug, Clone, Default)]
pub struct MediaSender;

#[cfg(not(feature = "media"))]
impl MediaSender {
    /// Never schedules anything: both caches are inert.
    pub fn forget(&self, _key: &str) {}
}

/// Nothing is ever fetched in the lightweight build.
#[cfg(not(feature = "media"))]
#[derive(Debug, Default)]
pub struct MediaReceiver {
    _never: Option<Receiver<MediaResult>>,
}

#[cfg(not(feature = "media"))]
impl MediaReceiver {
    pub fn drain(&self) -> Vec<MediaResult> {
        Vec::new()
    }
}

#[cfg(not(feature = "media"))]
pub fn media_channel() -> (MediaSender, MediaReceiver) {
    (MediaSender, MediaReceiver::default())
}

#[cfg(feature = "media")]
mod live {
    use super::MediaResult;
    #[cfg(test)]
    use eframe::egui;
    use std::collections::{HashSet, VecDeque};
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::mpsc::{Receiver, Sender, channel};
    use std::sync::{Arc, Condvar, Mutex, OnceLock};
    use std::time::Duration;

    /// Number of worker threads serving both caches.
    const WORKERS: usize = 2;

    type Job = Box<dyn FnOnce() -> MediaResult + Send + 'static>;

    /// Shared request handle for both caches. Cloning is cheap; every clone
    /// feeds the same queue and worker pool.
    pub struct MediaSender {
        queue: Arc<Queue>,
    }

    impl Clone for MediaSender {
        fn clone(&self) -> Self {
            Self {
                queue: Arc::clone(&self.queue),
            }
        }
    }

    impl std::fmt::Debug for MediaSender {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.debug_struct("MediaSender")
                .field("pending", &self.queue.pending())
                .finish()
        }
    }

    impl MediaSender {
        /// Schedules `job` unless `key` is already queued or running.
        pub fn request(&self, key: String, job: Job) {
            let mut state = self.queue.state.lock().unwrap_or_else(|e| e.into_inner());
            if !state.keys.insert(key.clone()) {
                return;
            }
            state.requests.push_back((key, job));
            drop(state);
            self.queue.changed.notify_one();
        }

        /// Forgets a key so a later attempt can retry it.
        pub fn forget(&self, key: &str) {
            self.queue
                .state
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .keys
                .remove(key);
        }

        /// True while any request is queued or running.
        #[allow(dead_code)]
        pub fn is_busy(&self) -> bool {
            self.queue.pending() > 0
        }
    }

    /// Creates the shared worker pool and a receiver for completed results.
    pub fn media_channel() -> (MediaSender, MediaReceiver) {
        let queue = Arc::new(Queue {
            state: Mutex::new(QueueState::default()),
            changed: Condvar::new(),
        });
        let (tx, rx) = channel();
        let closed = Arc::new(AtomicBool::new(false));
        for _ in 0..WORKERS {
            let queue = Arc::clone(&queue);
            let tx = tx.clone();
            let closed = Arc::clone(&closed);
            std::thread::spawn(move || worker_loop(&queue, &tx, &closed));
        }
        (
            MediaSender {
                queue: Arc::clone(&queue),
            },
            MediaReceiver { rx, closed, queue },
        )
    }

    /// Owns the result channel; dropping it stops the workers.
    pub struct MediaReceiver {
        rx: Receiver<MediaResult>,
        closed: Arc<AtomicBool>,
        queue: Arc<Queue>,
    }

    impl std::fmt::Debug for MediaReceiver {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.debug_struct("MediaReceiver").finish_non_exhaustive()
        }
    }

    impl MediaReceiver {
        /// Non-blocking drain of completed results; invoke once per frame.
        ///
        /// A queued key is released here (not when the job finishes) so
        /// duplicate requests pushed before the UI has consumed the result are
        /// still deduped.
        pub fn drain(&self) -> Vec<MediaResult> {
            let mut out = Vec::new();
            while let Ok(result) = self.rx.try_recv() {
                out.push(result);
            }
            if !out.is_empty() {
                let mut state = self.queue.state.lock().unwrap_or_else(|e| e.into_inner());
                for result in &out {
                    state.keys.remove(&result.queue_key());
                }
                drop(state);
                self.queue.changed.notify_all();
            }
            out
        }
    }

    impl MediaResult {
        fn queue_key(&self) -> String {
            match self {
                Self::Icon { key, .. } => format!("icon:{key}"),
                Self::Name { id, .. } => format!("name:{id}"),
            }
        }
    }

    impl Drop for MediaReceiver {
        fn drop(&mut self) {
            self.closed.store(true, Ordering::Relaxed);
        }
    }

    #[derive(Debug)]
    struct Queue {
        state: Mutex<QueueState>,
        changed: Condvar,
    }

    #[derive(Default)]
    struct QueueState {
        requests: VecDeque<(String, Job)>,
        keys: HashSet<String>,
    }

    impl std::fmt::Debug for QueueState {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.debug_struct("QueueState")
                .field("requests", &self.requests.len())
                .field("keys", &self.keys.len())
                .finish()
        }
    }

    impl Queue {
        fn pending(&self) -> usize {
            let state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            state.requests.len() + state.keys.len()
        }
    }

    fn worker_loop(queue: &Arc<Queue>, tx: &Sender<MediaResult>, closed: &Arc<AtomicBool>) {
        loop {
            let next = {
                let mut state = queue.state.lock().unwrap_or_else(|e| e.into_inner());
                loop {
                    if closed.load(Ordering::Relaxed) {
                        return;
                    }
                    if let Some(item) = state.requests.pop_front() {
                        break Some(item);
                    }
                    let (guard, _) = queue
                        .changed
                        .wait_timeout(state, Duration::from_millis(100))
                        .unwrap_or_else(|e| e.into_inner());
                    state = guard;
                }
            };
            let Some((_key, job)) = next else {
                continue;
            };
            let result = job();
            let _ = tx.send(result);
        }
    }

    /// The single shared HTTP client reused by every media fetch.
    pub fn shared_client() -> Option<reqwest::blocking::Client> {
        static CLIENT: OnceLock<Option<reqwest::blocking::Client>> = OnceLock::new();
        CLIENT
            .get_or_init(|| {
                reqwest::blocking::Client::builder()
                    .timeout(Duration::from_secs(10))
                    .build()
                    .ok()
            })
            .clone()
    }

    #[cfg(test)]
    mod tests {
        use super::*;
        use std::sync::atomic::AtomicUsize;

        fn wait_for_count(
            receiver: &MediaReceiver,
            count: usize,
            timeout: Duration,
        ) -> Vec<MediaResult> {
            let deadline = std::time::Instant::now() + timeout;
            let mut out = Vec::new();
            while std::time::Instant::now() < deadline {
                out.extend(receiver.drain());
                if out.len() >= count {
                    break;
                }
                std::thread::sleep(Duration::from_millis(5));
            }
            out
        }

        #[test]
        fn duplicate_keys_are_fetched_once() {
            let (sender, receiver) = media_channel();
            let calls = Arc::new(AtomicUsize::new(0));
            for _ in 0..5 {
                let calls = Arc::clone(&calls);
                sender.request(
                    "icon:T4_BAG|1|0".to_string(),
                    Box::new(move || {
                        calls.fetch_add(1, Ordering::SeqCst);
                        MediaResult::Icon {
                            key: "T4_BAG|1|0".to_string(),
                            image: None,
                        }
                    }),
                );
            }
            let results = wait_for_count(&receiver, 1, Duration::from_secs(5));
            assert_eq!(results.len(), 1);
            assert_eq!(calls.load(Ordering::SeqCst), 1);
        }

        #[test]
        fn fetch_runs_off_the_calling_thread_and_returns_payload() {
            let (sender, receiver) = media_channel();
            let caller = std::thread::current().id();
            sender.request(
                "icon:T4_BAG|1|0".to_string(),
                Box::new(move || MediaResult::Icon {
                    key: "T4_BAG|1|0".to_string(),
                    image: (std::thread::current().id() != caller)
                        .then(|| egui::ColorImage::new([1, 1], vec![egui::Color32::WHITE])),
                }),
            );
            let results = wait_for_count(&receiver, 1, Duration::from_secs(5));
            assert_eq!(results.len(), 1);
            assert!(matches!(
                &results[0],
                MediaResult::Icon { image: Some(_), .. }
            ));
        }

        #[test]
        fn forget_allows_retry_after_a_failed_key() {
            let (sender, receiver) = media_channel();
            sender.request(
                "name:T4_BAG".to_string(),
                Box::new(|| MediaResult::Name {
                    id: "T4_BAG".to_string(),
                    name: None,
                }),
            );
            let results = wait_for_count(&receiver, 1, Duration::from_secs(5));
            assert_eq!(results.len(), 1);
            sender.forget("name:T4_BAG");
            sender.request(
                "name:T4_BAG".to_string(),
                Box::new(|| MediaResult::Name {
                    id: "T4_BAG".to_string(),
                    name: Some("Bag".to_string()),
                }),
            );
            let retried = wait_for_count(&receiver, 1, Duration::from_secs(5));
            assert_eq!(retried.len(), 1);
            assert!(matches!(
                &retried[0],
                MediaResult::Name { name: Some(name), .. } if name == "Bag"
            ));
        }
    }
}
