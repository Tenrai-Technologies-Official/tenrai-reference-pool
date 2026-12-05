use std::{future::Future, time::Duration};
use tokio::{
    sync::{oneshot, watch},
    task::{AbortHandle, JoinHandle},
};

/// Owns only a fixed number of service jobs. Connection jobs belong to their listener JoinSet.
#[derive(Default)]
pub(crate) struct Group {
    handles: Vec<JoinHandle<()>>,
}
impl Group {
    pub(crate) fn push(&mut self, handle: JoinHandle<()>) {
        self.handles.push(handle);
    }
    pub(crate) fn extend(&mut self, handles: Vec<JoinHandle<()>>) {
        self.handles.extend(handles);
    }
    pub(crate) async fn join(&mut self) {
        for handle in &mut self.handles {
            if let Err(error) = handle.await {
                tracing::warn!("pool background task stopped: {error}");
            }
        }
        self.handles.clear();
    }
}
impl Drop for Group {
    fn drop(&mut self) {
        for handle in &self.handles {
            handle.abort();
        }
    }
}

pub(crate) fn spawn(
    shutdown: watch::Receiver<bool>,
    task: impl Future<Output = ()> + Send + 'static,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        tokio::select! {biased;_ = stopped(shutdown)=>{},_ = task=>{}}
    })
}
async fn stopped(mut shutdown: watch::Receiver<bool>) {
    loop {
        if *shutdown.borrow() {
            return;
        }
        if shutdown.changed().await.is_err() {
            return;
        }
    }
}

/// A job that watches the stop signal itself and is not dropped when it fires.
pub(crate) struct Graceful {
    abort: AbortHandle,
    done: oneshot::Receiver<()>,
}

pub(crate) fn spawn_graceful(
    task: impl Future<Output = ()> + Send + 'static,
) -> (JoinHandle<()>, Graceful) {
    let (finished, done) = oneshot::channel();
    let handle = tokio::spawn(async move {
        task.await;
        let _ = finished.send(());
    });
    let abort = handle.abort_handle();
    (handle, Graceful { abort, done })
}

impl Graceful {
    /// Waits up to `limit` for the job to end, then aborts it. False if it had to be aborted.
    pub(crate) async fn finish(self, limit: Duration) -> bool {
        if tokio::time::timeout(limit, self.done).await.is_ok() {
            return true;
        }
        self.abort.abort();
        false
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    };
    struct Dropped(Arc<AtomicBool>);
    impl Drop for Dropped {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }
    #[tokio::test]
    async fn an_idle_background_job_is_dropped_and_joined_on_stop() {
        let (sender, receiver) = watch::channel(false);
        let dropped = Arc::new(AtomicBool::new(false));
        let flag = Arc::clone(&dropped);
        let (started, ready) = tokio::sync::oneshot::channel();
        let mut group = Group::default();
        group.push(spawn(receiver, async move {
            let _guard = Dropped(flag);
            let _ = started.send(());
            std::future::pending::<()>().await;
        }));
        ready.await.unwrap();
        sender.send(true).unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(1), group.join())
            .await
            .unwrap();
        assert!(dropped.load(Ordering::SeqCst));
    }

    #[tokio::test]
    async fn a_graceful_job_finishes_its_step_after_the_stop() {
        let (sender, mut receiver) = watch::channel(false);
        let finished = Arc::new(AtomicBool::new(false));
        let flag = Arc::clone(&finished);
        let (started, ready) = tokio::sync::oneshot::channel();
        let mut group = Group::default();
        let (handle, job) = spawn_graceful(async move {
            let _ = started.send(());
            let _ = receiver.changed().await;
            tokio::time::sleep(Duration::from_millis(50)).await;
            flag.store(true, Ordering::SeqCst);
        });
        group.push(handle);
        ready.await.unwrap();
        sender.send(true).unwrap();
        assert!(job.finish(Duration::from_secs(5)).await);
        group.join().await;
        assert!(finished.load(Ordering::SeqCst));
    }

    #[tokio::test]
    async fn a_graceful_job_is_aborted_after_its_limit() {
        let dropped = Arc::new(AtomicBool::new(false));
        let flag = Arc::clone(&dropped);
        let mut group = Group::default();
        let (handle, job) = spawn_graceful(async move {
            let _guard = Dropped(flag);
            std::future::pending::<()>().await;
        });
        group.push(handle);
        assert!(!job.finish(Duration::from_millis(50)).await);
        tokio::time::timeout(Duration::from_secs(1), group.join())
            .await
            .unwrap();
        assert!(dropped.load(Ordering::SeqCst));
    }
}
