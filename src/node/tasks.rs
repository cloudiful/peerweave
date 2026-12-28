use crate::cancel::Cancel;
use std::collections::HashMap;
use std::future::Future;
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::task::{Id, JoinSet};

pub(super) struct TaskEnd {
    pub(super) request_id: Option<u64>,
    pub(super) failed: bool,
}

pub(super) struct TaskRegistry {
    tasks: JoinSet<()>,
    controls: HashMap<u64, Cancel>,
    task_ids: HashMap<Id, u64>,
}

impl TaskRegistry {
    pub(super) fn new() -> Self {
        Self {
            tasks: JoinSet::new(),
            controls: HashMap::new(),
            task_ids: HashMap::new(),
        }
    }

    pub(super) fn len(&self) -> usize {
        self.controls.len()
    }

    pub(super) fn contains(&self, request_id: u64) -> bool {
        self.controls.contains_key(&request_id)
    }

    pub(super) fn spawn<F>(
        &mut self,
        request_id: u64,
        cancel: Cancel,
        future: F,
        in_flight: &AtomicUsize,
    ) where
        F: Future<Output = ()> + Send + 'static,
    {
        let abort = self.tasks.spawn(future);
        self.task_ids.insert(abort.id(), request_id);
        self.controls.insert(request_id, cancel);
        in_flight.fetch_add(1, Ordering::AcqRel);
    }

    pub(super) fn cancel(&self, request_id: u64) {
        if let Some(cancel) = self.controls.get(&request_id) {
            cancel.cancel();
        }
    }

    pub(super) async fn next(&mut self, in_flight: &AtomicUsize) -> Option<TaskEnd> {
        let (task_id, failed) = match self.tasks.join_next_with_id().await? {
            Ok((task_id, ())) => (task_id, false),
            Err(error) => (error.id(), true),
        };
        let request_id = self.task_ids.remove(&task_id);
        if let Some(request_id) = request_id {
            self.controls.remove(&request_id);
        }
        in_flight.fetch_sub(1, Ordering::AcqRel);
        Some(TaskEnd { request_id, failed })
    }

    pub(super) async fn abort_all_and_drain(&mut self, in_flight: &AtomicUsize) {
        self.tasks.abort_all();
        while self.tasks.join_next_with_id().await.is_some() {}
        self.controls.clear();
        self.task_ids.clear();
        in_flight.store(0, Ordering::Release);
    }
}
