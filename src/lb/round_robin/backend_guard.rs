use super::RoundRobin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

pub struct BackendGuard {
    lb: Arc<RoundRobin>,
    index: usize,
    probe: bool,
    completed: AtomicBool,
}

impl BackendGuard {
    pub(super) fn new(lb: &Arc<RoundRobin>, index: usize, probe: bool) -> Self {
        lb.active[index].fetch_add(1, Ordering::Relaxed);
        Self {
            lb: Arc::clone(lb),
            index,
            probe,
            completed: AtomicBool::new(false),
        }
    }

    pub fn is_probe(&self) -> bool {
        self.probe
    }

    pub fn record_success(&self) {
        if self.probe && self.completed.swap(true, Ordering::Relaxed) {
            return;
        }
        self.lb.record_success(self.index, self.probe);
    }

    pub fn record_failure(&self) {
        if self.probe && self.completed.swap(true, Ordering::Relaxed) {
            return;
        }
        self.lb.record_failure(self.index, self.probe);
    }
}

impl Drop for BackendGuard {
    fn drop(&mut self) {
        if self.probe && !self.completed.load(Ordering::Relaxed) {
            self.lb.record_failure(self.index, true);
        }
        self.lb.active[self.index].fetch_sub(1, Ordering::Relaxed);
    }
}
