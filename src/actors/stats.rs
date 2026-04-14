use riker::actors::*;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

/// Сообщение для обновления статистики.
#[derive(Debug, Clone)]
pub struct UpdateStats {
    pub success: bool,
}

/// Актор статистики.
pub struct StatsActor {
    total: Arc<AtomicUsize>,
    success: Arc<AtomicUsize>,
    failure: Arc<AtomicUsize>,
}

impl Default for StatsActor {
    fn default() -> Self {
        Self::new()
    }
}

impl Actor for StatsActor {
    type Msg = UpdateStats;

    fn recv(&mut self, _ctx: &Context<Self::Msg>, msg: Self::Msg, _sender: Sender) {
        self.total.fetch_add(1, Ordering::SeqCst);
        if msg.success {
            self.success.fetch_add(1, Ordering::SeqCst);
        } else {
            self.failure.fetch_add(1, Ordering::SeqCst);
        }

        // Периодически логируем, например, каждые 100 сообщений
        if self.total.load(Ordering::SeqCst) % 100 == 0 {
            self.log_stats();
        }
    }
}

impl StatsActor {
    pub fn new() -> Self {
        StatsActor {
            total: Arc::new(AtomicUsize::new(0)),
            success: Arc::new(AtomicUsize::new(0)),
            failure: Arc::new(AtomicUsize::new(0)),
        }
    }

    pub fn log_stats(&self) {
        let total = self.total.load(Ordering::SeqCst);
        let success = self.success.load(Ordering::SeqCst);
        let failure = self.failure.load(Ordering::SeqCst);
        log::info!("Stats: total={}, success={}, failure={}", total, success, failure);
    }
}
