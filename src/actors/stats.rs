use riker::actors::*;
use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

/// Сообщение для обновления статистики.
#[derive(Debug, Clone)]
pub struct UpdateStats {
    /// ID сработавшего правила (0 = no match/default, -1 = system like rtLoadRules)
    pub rule_id: i64,
}

/// Статистика по одному правилу.
struct RuleStats {
    count: AtomicUsize,
}

/// Актор статистики.
pub struct StatsActor {
    total: Arc<AtomicUsize>,
    /// Статистика по каждому правилу: rule_id -> RuleStats
    per_rule: HashMap<i64, Arc<RuleStats>>,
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

        // Обновляем статистику по правилу
        let rule_stats = self.per_rule
            .entry(msg.rule_id)
            .or_insert_with(|| Arc::new(RuleStats {
                count: AtomicUsize::new(0),
            }));
        rule_stats.count.fetch_add(1, Ordering::SeqCst);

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
            per_rule: HashMap::new(),
        }
    }

    pub fn log_stats(&self) {
        let total = self.total.load(Ordering::SeqCst);
        
        // Формируем строку с разбивкой по правилам
        let mut per_rule_parts = Vec::new();
        let mut rule_ids: Vec<i64> = self.per_rule.keys().cloned().collect();
        rule_ids.sort();
        
        for rule_id in rule_ids {
            if let Some(stats) = self.per_rule.get(&rule_id) {
                let count = stats.count.load(Ordering::SeqCst);
                if count > 0 {
                    per_rule_parts.push(format!("rule_{}={}", rule_id, count));
                }
            }
        }
        
        let per_rule_str = per_rule_parts.join(", ");
        if per_rule_str.is_empty() {
            log::info!("Stats: total={}", total);
        } else {
            log::info!("Stats: total={}, per_rule: {{{}}}", total, per_rule_str);
        }
    }
}
