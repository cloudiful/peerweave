use std::collections::VecDeque;
use std::time::{Duration, Instant};

const WINDOW: Duration = Duration::from_secs(120);
const STABLE: Duration = Duration::from_secs(60);
const COOLDOWN: [u64; 4] = [300, 900, 1800, 3600];

#[derive(Default)]
pub struct Policy {
    failures: VecDeque<Instant>,
    polling: bool,
    retried_http: bool,
    pause: Option<Instant>,
}

impl Policy {
    pub fn polling(&self) -> bool {
        self.polling
    }

    pub fn remaining_pause(&self) -> Duration {
        self.pause.map_or(Duration::ZERO, |until| {
            until.saturating_duration_since(Instant::now())
        })
    }

    pub fn rate_limited(&mut self, retry_after: Duration, active: Option<Duration>) {
        self.pause = Instant::now().checked_add(retry_after);
        if self.polling && active.is_some_and(|age| age >= STABLE) {
            self.retried_http = false;
        }
    }

    pub fn websocket_failed(&mut self, allow_fallback: bool, active: Duration) -> bool {
        let now = Instant::now();
        if active >= STABLE {
            self.failures.clear();
            return false;
        }
        self.failures
            .retain(|when| now.duration_since(*when) < WINDOW);
        self.failures.push_back(now);
        if self.failures.len() > 5 {
            self.failures.pop_front();
        }
        if allow_fallback && self.failures.len() >= 3 {
            self.failures.clear();
            self.polling = true;
            return true;
        }
        false
    }

    pub fn polling_failed(&mut self, active: Option<Duration>) {
        self.polling = active.is_some_and(|age| !self.retried_http || age >= STABLE);
        self.retried_http = self.polling;
    }

    pub fn websocket_restored(&mut self) {
        self.polling = false;
        self.retried_http = false;
    }

    pub fn resume_delay(&self, backoff: impl FnOnce(u32) -> Duration) -> Duration {
        if self.failures.is_empty() {
            Duration::from_millis(250)
        } else {
            backoff(self.failures.len() as u32 - 1)
        }
    }
}

#[derive(Default)]
pub struct ProbeCooldown {
    attempt: usize,
    pause: Duration,
}

impl ProbeCooldown {
    pub fn delay(&self) -> Duration {
        Duration::from_secs(COOLDOWN[self.attempt]).max(self.pause)
    }

    pub fn advance(&mut self, retry_after: Option<Duration>) {
        self.attempt = (self.attempt + 1).min(COOLDOWN.len() - 1);
        if let Some(delay) = retry_after {
            self.pause = delay;
        }
    }
}
