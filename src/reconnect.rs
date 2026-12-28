use crate::cancel::Cancel;
use crate::error::{PeerError, PeerResult};
use std::future::Future;
use std::time::Duration;
use tokio::time::sleep;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReconnectConfig {
    pub base_delay: Duration,
    pub max_delay: Duration,
    pub max_attempts: Option<u32>,
    pub stable_after: Option<Duration>,
}

impl Default for ReconnectConfig {
    fn default() -> Self {
        Self {
            base_delay: Duration::from_millis(250),
            max_delay: Duration::from_secs(30),
            max_attempts: None,
            stable_after: None,
        }
    }
}

impl ReconnectConfig {
    pub fn validate(&self) -> PeerResult<()> {
        if self.base_delay.is_zero() || self.max_delay.is_zero() {
            return Err(PeerError::InvalidLimit(
                "reconnect delays must be greater than zero".to_string(),
            ));
        }
        if self.base_delay > self.max_delay {
            return Err(PeerError::InvalidLimit(
                "reconnect base delay exceeds max delay".to_string(),
            ));
        }
        if self.max_attempts == Some(0) {
            return Err(PeerError::InvalidLimit(
                "reconnect max attempts must be greater than zero".to_string(),
            ));
        }
        Ok(())
    }

    pub fn delay_for_attempt(&self, attempt: u32) -> Duration {
        let shift = attempt.min(62);
        let multiplier = 1_u64.checked_shl(shift).unwrap_or(u64::MAX);
        let millis = self
            .base_delay
            .as_millis()
            .saturating_mul(multiplier as u128);
        let delay = Duration::from_millis(millis.min(u64::MAX as u128) as u64);
        delay.min(self.max_delay)
    }
}

#[derive(Debug, Clone)]
pub struct ReconnectBackoff {
    config: ReconnectConfig,
    attempts: u32,
}

impl ReconnectBackoff {
    pub fn new(config: ReconnectConfig) -> PeerResult<Self> {
        config.validate()?;
        Ok(Self {
            config,
            attempts: 0,
        })
    }

    pub fn attempts(&self) -> u32 {
        self.attempts
    }

    pub fn config(&self) -> &ReconnectConfig {
        &self.config
    }

    pub fn reset(&mut self) {
        self.attempts = 0;
    }

    pub fn record_active(&mut self, active: Duration) {
        if self
            .config
            .stable_after
            .is_some_and(|threshold| active >= threshold)
        {
            self.attempts = 0;
        }
    }

    pub fn next_delay(&mut self, active: Duration) -> Option<Duration> {
        self.record_active(active);
        if self
            .config
            .max_attempts
            .is_some_and(|maximum| self.attempts.saturating_add(1) >= maximum)
        {
            return None;
        }
        let delay = self.config.delay_for_attempt(self.attempts);
        self.attempts = self.attempts.saturating_add(1);
        Some(delay)
    }
}

pub async fn retry_with_backoff<T, F, Fut>(
    config: ReconnectConfig,
    cancel: Cancel,
    mut connect: F,
) -> PeerResult<T>
where
    F: FnMut(u32) -> Fut,
    Fut: Future<Output = PeerResult<T>>,
{
    let mut backoff = ReconnectBackoff::new(config)?;
    loop {
        cancel.check()?;
        let attempt = backoff.attempts();
        let error = match tokio::select! {
            biased;
            _ = cancel.cancelled() => return Err(PeerError::Cancelled),
            result = connect(attempt) => result,
        } {
            Ok(value) => return Ok(value),
            Err(error) => error,
        };
        let Some(delay) = backoff.next_delay(Duration::ZERO) else {
            return Err(error);
        };
        tokio::select! {
            biased;
            _ = cancel.cancelled() => return Err(PeerError::Cancelled),
            _ = sleep(delay) => (),
        }
    }
}
