use crate::error::PeerResult;
use std::future::Future;
use std::sync::Arc;
use tokio::sync::watch;

#[derive(Clone)]
pub struct Cancel {
    sender: Arc<watch::Sender<bool>>,
}

impl Cancel {
    pub fn new() -> Self {
        let (sender, _) = watch::channel(false);
        Self {
            sender: Arc::new(sender),
        }
    }

    pub fn cancel(&self) {
        self.sender.send_replace(true);
    }

    pub fn is_cancelled(&self) -> bool {
        *self.sender.borrow()
    }

    pub async fn cancelled(&self) {
        if self.is_cancelled() {
            return;
        }
        let mut receiver = self.sender.subscribe();
        let _ = receiver.wait_for(|value| *value).await;
    }

    pub fn check(&self) -> PeerResult<()> {
        if self.is_cancelled() {
            Err(crate::error::PeerError::Cancelled)
        } else {
            Ok(())
        }
    }

    pub async fn run_until<F: Future>(&self, future: F) -> PeerResult<F::Output> {
        tokio::select! {
            biased;
            _ = self.cancelled() => Err(crate::error::PeerError::Cancelled),
            output = future => Ok(output),
        }
    }
}

impl Default for Cancel {
    fn default() -> Self {
        Self::new()
    }
}

impl std::fmt::Debug for Cancel {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("Cancel")
            .field("cancelled", &self.is_cancelled())
            .finish()
    }
}
