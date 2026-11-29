use std::time::Duration;

use etcd_client::{WatchResponse, WatchStream};
use tokio::{
    sync::oneshot,
    time::{Instant, timeout},
};

use crate::ETCD_WATCH_IDLE_TIMEOUT;

const PROGRESS_INTERVAL: Duration = Duration::from_secs(18);
const PROGRESS_SEND_TIMEOUT: Duration = Duration::from_secs(2);

pub(crate) enum WatchPoll {
    Response(WatchResponse),
    Stopped,
    Closed,
    IdleTimeout,
    ProgressFailed,
}

pub(crate) struct WatchHeartbeat {
    last_response: Instant,
}

impl WatchHeartbeat {
    pub(crate) fn new() -> Self {
        Self {
            last_response: Instant::now(),
        }
    }

    pub(crate) async fn poll(
        &mut self,
        stream: &mut WatchStream,
        mut stop: Option<&mut oneshot::Receiver<()>>,
    ) -> WatchPoll {
        loop {
            let remaining = ETCD_WATCH_IDLE_TIMEOUT.saturating_sub(self.last_response.elapsed());
            if remaining.is_zero() {
                return WatchPoll::IdleTimeout;
            }
            let wait = remaining.min(PROGRESS_INTERVAL);
            let message = match stop.as_mut() {
                Some(stop) => tokio::select! {
                    _ = &mut **stop => return WatchPoll::Stopped,
                    result = timeout(wait, stream.message()) => result,
                },
                None => timeout(wait, stream.message()).await,
            };
            match message {
                Ok(Ok(Some(response))) => {
                    self.last_response = Instant::now();
                    return WatchPoll::Response(response);
                }
                Ok(Ok(None)) | Ok(Err(_)) => return WatchPoll::Closed,
                Err(_) if self.last_response.elapsed() >= ETCD_WATCH_IDLE_TIMEOUT => {
                    return WatchPoll::IdleTimeout;
                }
                Err(_) => {
                    let sent = match stop.as_mut() {
                        Some(stop) => tokio::select! {
                            _ = &mut **stop => return WatchPoll::Stopped,
                            result = timeout(PROGRESS_SEND_TIMEOUT, stream.request_progress()) => result,
                        },
                        None => timeout(PROGRESS_SEND_TIMEOUT, stream.request_progress()).await,
                    };
                    if !matches!(sent, Ok(Ok(()))) {
                        return WatchPoll::ProgressFailed;
                    }
                }
            }
        }
    }
}
