use indicatif::{ProgressBar, ProgressStyle};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Instant;

#[derive(Clone)]
pub struct TransferProgressTracker {
    pb: ProgressBar,
    total_bytes: u64,
    committed_bytes: Arc<AtomicU64>,
    start_time: Instant,
}

impl TransferProgressTracker {
    pub fn new(total_bytes: u64, message: &str) -> Self {
        let pb = ProgressBar::new(total_bytes);
        let style = ProgressStyle::default_bar()
            .template("{msg}\n[{elapsed_precise}] [{wide_bar:.cyan/blue}] {bytes}/{total_bytes} ({bytes_per_sec}, ETA {eta})")
            .unwrap_or_else(|_| ProgressStyle::default_bar())
            .progress_chars("#>-");

        pb.set_style(style);
        pb.set_message(message.to_string());

        Self {
            pb,
            total_bytes,
            committed_bytes: Arc::new(AtomicU64::new(0)),
            start_time: Instant::now(),
        }
    }

    pub fn set_initial_committed(&self, bytes: u64) {
        self.committed_bytes.store(bytes, Ordering::SeqCst);
        self.pb.set_position(bytes);
    }

    pub fn add_committed(&self, bytes: u64) {
        let prev = self.committed_bytes.fetch_add(bytes, Ordering::SeqCst);
        self.pb.set_position(prev + bytes);
    }

    pub fn finish(&self) {
        let elapsed = self.start_time.elapsed().as_secs_f64();
        let total = self.total_bytes;
        let mb = total as f64 / (1024.0 * 1024.0);
        let speed = if elapsed > 0.0 { mb / elapsed } else { 0.0 };
        self.pb.finish_with_message(format!(
            "Transfer Complete: {:.2} MB in {:.1}s ({:.2} MB/s)",
            mb, elapsed, speed
        ));
    }
}
