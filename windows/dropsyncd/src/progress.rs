use indicatif::{ProgressBar, ProgressStyle};
use std::time::Duration;

pub struct TransferProgress {
    bar: ProgressBar,
}

impl TransferProgress {
    pub fn new(label: &str, total_bytes: u64, initial_bytes: u64) -> Self {
        let bar = ProgressBar::new(total_bytes);
        bar.set_position(initial_bytes.min(total_bytes));
        bar.set_message(label.to_owned());
        bar.set_style(
            ProgressStyle::with_template(
                "{msg} [{bar:40.cyan/blue}] {bytes}/{total_bytes} {bytes_per_sec} ETA {eta}",
            )
            .expect("the progress-bar template is valid")
            .progress_chars("=>-"),
        );
        bar.enable_steady_tick(Duration::from_millis(150));
        Self { bar }
    }

    pub fn set_position(&self, bytes: u64) {
        self.bar.set_position(bytes);
    }

    pub fn finish(&self) {
        self.bar.finish_with_message("completed");
    }
}
