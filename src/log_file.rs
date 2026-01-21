use chrono::{FixedOffset, Utc};
use std::fs::OpenOptions;
use std::io::Write;
use std::path::PathBuf;
use crate::may_print;

pub fn log_to_file(message: &str) {
    may_print!("log to be logged");
    let mut log_file_path = PathBuf::new();
    if let Some(home_dir) = dirs::home_dir() {
        log_file_path = home_dir.join("log.txt");
    }

    let gmt_plus_one = match FixedOffset::east_opt(3600){
        Some(offset) => offset,
        None => {
            may_print!("Error getting offset in log_to_file");
            return
        }
    };
    let now = Utc::now().with_timezone(&gmt_plus_one);
    let timestamp = now.format("%Y-%m-%d %H:%M:%S");
    if let Ok(mut file) = OpenOptions::new()
        .create(true)
        .append(true)
        .open(&log_file_path)
    {
        let log_entry = format!("[{}] {}\n", timestamp, message);
        if let Err(e) = file.write_all(log_entry.as_bytes()) {
            may_print!("Failed to write to log file: {}", e);
        }
    } else {
        may_print!("Failed to open log file at {:?}", log_file_path);
    }
}