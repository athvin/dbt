//! Optional client-local transport observations. Engine and queue intervals remain
//! inside submission-to-response and are correlated separately by request ID.
use std::cell::Cell;
use std::io::{self, Read};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use dbt_common::tracing::emit::emit_info_event;
use dbt_telemetry::ShowResult;
use serde_json::{Value, json};

pub(super) struct Clock {
    began: Instant,
    unix_us: Option<u64>,
    pub headers_us: Cell<Option<u64>>,
    pub first_body_us: Cell<Option<u64>>,
    pub first_batch_us: Cell<Option<u64>>,
    pub bytes: Cell<u64>,
    pub read_error: Cell<bool>,
}

impl Clock {
    pub(super) fn new() -> Self {
        let began = Instant::now();
        let unix_us = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .ok()
            .and_then(|d| d.as_micros().try_into().ok());
        Self {
            began,
            unix_us,
            headers_us: Cell::new(None),
            first_body_us: Cell::new(None),
            first_batch_us: Cell::new(None),
            bytes: Cell::new(0),
            read_error: Cell::new(false),
        }
    }

    pub(super) fn elapsed_us(&self) -> u64 {
        self.began
            .elapsed()
            .as_micros()
            .try_into()
            .unwrap_or(u64::MAX)
    }

    pub(super) fn last_received(&self) -> &'static str {
        if self.first_batch_us.get().is_some() {
            "first_batch"
        } else if self.first_body_us.get().is_some() {
            "first_body"
        } else if self.headers_us.get().is_some() {
            "headers"
        } else {
            "submission"
        }
    }

    pub(super) fn emit(&self, total_us: u64, mut value: Value) {
        value["start_unix_us"] = json!(self.unix_us);
        value["total_us"] = json!(total_us);
        emit_info_event(
            ShowResult::new_text(
                value.to_string(),
                "duckfleet_transport",
                "DuckFleet client timing",
            ),
            None,
        );
    }
}

pub(super) struct BodyReader<'a, R> {
    pub reader: R,
    pub clock: &'a Clock,
}

impl<R: Read> Read for BodyReader<'_, R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let result = self.reader.read(buf);
        match result {
            Ok(count) if count > 0 => {
                if self.clock.first_body_us.get().is_none() {
                    self.clock.first_body_us.set(Some(self.clock.elapsed_us()));
                }
                self.clock
                    .bytes
                    .set(self.clock.bytes.get().saturating_add(count as u64));
            }
            Err(ref e) if e.kind() != io::ErrorKind::Interrupted => self.clock.read_error.set(true),
            _ => {}
        }
        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn first_nonempty_read_is_retained_through_completion() {
        let clock = Clock::new();
        let mut source = BodyReader {
            reader: io::Cursor::new(b"abc"),
            clock: &clock,
        };
        assert_eq!(source.read(&mut []).unwrap(), 0);
        assert!(clock.first_body_us.get().is_none());
        let mut byte = [0];
        source.read_exact(&mut byte).unwrap();
        let first = clock.first_body_us.get();
        assert!(first.is_some());
        let mut rest = vec![];
        source.read_to_end(&mut rest).unwrap();
        assert_eq!(clock.first_body_us.get(), first);
        assert_eq!(clock.bytes.get(), 3);
        assert!(!clock.read_error.get());
    }
}
