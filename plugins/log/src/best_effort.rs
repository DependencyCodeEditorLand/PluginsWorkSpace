// Copyright 2019-2023 Tauri Programme within The Commons Conservancy
// SPDX-License-Identifier: Apache-2.0
// SPDX-License-Identifier: MIT

//! Land patch boundary: best-effort log sinks.
//!
//! `fern`'s built-in `Stdout`/`Stderr` outputs retry a failed record on stderr and panic
//! when that fallback write fails too. A GUI application whose launcher closed the
//! inherited stdout/stderr handles would then abort on its next log record (with
//! `panic = "abort"`). File logging has the same failure mode on a full disk, revoked
//! permissions or a file locked by rotation.
//!
//! [`BestEffortWriter`] turns any of those write errors into a dropped record so the
//! remaining targets keep the record and the host keeps running. Mirrors Land's
//! `Hosted::Stdio` contract. Upstream candidate: `tauri-apps/plugins-workspace`.
//!
//! Removing the fork patch is deleting this module and wrapping the sinks back in
//! `fern::Output::writer(Box::new(rotator), "\n")` / `std::io::stdout().into()` in
//! `lib.rs`.

use std::io::{self, Write};

/// Writer adapter that treats a closed or broken stdio pipe as a dropped record instead
/// of an error.
pub(crate) struct BestEffortWriter<W>(pub(crate) W);

impl<W: Write> Write for BestEffortWriter<W> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        match self.0.write(buf) {
            Ok(written) => Ok(written),
            // Report the whole record as consumed so `fern` does not retry it or fall
            // back to a panicking stderr write.
            Err(_) => Ok(buf.len()),
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        let _ = self.0.flush();
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct BrokenSink;

    impl Write for BrokenSink {
        fn write(&mut self, _buf: &[u8]) -> io::Result<usize> {
            Err(io::Error::new(io::ErrorKind::BrokenPipe, "closed"))
        }

        fn flush(&mut self) -> io::Result<()> {
            Err(io::Error::new(io::ErrorKind::BrokenPipe, "closed"))
        }
    }

    struct RecordingSink(Vec<u8>);

    impl Write for RecordingSink {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            self.0.extend_from_slice(buf);
            Ok(buf.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn broken_pipe_is_reported_as_consumed() {
        let mut sink = BestEffortWriter(BrokenSink);
        assert_eq!(sink.write(b"record\n").unwrap(), 7);
        assert!(sink.flush().is_ok());
    }

    #[test]
    fn healthy_sink_receives_bytes_unchanged() {
        let mut sink = BestEffortWriter(RecordingSink(Vec::new()));
        sink.write_all(b"record\n").unwrap();
        sink.flush().unwrap();
        assert_eq!(sink.0 .0, b"record\n");
    }
}
