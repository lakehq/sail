// SPDX-License-Identifier: Apache-2.0

use log::{Log, Metadata, Record};
use sail_common::telemetry::SENSITIVE_CREDENTIAL_REQUEST;

/// A logger that delegates logging to a primary logger,
/// and if the primary logger is enabled, delegates to secondary loggers as well.
pub struct CompositeLogger {
    primary: Box<dyn Log>,
    secondary: Vec<Box<dyn Log>>,
}

impl CompositeLogger {
    pub fn new(primary: Box<dyn Log>, secondary: Vec<Box<dyn Log>>) -> Self {
        CompositeLogger { primary, secondary }
    }

    fn is_sensitive(record: &Record) -> bool {
        (record.level() == log::Level::Trace && record.target().starts_with("aws_sigv4"))
            || SENSITIVE_CREDENTIAL_REQUEST.try_with(|_| ()).is_ok()
    }
}

impl Log for CompositeLogger {
    fn enabled(&self, metadata: &Metadata) -> bool {
        self.primary.enabled(metadata)
    }

    fn log(&self, record: &Record) {
        if self.primary.enabled(record.metadata()) && !CompositeLogger::is_sensitive(record) {
            self.primary.log(record);
            for logger in &self.secondary {
                logger.log(record);
            }
        }
    }

    fn flush(&self) {
        self.primary.flush();
        for logger in &self.secondary {
            logger.flush();
        }
    }
}
