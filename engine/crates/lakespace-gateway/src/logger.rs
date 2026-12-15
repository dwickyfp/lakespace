//! One line per record on standard error, so the warnings the engine's
//! crates write through `log` reach the operator; without a logger they were
//! dropped. The level comes from `LAKESPACE_GATEWAY_LOG` (`error`, `warn`,
//! `info`, `debug`, `off`; default `warn`: the scan planner logs every scan
//! at `info`). Records name what failed, never a credential: the engine's
//! own records print error kinds, not values.

use std::io::Write;

use log::{LevelFilter, Log, Metadata, Record};

struct Stderr;

impl Log for Stderr {
    fn enabled(&self, metadata: &Metadata<'_>) -> bool {
        metadata.level() <= log::max_level()
    }

    fn log(&self, record: &Record<'_>) {
        if self.enabled(record.metadata()) {
            let _ = writeln!(
                std::io::stderr().lock(),
                "lakespace-gateway: {} {} {}",
                record.level(),
                record.target(),
                record.args()
            );
        }
    }

    fn flush(&self) {}
}

static LOGGER: Stderr = Stderr;

/// The level `setting` names; `warn` when it is missing or unknown.
fn level(setting: Option<&str>) -> LevelFilter {
    match setting.map(str::to_ascii_lowercase).as_deref() {
        Some("error") => LevelFilter::Error,
        Some("info") => LevelFilter::Info,
        Some("debug") => LevelFilter::Debug,
        Some("off") => LevelFilter::Off,
        _ => LevelFilter::Warn,
    }
}

/// Installs the logger once; a second call changes nothing.
pub fn init(setting: Option<&str>) {
    if log::set_logger(&LOGGER).is_ok() {
        log::set_max_level(level(setting));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_level_defaults_to_warn() {
        assert_eq!(level(None), LevelFilter::Warn);
        assert_eq!(level(Some("verbose")), LevelFilter::Warn);
        assert_eq!(level(Some("INFO")), LevelFilter::Info);
        assert_eq!(level(Some("off")), LevelFilter::Off);
    }
}
