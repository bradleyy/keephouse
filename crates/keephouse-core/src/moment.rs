//! A point in time that also ages while the computer sleeps.

use std::time::{Duration, SystemTime};

use tokio::time::Instant;

/// When something was seen to be true.
///
/// An [`Instant`] stands still while a laptop sleeps, on macOS as well as on Linux, so what was
/// seen before looks new afterwards. The wall clock goes on, but somebody can set it back. So the one that says that more time has
/// passed is believed: too old is safe, because it only means to look again.
#[derive(Debug, Clone, Copy)]
pub struct Moment {
    awake: Instant,
    wall: SystemTime,
}

impl Moment {
    #[must_use]
    pub fn now() -> Self {
        Self { awake: Instant::now(), wall: SystemTime::now() }
    }

    #[must_use]
    pub fn elapsed(&self) -> Duration {
        self.awake.elapsed().max(self.wall.elapsed().unwrap_or_default())
    }

    /// The same moment, as if the computer had slept for `time` since.
    #[must_use]
    pub fn slept(self, time: Duration) -> Self {
        Self { wall: self.wall.checked_sub(time).unwrap_or(SystemTime::UNIX_EPOCH), ..self }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const HOUR: Duration = Duration::from_secs(3600);

    #[tokio::test(start_paused = true)]
    async fn both_clocks_make_it_older() {
        let seen = Moment::now();
        assert!(seen.elapsed() < HOUR);
        assert!(seen.slept(HOUR).elapsed() >= HOUR, "a sleep counts");
        tokio::time::sleep(HOUR).await;
        assert!(seen.elapsed() >= HOUR);
        let set_back = Moment { wall: seen.wall + 9 * HOUR, ..seen };
        assert!(set_back.elapsed() >= HOUR, "a clock that was set back makes nothing younger");
    }
}
