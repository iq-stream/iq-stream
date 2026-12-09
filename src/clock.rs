//! The wall clock, as the server dates what it reports: the stats and the certificate.

use std::time::{SystemTime, UNIX_EPOCH};

/// Milliseconds since the Unix epoch. It moves with Tokio's clock, so a test that pauses and
/// advances time moves it too, to within a millisecond; otherwise the two run together and this
/// is the system's.
pub(crate) fn unix_ms() -> u64 {
    // The system clocks read last and together, so little real time passes between them.
    let tokio = tokio::time::Instant::now().into_std();
    let wall = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    let std = std::time::Instant::now();
    let wall = match tokio.checked_duration_since(std) {
        Some(ahead) => wall + ahead,
        None => wall.saturating_sub(std - tokio),
    };
    wall.as_millis() as u64
}

/// ISO 8601 in UTC, to the millisecond: `2025-11-16T10:40:00.000Z`.
pub(crate) fn iso8601(unix_ms: u64) -> String {
    let secs = unix_ms / 1000;
    let (year, month, day) = civil_from_days((secs / 86_400) as i64);
    let rem = secs % 86_400;
    format!(
        "{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}.{:03}Z",
        rem / 3600,
        rem % 3600 / 60,
        rem % 60,
        unix_ms % 1000
    )
}

/// Seconds since the Unix epoch of a UTC date and time; `None` before 1970.
pub(crate) fn unix_seconds(
    year: i64,
    month: u32,
    day: u32,
    hour: u32,
    minute: u32,
    second: u32,
) -> Option<u64> {
    let y = year - i64::from(month <= 2);
    let (era, yoe) = (y.div_euclid(400), y.rem_euclid(400));
    let doy = (153 * ((i64::from(month) + 9) % 12) + 2) / 5 + i64::from(day) - 1;
    let days = era * 146_097 + yoe * 365 + yoe / 4 - yoe / 100 + doy - 719_468;
    u64::try_from(days * 86_400 + i64::from(hour * 3600 + minute * 60 + second)).ok()
}

/// The date of a day count since 1970-01-01 (Howard Hinnant's algorithm).
fn civil_from_days(days: i64) -> (i64, u32, u32) {
    let z = days + 719_468;
    let (era, doe) = (z.div_euclid(146_097), z.rem_euclid(146_097));
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let month = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    (yoe + era * 400 + i64::from(month <= 2), month, day)
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    #[test]
    fn dates_are_iso_8601_in_utc_to_the_millisecond() {
        assert_eq!(iso8601(0), "1970-01-01T00:00:00.000Z");
        assert_eq!(iso8601(1_763_289_605_123), "2025-11-16T10:40:05.123Z");
        assert_eq!(iso8601(951_782_400_000), "2000-02-29T00:00:00.000Z");
        assert_eq!(iso8601(4_102_444_799_999), "2099-12-31T23:59:59.999Z");
        assert_eq!(unix_seconds(2025, 11, 16, 10, 40, 0), Some(1_763_289_600));
        assert_eq!(unix_seconds(2000, 2, 29, 0, 0, 0), Some(951_782_400));
        assert_eq!(unix_seconds(1969, 12, 31, 23, 59, 59), None);
    }

    #[tokio::test(start_paused = true)]
    async fn the_wall_clock_moves_with_paused_time_only() {
        let before = unix_ms();
        std::thread::sleep(Duration::from_millis(30));
        assert!(unix_ms().abs_diff(before) <= 1);
        tokio::time::advance(Duration::from_millis(61_234)).await;
        assert!(unix_ms().abs_diff(before + 61_234) <= 1);
    }

    #[tokio::test]
    async fn outside_paused_time_it_is_the_system_clock() {
        let system = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
        assert!(unix_ms().abs_diff(system.as_millis() as u64) <= 1_000);
    }
}
