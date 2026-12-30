//! Pure formatting, parsing, and URL helper functions for UI presentation.

use crate::checksum::{ChecksumAlgorithm, ExpectedChecksum};
use crate::probe::RemoteInfo;

/// Formats a byte size into human-readable units (B, KB, MB, GB).
pub fn format_bytes(bytes: u64) -> String {
    const KB: u64 = 1024;
    const MB: u64 = 1024 * KB;
    const GB: u64 = 1024 * MB;

    if bytes >= GB {
        format!("{:.1} GB", bytes as f64 / GB as f64)
    } else if bytes >= MB {
        format!("{:.1} MB", bytes as f64 / MB as f64)
    } else if bytes >= KB {
        format!("{:.1} KB", bytes as f64 / KB as f64)
    } else {
        format!("{bytes} B")
    }
}

/// Formats download transfer rate into human-readable units per second.
pub fn format_speed(bytes_per_sec: f64) -> String {
    const KB: f64 = 1024.0;
    const MB: f64 = 1024.0 * KB;
    const GB: f64 = 1024.0 * MB;

    if bytes_per_sec >= GB {
        format!("{:.1} GB/s", bytes_per_sec / GB)
    } else if bytes_per_sec >= MB {
        format!("{:.1} MB/s", bytes_per_sec / MB)
    } else if bytes_per_sec >= KB {
        format!("{:.1} KB/s", bytes_per_sec / KB)
    } else {
        format!("{:.0} B/s", bytes_per_sec)
    }
}

/// Formats estimated remaining time into `mm:ss` or `hh:mm:ss` (or `--:--` when speed is negligible).
pub fn format_eta(remaining_bytes: u64, speed_bps: f64) -> String {
    if speed_bps <= 10.0 {
        return "--:--".to_string();
    }
    let seconds = (remaining_bytes as f64 / speed_bps).ceil() as u64;
    if seconds >= 3600 {
        format!(
            "{:02}:{:02}:{:02}",
            seconds / 3600,
            (seconds % 3600) / 60,
            seconds % 60
        )
    } else {
        format!("{:02}:{:02}", seconds / 60, seconds % 60)
    }
}

/// Parses user speed limit strings (e.g. `"5 MB/s"`, `"500 KB"`, `"2048 B"`, `"2"`).
///
/// Bare numbers without a unit suffix default to MB/s. Returns `None` for empty, invalid,
/// or non-positive inputs.
pub fn parse_speed_limit(input: &str) -> Option<u64> {
    let input = input.trim();
    if input.is_empty() {
        return None;
    }
    let lower = input.to_lowercase();
    let (num_str, mult) = if let Some(s) = lower
        .strip_suffix("gb/s")
        .or_else(|| lower.strip_suffix("gb"))
    {
        (s.trim(), 1024 * 1024 * 1024)
    } else if let Some(s) = lower
        .strip_suffix("mb/s")
        .or_else(|| lower.strip_suffix("mb"))
    {
        (s.trim(), 1024 * 1024)
    } else if let Some(s) = lower
        .strip_suffix("kb/s")
        .or_else(|| lower.strip_suffix("kb"))
    {
        (s.trim(), 1024)
    } else if let Some(s) = lower
        .strip_suffix("b/s")
        .or_else(|| lower.strip_suffix("b"))
    {
        (s.trim(), 1)
    } else {
        (lower.as_str(), 1024 * 1024)
    };

    if let Ok(val) = num_str.parse::<f64>() {
        if val > 0.0 {
            Some((val * mult as f64) as u64)
        } else {
            None
        }
    } else {
        None
    }
}

/// Parses checksum input strings into [`ExpectedChecksum`].
///
/// Supports explicit prefixes (`sha256:...`, `sha1:...`, `md5:...`) as well as
/// raw hex strings detected by length (64 = SHA-256, 40 = SHA-1, 32 = MD5).
pub fn parse_checksum_input(input: &str) -> Option<ExpectedChecksum> {
    let input = input.trim();
    if input.is_empty() {
        return None;
    }
    if let Some((algo, hex)) = input.split_once(':') {
        let algo = match algo.to_lowercase().as_str() {
            "sha256" | "sha-256" => ChecksumAlgorithm::Sha256,
            "sha1" | "sha-1" => ChecksumAlgorithm::Sha1,
            "md5" => ChecksumAlgorithm::Md5,
            _ => return None,
        };
        Some(ExpectedChecksum::new(algo, hex.trim()))
    } else {
        let hex = input.trim();
        let algo = match hex.len() {
            64 => ChecksumAlgorithm::Sha256,
            40 => ChecksumAlgorithm::Sha1,
            32 => ChecksumAlgorithm::Md5,
            _ => return None,
        };
        Some(ExpectedChecksum::new(algo, hex))
    }
}

/// Returns `true` if the trimmed string starts with `http://` or `https://`.
pub fn is_http_url(input: &str) -> bool {
    let trimmed = input.trim();
    trimmed.starts_with("http://") || trimmed.starts_with("https://")
}

/// Trims and validates an optional HTTP/HTTPS URL, returning `None` if invalid or empty.
pub fn normalize_http_url(input: &str) -> Option<String> {
    let trimmed = input.trim();
    if is_http_url(trimmed) {
        Some(trimmed.to_string())
    } else {
        None
    }
}

/// Extracts a fallback filename from a URL path before probing completes.
pub fn fallback_filename_from_url(url: &str) -> String {
    url.trim()
        .split('?')
        .next()
        .unwrap_or(url)
        .rsplit('/')
        .next()
        .filter(|s| !s.is_empty())
        .unwrap_or("download")
        .to_string()
}

/// Formats remote probe metadata into a human-readable summary line (`"{size} · {resumable}"`).
pub fn format_probe_info(info: &RemoteInfo) -> String {
    let size_str = info
        .total_bytes
        .map(format_bytes)
        .unwrap_or_else(|| "Unknown size".to_string());
    let resume_str = if info.range_supported {
        "Resumable"
    } else {
        "Non-resumable"
    };
    format!("{size_str} · {resume_str}")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_format_bytes() {
        assert_eq!(format_bytes(0), "0 B");
        assert_eq!(format_bytes(512), "512 B");
        assert_eq!(format_bytes(1024), "1.0 KB");
        assert_eq!(format_bytes(1024 * 1024 * 5), "5.0 MB");
        assert_eq!(format_bytes(1024 * 1024 * 1024 * 2), "2.0 GB");
    }

    #[test]
    fn test_format_speed() {
        assert_eq!(format_speed(0.0), "0 B/s");
        assert_eq!(format_speed(1024.0), "1.0 KB/s");
        assert_eq!(format_speed(1024.0 * 1024.0 * 3.5), "3.5 MB/s");
        assert_eq!(format_speed(1024.0 * 1024.0 * 1024.0 * 1.2), "1.2 GB/s");
    }

    #[test]
    fn test_format_eta() {
        assert_eq!(format_eta(1000, 0.0), "--:--");
        assert_eq!(format_eta(1000, 5.0), "--:--");
        assert_eq!(format_eta(1000, 100.0), "00:10");
        assert_eq!(format_eta(3600, 1.0), "--:--");
        assert_eq!(format_eta(3665 * 100, 100.0), "01:01:05");
    }

    #[test]
    fn test_parse_speed_limit() {
        assert_eq!(parse_speed_limit(""), None);
        assert_eq!(parse_speed_limit("   "), None);
        assert_eq!(parse_speed_limit("5 MB/s"), Some(5 * 1024 * 1024));
        assert_eq!(parse_speed_limit("500 KB"), Some(500 * 1024));
        assert_eq!(parse_speed_limit("1 GB/s"), Some(1024 * 1024 * 1024));
        assert_eq!(parse_speed_limit("2048 B"), Some(2048));
        assert_eq!(parse_speed_limit("2"), Some(2 * 1024 * 1024));
    }

    #[test]
    fn test_parse_checksum_input() {
        assert!(parse_checksum_input("").is_none());
        let res = parse_checksum_input("sha256:abcdef").unwrap();
        assert_eq!(res.algorithm, ChecksumAlgorithm::Sha256);
        assert_eq!(res.hex_digest, "abcdef");

        let sha256_full = "a".repeat(64);
        let res2 = parse_checksum_input(&sha256_full).unwrap();
        assert_eq!(res2.algorithm, ChecksumAlgorithm::Sha256);

        let md5_full = "b".repeat(32);
        let res3 = parse_checksum_input(&md5_full).unwrap();
        assert_eq!(res3.algorithm, ChecksumAlgorithm::Md5);
    }

    #[test]
    fn test_url_helpers() {
        assert!(is_http_url("https://example.com/file.zip"));
        assert!(is_http_url("  http://localhost:8080/a  "));
        assert!(!is_http_url("ftp://example.com/file.zip"));
        assert_eq!(
            normalize_http_url("  https://example.com/a.iso  "),
            Some("https://example.com/a.iso".to_string())
        );
        assert_eq!(normalize_http_url("not-a-url"), None);
        assert_eq!(
            fallback_filename_from_url("https://example.com/path/ubuntu.iso?token=123"),
            "ubuntu.iso"
        );
        assert_eq!(
            fallback_filename_from_url("https://example.com/"),
            "download"
        );
    }
}
