// SPDX-License-Identifier: Apache-2.0

use std::borrow::Cow;

pub const DEFAULT_PARTITION_NAME: &str = "__HIVE_DEFAULT_PARTITION__";

const HEX_UPPER: &[u8; 16] = b"0123456789ABCDEF";

/// Returns whether an ASCII byte (`< 0x80`) must be `%XX`-escaped in a Hive partition path
/// segment, matching Spark's `ExternalCatalogUtils.charToEscape` (plus `0x00 -> %00` so NUL
/// bytes do not fail OS or object-store path validation).
#[inline]
pub const fn needs_escaping_ascii(b: u8) -> bool {
    match b {
        0x00..=0x1F
        | 0x7F
        | b'"'
        | b'#'
        | b'%'
        | b'\''
        | b'*'
        | b'/'
        | b':'
        | b'='
        | b'?'
        | b'\\'
        | b'{'
        | b'['
        | b']'
        | b'^' => true,
        #[cfg(windows)]
        b' ' | b'<' | b'>' | b'|' => true,
        _ => false,
    }
}

/// Escapes a Hive partition column name or value following Spark's
/// `ExternalCatalogUtils.escapePathName` (plus `0x00 -> %00`).
/// Non-ASCII Unicode characters (`>= 0x80`) are preserved verbatim.
pub fn escape_path_name(path: &str) -> Cow<'_, str> {
    let Some(first) = path
        .bytes()
        .position(|b| b < 0x80 && needs_escaping_ascii(b))
    else {
        return Cow::Borrowed(path);
    };
    let mut out = String::with_capacity(path.len() + 16);
    out.push_str(&path[..first]);
    for ch in path[first..].chars() {
        if ch.is_ascii() && needs_escaping_ascii(ch as u8) {
            let b = ch as u8;
            out.push('%');
            out.push(HEX_UPPER[(b >> 4) as usize] as char);
            out.push(HEX_UPPER[(b & 0x0F) as usize] as char);
        } else {
            out.push(ch);
        }
    }
    Cow::Owned(out)
}

#[inline]
fn hex_nibble(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

#[inline]
fn decode_hex_pair(hi: u8, lo: u8) -> Option<u8> {
    Some((hex_nibble(hi)? << 4) | hex_nibble(lo)?)
}

/// Accepts legacy percent-encoded UTF-8 as well as Hive single-byte escapes.
/// Canonical Hive writers leave non-ASCII characters literal.
pub fn unescape_path_name(path: &str) -> Cow<'_, str> {
    if !path
        .as_bytes()
        .windows(3)
        .any(|w| w[0] == b'%' && decode_hex_pair(w[1], w[2]).is_some())
    {
        return Cow::Borrowed(path);
    }
    let bytes = unescape_path_bytes(path);
    match String::from_utf8(bytes) {
        Ok(value) => Cow::Owned(value),
        Err(error) => {
            let bytes = error.into_bytes();
            let mut value = String::with_capacity(bytes.len());
            for chunk in bytes.utf8_chunks() {
                value.push_str(chunk.valid());
                value.extend(chunk.invalid().iter().copied().map(char::from));
            }
            Cow::Owned(value)
        }
    }
}

/// Spark basePath discovery decodes each valid percent escape as a single character.
pub fn unescape_hive_path_name(path: &str) -> Cow<'_, str> {
    let Some(first) = path.find('%') else {
        return Cow::Borrowed(path);
    };
    let mut decoded = path[..first].to_owned();
    let mut rest = &path[first..];
    while let Some((literal, suffix)) = rest.split_once('%') {
        decoded.push_str(literal);
        if let Some(&[hi, lo]) = suffix.as_bytes().get(..2)
            && let Some(byte) = decode_hex_pair(hi, lo)
        {
            decoded.push(char::from(byte));
            rest = &suffix[2..];
        } else {
            decoded.push('%');
            rest = suffix;
        }
    }
    decoded.push_str(rest);
    Cow::Owned(decoded)
}

/// Matches a known partition column, including legacy names containing a raw equals sign.
pub fn partition_value_for_column<'a>(
    segment: &'a str,
    column: &str,
    case_sensitive: bool,
) -> Option<&'a str> {
    if !column.contains('%')
        && let Some(value) = segment
            .strip_prefix(column)
            .and_then(|s| s.strip_prefix('='))
    {
        return Some(value);
    }
    segment.match_indices('=').find_map(|(i, _)| {
        let name = unescape_path_name(&segment[..i]);
        (name == column || (!case_sensitive && name.to_lowercase() == column.to_lowercase()))
            .then(|| &segment[i + 1..])
    })
}

/// Unescapes `%XX` hex pairs back into raw bytes for `Binary` / `FixedSizeBinary` partition columns,
/// preserving the UTF-8 bytes of any non-escaped characters.
pub fn unescape_path_bytes(path: &str) -> Vec<u8> {
    let mut out = Vec::with_capacity(path.len());
    let bytes = path.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%'
            && let Some(&[hi, lo]) = bytes.get(i + 1..i + 3)
            && let Some(byte) = decode_hex_pair(hi, lo)
        {
            out.push(byte);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    out
}

/// Spark `ExternalCatalogUtils.getPartitionValueString`: maps `None` and `Some("")`
/// to `DEFAULT_PARTITION_NAME`, and escapes non-empty values via `escape_path_name`.
pub fn get_partition_value_string(value: Option<&str>) -> Cow<'_, str> {
    match value {
        None | Some("") => Cow::Borrowed(DEFAULT_PARTITION_NAME),
        Some(v) => escape_path_name(v),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_ascii_bitset_matches_spark_external_catalog_utils() {
        for b in 0u8..=0x7F {
            let expected = matches!(
                b,
                0x00..=0x1F
                    | 0x7F
                    | b'"'
                    | b'#'
                    | b'%'
                    | b'\''
                    | b'*'
                    | b'/'
                    | b':'
                    | b'='
                    | b'?'
                    | b'\\'
                    | b'{'
                    | b'['
                    | b']'
                    | b'^'
            ) || (cfg!(windows) && matches!(b, b' ' | b'<' | b'>' | b'|'));
            assert_eq!(needs_escaping_ascii(b), expected, "byte {b:#04x}");

            let s = String::from(char::from(b));
            let escaped = escape_path_name(&s);
            if expected {
                assert_eq!(escaped.as_ref(), format!("%{b:02X}"));
            } else {
                assert!(matches!(escaped, Cow::Borrowed(_)));
                assert_eq!(escaped.as_ref(), s);
            }
            assert_eq!(unescape_path_name(&escaped).as_ref(), s);
        }
    }

    #[test]
    fn test_escape_preserves_unicode_and_borrows_clean_strings() {
        for clean in [
            "",
            "abc",
            "h\u{e9}llo",
            "\u{65e5}\u{672c}",
            "\u{1f980}~`};@!",
        ] {
            let escaped = escape_path_name(clean);
            assert!(matches!(escaped, Cow::Borrowed(_)), "{clean}");
            assert_eq!(escaped.as_ref(), clean);
        }
        let mixed = "h\u{e9}llo:world=1/2's";
        assert_eq!(
            escape_path_name(mixed).as_ref(),
            "h\u{e9}llo%3Aworld%3D1%2F2%27s"
        );
        assert_eq!(
            unescape_path_name("h\u{e9}llo%3Aworld%3D1%2F2%27s").as_ref(),
            mixed
        );
    }

    #[test]
    fn test_unescape_single_byte_code_points_and_malformed_percent() {
        // Legacy writers percent-encoded UTF-8. Lone escaped bytes still use Hive semantics.
        assert_eq!(unescape_path_name("%C3%A9").as_ref(), "é");
        assert_eq!(unescape_path_name("%3a%3D").as_ref(), ":=");
        assert_eq!(unescape_path_name("%%41").as_ref(), "%A");
        assert_eq!(unescape_path_name("%ZZ%41%").as_ref(), "%ZZA%");
        for untouched in ["", "plain", "%", "%2", "a\u{e9}%"] {
            let unescaped = unescape_path_name(untouched);
            assert!(matches!(unescaped, Cow::Borrowed(_)), "{untouched}");
            assert_eq!(unescaped.as_ref(), untouched);
        }
        assert_eq!(unescape_path_name("%\u{e9}").as_ref(), "%\u{e9}");
        assert_eq!(unescape_path_name("%a\u{e9}").as_ref(), "%a\u{e9}");
    }

    #[test]
    fn test_unescape_path_bytes() {
        assert_eq!(
            unescape_path_bytes("%00a%3Ab\u{e9}%ZZ%"),
            vec![0x00, b'a', b':', b'b', 0xc3, 0xa9, b'%', b'Z', b'Z', b'%']
        );
    }

    #[test]
    fn test_partition_value_strings() {
        assert_eq!(get_partition_value_string(None), DEFAULT_PARTITION_NAME);
        assert_eq!(get_partition_value_string(Some("")), DEFAULT_PARTITION_NAME);
        assert_eq!(get_partition_value_string(Some("a:b")), "a%3Ab");
    }
}
