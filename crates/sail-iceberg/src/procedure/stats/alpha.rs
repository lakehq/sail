// SPDX-License-Identifier: Apache-2.0

use std::collections::HashSet;
use std::hash::{BuildHasherDefault, Hasher};

const K: usize = 4096;
const SEED: u32 = 9001;
const MAX_THETA: u64 = i64::MAX as u64;

const M3_C1: u64 = 0x87c3_7b91_1142_53d5;
const M3_C2: u64 = 0x4cf5_ad43_2745_937f;
const M3_C3: u64 = 0x52dc_e729;
const M3_C4: u64 = 0x3849_5ab5;

/// Fast single-multiply mixer for already-hashed Murmur3 `u64` entries.
/// Mixing preserves uniform top-7-bit SwissTable tags even as `theta` shrinks
/// and retained hashes have leading zero bits.
#[derive(Default)]
struct MixU64Hasher(u64);

impl Hasher for MixU64Hasher {
    #[inline]
    fn finish(&self) -> u64 {
        self.0
    }

    #[inline]
    fn write(&mut self, bytes: &[u8]) {
        for &b in bytes {
            self.0 = (self.0 ^ u64::from(b)).wrapping_mul(0x517c_c1b7_2722_0a95);
        }
    }

    #[inline]
    fn write_u64(&mut self, i: u64) {
        self.0 = i.wrapping_mul(0x517c_c1b7_2722_0a95);
    }
}

type FastU64Set = HashSet<u64, BuildHasherDefault<MixU64Hasher>>;

#[inline(always)]
fn fmix64(mut k: u64) -> u64 {
    k ^= k >> 33;
    k = k.wrapping_mul(0xff51_afd7_ed55_8ccd);
    k ^= k >> 33;
    k = k.wrapping_mul(0xc4ce_b9fe_1a85_ec53);
    k ^= k >> 33;
    k
}

#[inline(always)]
fn finalize_murmur3_low64(mut h1: u64, mut h2: u64, len: u64) -> u64 {
    h1 ^= len;
    h2 ^= len;
    h1 = h1.wrapping_add(h2);
    h2 = h2.wrapping_add(h1);
    h1 = fmix64(h1);
    h2 = fmix64(h2);
    h1.wrapping_add(h2)
}

#[inline(always)]
fn murmur3_short_low64(k1: u64, len: u64) -> u64 {
    let seed = u64::from(SEED);
    let h1 = seed ^ k1.wrapping_mul(M3_C1).rotate_left(31).wrapping_mul(M3_C2);
    finalize_murmur3_low64(h1, seed, len)
}

#[inline(always)]
fn murmur3_16_low64(k1: u64, k2: u64) -> u64 {
    let seed = u64::from(SEED);
    let mut h1 = seed ^ k1.wrapping_mul(M3_C1).rotate_left(31).wrapping_mul(M3_C2);
    h1 = h1
        .rotate_left(27)
        .wrapping_add(seed)
        .wrapping_mul(5)
        .wrapping_add(M3_C3);
    let mut h2 = seed ^ k2.wrapping_mul(M3_C2).rotate_left(33).wrapping_mul(M3_C1);
    h2 = h2
        .rotate_left(31)
        .wrapping_add(h1)
        .wrapping_mul(5)
        .wrapping_add(M3_C4);
    finalize_murmur3_low64(h1, h2, 16)
}

#[inline]
fn murmur3_x64_128_low64(bytes: &[u8]) -> u64 {
    let len = bytes.len();
    let mut h1 = u64::from(SEED);
    let mut h2 = u64::from(SEED);

    let (chunks, tail) = bytes.as_chunks::<16>();
    for block in chunks {
        let k1 = u64::from_le_bytes([
            block[0], block[1], block[2], block[3], block[4], block[5], block[6], block[7],
        ]);
        let k2 = u64::from_le_bytes([
            block[8], block[9], block[10], block[11], block[12], block[13], block[14], block[15],
        ]);
        h1 ^= k1.wrapping_mul(M3_C1).rotate_left(31).wrapping_mul(M3_C2);
        h1 = h1
            .rotate_left(27)
            .wrapping_add(h2)
            .wrapping_mul(5)
            .wrapping_add(M3_C3);
        h2 ^= k2.wrapping_mul(M3_C2).rotate_left(33).wrapping_mul(M3_C1);
        h2 = h2
            .rotate_left(31)
            .wrapping_add(h1)
            .wrapping_mul(5)
            .wrapping_add(M3_C4);
    }

    let rem = tail.len();
    if rem > 0 {
        let mut k1 = 0u64;
        let mut k2 = 0u64;
        if rem >= 15 {
            k2 ^= u64::from(tail[14]) << 48;
        }
        if rem >= 14 {
            k2 ^= u64::from(tail[13]) << 40;
        }
        if rem >= 13 {
            k2 ^= u64::from(tail[12]) << 32;
        }
        if rem >= 12 {
            k2 ^= u64::from(tail[11]) << 24;
        }
        if rem >= 11 {
            k2 ^= u64::from(tail[10]) << 16;
        }
        if rem >= 10 {
            k2 ^= u64::from(tail[9]) << 8;
        }
        if rem >= 9 {
            k2 ^= u64::from(tail[8]);
            k2 = k2.wrapping_mul(M3_C2).rotate_left(33).wrapping_mul(M3_C1);
            h2 ^= k2;
        }
        if rem >= 8 {
            k1 ^= u64::from(tail[7]) << 56;
        }
        if rem >= 7 {
            k1 ^= u64::from(tail[6]) << 48;
        }
        if rem >= 6 {
            k1 ^= u64::from(tail[5]) << 40;
        }
        if rem >= 5 {
            k1 ^= u64::from(tail[4]) << 32;
        }
        if rem >= 4 {
            k1 ^= u64::from(tail[3]) << 24;
        }
        if rem >= 3 {
            k1 ^= u64::from(tail[2]) << 16;
        }
        if rem >= 2 {
            k1 ^= u64::from(tail[1]) << 8;
        }
        k1 ^= u64::from(tail[0]);
        k1 = k1.wrapping_mul(M3_C1).rotate_left(31).wrapping_mul(M3_C2);
        h1 ^= k1;
    }

    finalize_murmur3_low64(h1, h2, len as u64)
}

// SPDX-SnippetBegin
// SPDX-License-Identifier: Apache-2.0
// SPDX-SnippetComment: Credit: https://github.com/apache/datasketches-java/blob/6.2.0/src/main/java/org/apache/datasketches/theta/HeapAlphaSketch.java
// Puffin requires the Alpha update family. The serialized blob is an ordered compact
// Theta sketch, which can be read and unioned by other DataSketches implementations.
pub(crate) struct AlphaSketch {
    hashes: FastU64Set,
    theta: u64,
}

impl Default for AlphaSketch {
    fn default() -> Self {
        Self {
            hashes: FastU64Set::default(),
            theta: MAX_THETA,
        }
    }
}

impl AlphaSketch {
    #[inline(always)]
    fn insert_hash(&mut self, hash: u64) {
        if hash != 0 && hash < self.theta && self.hashes.insert(hash) {
            if self.theta != MAX_THETA || self.hashes.len() > K {
                const ALPHA: f64 = K as f64 / (K + 1) as f64;
                self.theta = (self.theta as f64 * ALPHA) as u64;
            }
            // Over-theta entries can never be accepted again. Prune them in batches.
            if self.hashes.len() >= 2 * K {
                self.hashes.retain(|&h| h < self.theta);
            }
        }
    }

    #[inline(always)]
    pub(crate) fn update_bytes(&mut self, bytes: &[u8]) {
        if bytes.is_empty() {
            return;
        }
        let hash = murmur3_x64_128_low64(bytes) >> 1;
        self.insert_hash(hash);
    }

    #[inline(always)]
    pub(crate) fn update_u8(&mut self, value: u8) {
        let hash = murmur3_short_low64(u64::from(value), 1) >> 1;
        self.insert_hash(hash);
    }

    #[inline(always)]
    pub(crate) fn update_u32_le(&mut self, value: u32) {
        let hash = murmur3_short_low64(u64::from(value), 4) >> 1;
        self.insert_hash(hash);
    }

    #[inline(always)]
    pub(crate) fn update_u64_le(&mut self, value: u64) {
        let hash = murmur3_short_low64(value, 8) >> 1;
        self.insert_hash(hash);
    }

    #[inline(always)]
    pub(crate) fn update_bytes_16(&mut self, bytes: [u8; 16]) {
        let k1 = u64::from_le_bytes([
            bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7],
        ]);
        let k2 = u64::from_le_bytes([
            bytes[8], bytes[9], bytes[10], bytes[11], bytes[12], bytes[13], bytes[14], bytes[15],
        ]);
        let hash = murmur3_16_low64(k1, k2) >> 1;
        self.insert_hash(hash);
    }

    #[cfg(test)]
    pub(crate) fn update(&mut self, bytes: &[u8]) -> std::io::Result<()> {
        self.update_bytes(bytes);
        Ok(())
    }

    pub(crate) fn compact(self) -> (Vec<u8>, i64) {
        let mut hashes: Vec<_> = self
            .hashes
            .into_iter()
            .filter(|h| *h < self.theta)
            .collect();
        hashes.sort_unstable();
        serialize_compact(hashes, self.theta)
    }

    /// Merge multiple partition sketches via Apache DataSketches Theta Union semantics.
    /// A single sketch compacts directly to preserve exact AlphaSketch output.
    #[cfg(test)]
    fn merge_all(mut sketches: Vec<Self>) -> (Vec<u8>, i64) {
        if sketches.is_empty() {
            return Self::default().compact();
        }
        if sketches.len() == 1 {
            return sketches.remove(0).compact();
        }
        let mut theta = MAX_THETA;
        for sketch in &sketches {
            theta = theta.min(sketch.theta);
        }
        let mut merged = FastU64Set::default();
        for sketch in sketches {
            for hash in sketch.hashes {
                if hash < theta {
                    merged.insert(hash);
                }
            }
        }
        let mut hashes: Vec<u64> = merged.into_iter().collect();
        if hashes.len() > K {
            let (_, nth, _) = hashes.select_nth_unstable(K);
            theta = *nth;
            hashes.truncate(K);
        }
        hashes.sort_unstable();
        serialize_compact(hashes, theta)
    }
}
// SPDX-SnippetEnd

const EMPTY_FLAG: u8 = 0x04;
const BIG_ENDIAN_FLAG: u8 = 0x01;
const COMPACT_FLAG: u8 = 0x08;
const ORDERED_FLAG: u8 = 0x10;
const COMPACT_FAMILY: u8 = 3;
const COMPACT_SER_VER: u8 = 3;
const SEED_HASH_BYTES: [u8; 2] = [0xcc, 0x93];

/// Decodes a DataSketches v3 Compact Theta sketch into `(theta, strictly_ascending_hashes)`.
///
/// Both ordered (`ORDERED_FLAG` set) and unordered (`ORDERED_FLAG` unset) v3 compact sketches are
/// supported: unordered sketches are sorted and validated for uniqueness, while sketches claiming
/// `ORDERED_FLAG` are verified to be strictly ascending. Non-compact or malformed sketches return
/// an error.
pub(crate) fn decode_compact_sketch(bytes: &[u8]) -> Result<(u64, Vec<u64>), String> {
    if bytes.len() < 8 {
        return Err("Compact Theta sketch is truncated".into());
    }
    let pre_longs = bytes[0];
    let ser_ver = bytes[1];
    let family = bytes[2];
    let flags = bytes[5];
    if ser_ver != COMPACT_SER_VER || family != COMPACT_FAMILY {
        return Err(format!(
            "Unsupported Compact Theta sketch header: version={ser_ver}, family={family}"
        ));
    }
    if (flags & COMPACT_FLAG) == 0 {
        return Err("Non-compact Theta sketch is not supported".into());
    }
    if (flags & BIG_ENDIAN_FLAG) != 0 {
        return Err("Big-endian Compact Theta sketch is not supported".into());
    }
    if (flags & EMPTY_FLAG) != 0 {
        if pre_longs != 1 || bytes.len() != 8 {
            return Err("Invalid empty Compact Theta sketch".into());
        }
        return Ok((MAX_THETA, Vec::new()));
    }
    if bytes[6..8] != SEED_HASH_BYTES {
        return Err("Compact Theta sketch seed hash mismatch".into());
    }
    let (theta, mut hashes): (u64, Vec<u64>) = match pre_longs {
        1 => {
            if bytes.len() != 16 {
                return Err("Invalid single-item Compact Theta sketch length".into());
            }
            let hash = u64::from_le_bytes(
                bytes[8..16]
                    .try_into()
                    .map_err(|_| "Invalid single-item Compact Theta sketch hash".to_string())?,
            );
            (MAX_THETA, vec![hash])
        }
        2 => {
            if bytes.len() < 16 {
                return Err("Truncated exact Compact Theta sketch".into());
            }
            let count = u32::from_le_bytes(
                bytes[8..12]
                    .try_into()
                    .map_err(|_| "Invalid Compact Theta sketch count".to_string())?,
            ) as usize;
            let expected_len = 16usize
                .checked_add(
                    count
                        .checked_mul(8)
                        .ok_or("Compact Theta sketch overflow")?,
                )
                .ok_or("Compact Theta sketch overflow")?;
            if bytes.len() != expected_len {
                return Err(format!(
                    "Compact Theta sketch length {} does not match count {count}",
                    bytes.len()
                ));
            }
            let (chunks, _) = bytes[16..].as_chunks::<8>();
            let hashes = chunks.iter().map(|b| u64::from_le_bytes(*b)).collect();
            (MAX_THETA, hashes)
        }
        3 => {
            if bytes.len() < 24 {
                return Err("Truncated estimating Compact Theta sketch".into());
            }
            let count = u32::from_le_bytes(
                bytes[8..12]
                    .try_into()
                    .map_err(|_| "Invalid Compact Theta sketch count".to_string())?,
            ) as usize;
            let theta = u64::from_le_bytes(
                bytes[16..24]
                    .try_into()
                    .map_err(|_| "Invalid Compact Theta sketch theta".to_string())?,
            );
            if theta == 0 || theta > MAX_THETA {
                return Err(format!("Invalid Compact Theta sketch theta: {theta}"));
            }
            let expected_len = 24usize
                .checked_add(
                    count
                        .checked_mul(8)
                        .ok_or("Compact Theta sketch overflow")?,
                )
                .ok_or("Compact Theta sketch overflow")?;
            if bytes.len() != expected_len {
                return Err(format!(
                    "Compact Theta sketch length {} does not match count {count}",
                    bytes.len()
                ));
            }
            let (chunks, _) = bytes[24..].as_chunks::<8>();
            let hashes = chunks.iter().map(|b| u64::from_le_bytes(*b)).collect();
            (theta, hashes)
        }
        other => {
            return Err(format!(
                "Unsupported Compact Theta sketch preamble words: {other}"
            ));
        }
    };

    if hashes.iter().any(|&hash| hash == 0 || hash >= theta) {
        return Err("Compact Theta sketch contains out-of-range hash entry".into());
    }
    if (flags & ORDERED_FLAG) != 0 {
        if hashes.windows(2).any(|w| w[0] >= w[1]) {
            return Err("Ordered Compact Theta sketch hashes are not strictly ascending".into());
        }
    } else {
        hashes.sort_unstable();
        if hashes.windows(2).any(|w| w[0] == w[1]) {
            return Err("Unordered Compact Theta sketch contains duplicate hash entries".into());
        }
    }
    Ok((theta, hashes))
}

/// Ordered Theta union. A single non-empty partition keeps its original Alpha
/// sketch, which can retain more than K hashes. Subsequent merges keep only the
/// lowest K distinct hashes and use the next hash as the exclusive threshold.
#[derive(Default)]
pub(crate) struct CompactSketchUnion {
    state: Option<(u64, Vec<u64>)>,
}

impl CompactSketchUnion {
    pub(crate) fn update(&mut self, bytes: &[u8]) -> Result<(), String> {
        let (theta, hashes) = decode_compact_sketch(bytes)?;
        if theta == MAX_THETA && hashes.is_empty() {
            return Ok(());
        }
        let Some((old_theta, previous)) = self.state.take() else {
            self.state = Some((theta, hashes));
            return Ok(());
        };
        let mut theta = theta.min(old_theta);
        let mut merged = Vec::with_capacity(K.min(previous.len() + hashes.len()));
        let mut left = previous.into_iter().peekable();
        let mut right = hashes.into_iter().peekable();
        loop {
            let next = match (left.peek(), right.peek()) {
                (Some(a), Some(b)) if b < a => right.next(),
                (Some(_), _) => left.next(),
                (None, _) => right.next(),
            };
            let Some(hash) = next else { break };
            if hash >= theta {
                break;
            }
            if merged.last() == Some(&hash) {
                continue;
            }
            if merged.len() == K {
                theta = hash;
                break;
            }
            merged.push(hash);
        }
        self.state = Some((theta, merged));
        Ok(())
    }

    pub(crate) fn compact(self) -> (Vec<u8>, i64) {
        let (theta, hashes) = self.state.unwrap_or_else(|| (MAX_THETA, Vec::new()));
        serialize_compact(hashes, theta)
    }
}

pub(crate) fn compact_sketch_estimate(bytes: &[u8]) -> Result<i64, String> {
    let (theta, hashes) = decode_compact_sketch(bytes)?;
    Ok((hashes.len() as f64 / (theta as f64 / MAX_THETA as f64)) as i64)
}

fn serialize_compact(hashes: Vec<u64>, theta: u64) -> (Vec<u8>, i64) {
    let estimate = (hashes.len() as f64 / (theta as f64 / MAX_THETA as f64)) as i64;
    let estimating = theta != MAX_THETA;
    if hashes.is_empty() && !estimating {
        return (vec![1, 3, 3, 0, 0, 0x1e, 0, 0], 0);
    }
    // Compact serialization v3: preamble words, version, compact family, reserved,
    // read-only | compact | ordered flags, and the little-endian hash of seed 9001.
    let words = if estimating {
        3
    } else if hashes.len() == 1 {
        1
    } else {
        2
    };
    let flags = if words == 1 { 0x3a } else { 0x1a };
    let mut bytes = Vec::with_capacity(usize::from(words) * 8 + hashes.len() * 8);
    bytes.extend_from_slice(&[words, 3, 3, 0, 0, flags, 0xcc, 0x93]);
    if words > 1 {
        bytes.extend((hashes.len() as u32).to_le_bytes());
        bytes.extend(1_f32.to_le_bytes());
    }
    if estimating {
        bytes.extend(theta.to_le_bytes());
    }
    for hash in hashes {
        bytes.extend(hash.to_le_bytes());
    }
    (bytes, estimate)
}

#[cfg(test)]
#[expect(clippy::expect_used)]
mod tests {
    use super::*;

    #[test]
    fn fast_murmur3_matches_reference_for_all_lengths_and_specializations() {
        for len in 0..=128 {
            let input: Vec<u8> = (0..len).map(|i| ((i * 31 + 17) & 0xff) as u8).collect();
            let expected = murmur3::murmur3_x64_128(&mut input.as_slice(), SEED)
                .expect("reference murmur3") as u64;
            assert_eq!(murmur3_x64_128_low64(&input), expected, "len={len}");
        }
        assert_eq!(
            murmur3_short_low64(u64::from(0x5au8), 1),
            murmur3::murmur3_x64_128(&mut [0x5au8].as_slice(), SEED).expect("ref") as u64
        );
        let u32_val = 0x1234_5678u32;
        assert_eq!(
            murmur3_short_low64(u64::from(u32_val), 4),
            murmur3::murmur3_x64_128(&mut u32_val.to_le_bytes().as_slice(), SEED).expect("ref")
                as u64
        );
        let u64_val = 0x0123_4567_89ab_cdefu64;
        assert_eq!(
            murmur3_short_low64(u64_val, 8),
            murmur3::murmur3_x64_128(&mut u64_val.to_le_bytes().as_slice(), SEED).expect("ref")
                as u64
        );
        let b16 = *b"0123456789abcdef";
        assert_eq!(
            murmur3_16_low64(
                u64::from_le_bytes(b16[..8].try_into().expect("lo")),
                u64::from_le_bytes(b16[8..].try_into().expect("hi")),
            ),
            murmur3::murmur3_x64_128(&mut b16.as_slice(), SEED).expect("ref") as u64
        );
    }

    #[test]
    fn merge_all_handles_exact_and_estimating_partitions() {
        let mut exact_a = AlphaSketch::default();
        let mut exact_b = AlphaSketch::default();
        for v in 0..500i64 {
            exact_a.update_u64_le(v as u64);
        }
        for v in 250..750i64 {
            exact_b.update_u64_le(v as u64);
        }
        let (_, est) = AlphaSketch::merge_all(vec![exact_a, exact_b]);
        assert_eq!(est, 750);

        let mut parts: Vec<AlphaSketch> = (0..4).map(|_| AlphaSketch::default()).collect();
        let total = 100_000i64;
        for v in 0..total {
            parts[(v as usize) % 4].update_u64_le(v as u64);
        }
        let (compact, est) = AlphaSketch::merge_all(parts);
        assert!(
            (est - total).abs() < 4_000,
            "merged NDV estimate {est} drifted too far from {total}"
        );
        assert_eq!(compact[0], 3);
        assert_eq!(compact[1], 3);
        assert_eq!(compact[2], 3);
    }

    #[test]
    fn compact_union_bounds_retained_hashes_across_overlapping_partitions() {
        let mut union = CompactSketchUnion::default();
        for offset in (1..=64u64).rev() {
            let hashes = (offset..offset + K as u64).collect();
            union
                .update(&serialize_compact(hashes, MAX_THETA).0)
                .expect("add partition");
            assert_eq!(union.state.as_ref().expect("non-empty").1.len(), K);
        }
        let (bytes, _) = union.compact();
        let (theta, hashes) = decode_compact_sketch(&bytes).expect("decode union");
        assert_eq!(theta, K as u64 + 1);
        assert_eq!(hashes, (1..=K as u64).collect::<Vec<_>>());
    }

    #[test]
    fn compact_sketch_decode_and_merge_match_in_memory_merge() {
        // Empty, single-item, exact, and estimating sketches round-trip through decode.
        for count in [0i64, 1, 50, 20_000] {
            let mut sketch = AlphaSketch::default();
            for v in 0..count {
                sketch.update_u64_le(v as u64);
            }
            let (compact, est) = sketch.compact();
            let (theta, hashes) = decode_compact_sketch(&compact).expect("decode compact");
            let (reencoded, re_est) = serialize_compact(hashes, theta);
            assert_eq!(reencoded, compact, "round-trip mismatch for count={count}");
            assert_eq!(re_est, est);
        }

        // Merging a single non-empty sketch + empty sketches preserves exact bytes verbatim.
        let mut single = AlphaSketch::default();
        for v in 0..10_000i64 {
            single.update_u64_le(v as u64);
        }
        let single_compact = single.compact();
        let empty_compact = AlphaSketch::default().compact();
        let mut merged_single = CompactSketchUnion::default();
        for (bytes, _) in [&empty_compact, &single_compact, &empty_compact] {
            merged_single
                .update(bytes)
                .expect("merge single with empties");
        }
        assert_eq!(merged_single.compact(), single_compact);

        // Multi-partition compact merge matches AlphaSketch::merge_all bit-for-bit.
        let mut mem_parts: Vec<AlphaSketch> = (0..4).map(|_| AlphaSketch::default()).collect();
        let mut compact_parts = Vec::new();
        for p in 0..4 {
            let mut s = AlphaSketch::default();
            for v in (p..100_000i64).step_by(4) {
                mem_parts[p as usize].update_u64_le(v as u64);
                s.update_u64_le(v as u64);
            }
            compact_parts.push(s.compact());
        }
        let mem_merged = AlphaSketch::merge_all(mem_parts);
        let mut wire_merged = CompactSketchUnion::default();
        for (bytes, _) in compact_parts.iter().rev().chain(&compact_parts) {
            wire_merged.update(bytes).expect("merge compact");
        }
        assert_eq!(wire_merged.compact(), mem_merged);
    }

    #[test]
    fn unordered_v3_compact_theta_sketch_merges_without_double_counting_and_rejects_corrupt() {
        let mut s = AlphaSketch::default();
        for v in 0..4i64 {
            s.update_u64_le(v as u64);
        }
        let (ordered_bytes, ordered_est) = s.compact();
        assert_eq!(ordered_est, 4);
        let (theta, mut hashes) = decode_compact_sketch(&ordered_bytes).expect("decode ordered");
        assert_eq!(theta, MAX_THETA);
        assert_eq!(hashes.len(), 4);

        // Build a valid unordered v3 compact sketch (ORDERED_FLAG unset, hashes reversed).
        hashes.reverse();
        let mut unordered_bytes = Vec::with_capacity(16 + hashes.len() * 8);
        unordered_bytes.extend_from_slice(&[2, 3, 3, 0, 0, 0x0a, 0xcc, 0x93]);
        unordered_bytes.extend((hashes.len() as u32).to_le_bytes());
        unordered_bytes.extend(1_f32.to_le_bytes());
        for h in &hashes {
            unordered_bytes.extend(h.to_le_bytes());
        }

        // Merging unordered parent (4 values) with identical ordered delta (same 4 values) must
        // yield exact NDV = 4 (not 8) and serialize as a valid ordered v3 compact sketch.
        let mut union = CompactSketchUnion::default();
        union.update(&unordered_bytes).expect("unordered parent");
        union.update(&ordered_bytes).expect("ordered delta");
        let (merged_bytes, merged_est) = union.compact();
        assert_eq!(merged_est, 4);
        assert_eq!(merged_bytes, ordered_bytes);

        // Single unordered sketch passed through CompactSketchUnion must normalize to ordered.
        let mut single_union = CompactSketchUnion::default();
        single_union
            .update(&unordered_bytes)
            .expect("single unordered");
        assert_eq!(single_union.compact(), (ordered_bytes.clone(), 4));

        // Estimating unordered v3 compact sketch (pre_longs = 3, theta < MAX_THETA).
        let est_theta = 1_000_000u64;
        let est_hashes = [500_000u64, 100_000, 900_000, 250_000];
        let mut est_unordered = Vec::with_capacity(24 + est_hashes.len() * 8);
        est_unordered.extend_from_slice(&[3, 3, 3, 0, 0, 0x0a, 0xcc, 0x93]);
        est_unordered.extend((est_hashes.len() as u32).to_le_bytes());
        est_unordered.extend(1_f32.to_le_bytes());
        est_unordered.extend(est_theta.to_le_bytes());
        for h in est_hashes {
            est_unordered.extend(h.to_le_bytes());
        }
        let mut est_union = CompactSketchUnion::default();
        est_union.update(&est_unordered).expect("est unordered");
        est_union
            .update(&serialize_compact(vec![100_000, 250_000, 500_000, 900_000], est_theta).0)
            .expect("est ordered");
        let (est_merged_bytes, _) = est_union.compact();
        let (dec_theta, dec_hashes) = decode_compact_sketch(&est_merged_bytes).expect("decode est");
        assert_eq!(dec_theta, est_theta);
        assert_eq!(dec_hashes, vec![100_000, 250_000, 500_000, 900_000]);

        // Reject sketch claiming ORDERED_FLAG (0x10) while hashes are unsorted.
        let mut lying_ordered = unordered_bytes.clone();
        lying_ordered[5] = 0x1a;
        assert!(decode_compact_sketch(&lying_ordered).is_err());

        // Reject sketch missing COMPACT_FLAG (0x08).
        let mut non_compact = ordered_bytes.clone();
        non_compact[5] &= !COMPACT_FLAG;
        assert!(decode_compact_sketch(&non_compact).is_err());

        // Reject unordered sketch containing duplicate hashes.
        let mut dup_unordered = Vec::with_capacity(16 + 16);
        dup_unordered.extend_from_slice(&[2, 3, 3, 0, 0, 0x0a, 0xcc, 0x93]);
        dup_unordered.extend(2u32.to_le_bytes());
        dup_unordered.extend(1_f32.to_le_bytes());
        dup_unordered.extend(42u64.to_le_bytes());
        dup_unordered.extend(42u64.to_le_bytes());
        assert!(decode_compact_sketch(&dup_unordered).is_err());

        // Reject estimating sketch with theta == 0 or hash >= theta.
        let mut zero_theta = est_unordered.clone();
        zero_theta[16..24].copy_from_slice(&0u64.to_le_bytes());
        assert!(decode_compact_sketch(&zero_theta).is_err());

        let mut bad_hash = est_unordered.clone();
        bad_hash[24..32].copy_from_slice(&est_theta.to_le_bytes());
        assert!(decode_compact_sketch(&bad_hash).is_err());
    }
}
