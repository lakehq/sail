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

// [CREDIT]: https://github.com/apache/datasketches-java/blob/6.2.0/src/main/java/org/apache/datasketches/theta/HeapAlphaSketch.java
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
    pub(crate) fn merge_all(mut sketches: Vec<Self>) -> (Vec<u8>, i64) {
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
}
