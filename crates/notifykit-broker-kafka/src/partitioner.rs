//! Which partition a tenant's events go to: Kafka's default partitioner
//! (murmur2 of the key, positive, modulo the partition count), with the
//! tenant id as key. Every event of a tenant lands on one partition, which
//! keeps the tenant's events in order; and producers outside NotifyKit that
//! key by tenant id agree with it.

/// Kafka's `Utils.murmur2`.
pub(crate) fn murmur2(data: &[u8]) -> i32 {
    const SEED: u32 = 0x9747_b28c;
    const M: u32 = 0x5bd1_e995;
    const R: u32 = 24;

    // Kafka hashes `int` lengths; a key over 2 GiB can't be a tenant id.
    let mut h = SEED ^ (data.len() as u32);
    let (chunks, tail) = data.as_chunks::<4>();
    for chunk in chunks {
        let mut k = u32::from_le_bytes(*chunk);
        k = k.wrapping_mul(M);
        k ^= k >> R;
        k = k.wrapping_mul(M);
        h = h.wrapping_mul(M);
        h ^= k;
    }
    if !tail.is_empty() {
        for (i, byte) in tail.iter().enumerate().rev() {
            h ^= u32::from(*byte) << (8 * i);
        }
        h = h.wrapping_mul(M);
    }
    h ^= h >> 13;
    h = h.wrapping_mul(M);
    h ^= h >> 15;
    h as i32
}

/// `partitions` must be positive.
pub(crate) fn partition_for(key: &str, partitions: usize) -> usize {
    let positive = (murmur2(key.as_bytes()) & 0x7fff_ffff) as usize;
    positive % partitions
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Kafka's own test vectors (`UtilsTest.testMurmur2`).
    #[test]
    fn matches_kafkas_murmur2() {
        let cases: [(&[u8], i32); 6] = [
            (b"21", -973_932_308),
            (b"foobar", -790_332_482),
            (b"a-little-bit-long-string", -985_981_536),
            (b"a-little-bit-longer-string", -1_486_304_829),
            (
                b"lkjh234lh9fiuh90y23oiuhsafujhadof229phr9h19h89h8",
                -58_897_971,
            ),
            (b"abc", 479_470_107),
        ];
        for (input, expected) in cases {
            assert_eq!(
                murmur2(input),
                expected,
                "{}",
                String::from_utf8_lossy(input)
            );
        }
    }

    #[test]
    fn a_tenant_always_maps_to_the_same_partition() {
        for partitions in [1, 3, 12, 64] {
            let first = partition_for("acme", partitions);
            assert!(first < partitions);
            assert_eq!(partition_for("acme", partitions), first);
        }
    }
}
