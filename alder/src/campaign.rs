//! Deterministic inputs shared by the opt-in tests in the endurance kit.
pub(crate) struct Rng(u64);

impl Rng {
    pub(crate) fn from_env() -> Self {
        let seed = std::env::var("ALDER_SEED")
            .map(|raw| raw.parse().expect("numeric ALDER_SEED"))
            .unwrap_or(1);
        eprintln!("ALDER_SEED={seed}");
        Self(seed)
    }

    pub(crate) fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    pub(crate) fn below(&mut self, n: usize) -> usize {
        self.next() as usize % n
    }

    /// Concentrate mutations in fields and payloads, not the zero tail.
    pub(crate) fn mutate(&mut self, raw: &mut [u8]) {
        for _ in 0..=self.below(4) {
            let p = self.below(raw.len());
            let n = (raw.len() - p).min(1 << self.below(5));
            match self.below(5) {
                0 => raw[p..p + n].fill(0),
                1 => raw[p..p + n].fill(0xff),
                2 => {
                    let src = self.below(raw.len() + 1 - n);
                    raw.copy_within(src..src + n, p);
                }
                _ => raw[p] ^= 1 << self.below(8),
            }
        }
    }
}
