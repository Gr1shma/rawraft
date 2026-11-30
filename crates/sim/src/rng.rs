#[derive(Debug, Clone)]
pub struct Rng {
    state: u64,
}

impl Rng {
    pub fn new(seed: u64) -> Self {
        Rng { state: seed }
    }

    pub fn next_u64(&mut self) -> u64 {
        self.state = self.state.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.state;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    pub fn fork(&mut self) -> Rng {
        Rng::new(self.next_u64())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn take(rng: &mut Rng, n: usize) -> Vec<u64> {
        (0..n).map(|_| rng.next_u64()).collect()
    }

    #[test]
    fn matches_splitmix64_reference_for_seed_zero() {
        let mut rng = Rng::new(0);
        assert_eq!(rng.next_u64(), 0xE220_A839_7B1D_CDAF);
    }

    #[test]
    fn same_seed_gives_same_sequence() {
        let mut a = Rng::new(42);
        let mut b = Rng::new(42);
        assert_eq!(take(&mut a, 100), take(&mut b, 100));
    }

    #[test]
    fn different_seeds_gives_different_sequences() {
        let mut a = Rng::new(1);
        let mut b = Rng::new(2);
        assert_ne!(take(&mut a, 20), take(&mut b, 20));
    }

    #[test]
    fn forks_of_one_master_differ_from_each_other() {
        let mut master = Rng::new(7);
        let mut a = master.fork();
        let mut b = master.fork();
        assert_ne!(take(&mut a, 20), take(&mut b, 20));
    }

    #[test]
    fn forking_advances_the_master() {
        let mut forked = Rng::new(7);
        let mut plain = Rng::new(7);
        forked.fork();
        plain.next_u64();
        assert_eq!(forked.next_u64(), plain.next_u64());
    }

    #[test]
    fn same_master_seed_and_fork_order_give_identical_childern() {
        let mut m1 = Rng::new(99);
        let mut m2 = Rng::new(99);
        for _ in 0..4 {
            let mut c1 = m1.fork();
            let mut c2 = m2.fork();
            assert_eq!(take(&mut c1, 20), take(&mut c2, 20));
        }
    }
}
