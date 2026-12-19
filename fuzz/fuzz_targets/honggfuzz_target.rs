use honggfuzz::fuzz;

fn main() {
    loop {
        fuzz!(|data: &[u8]| {
            mcmc_rs_fuzz::fuzz_input(data);
        });
    }
}
