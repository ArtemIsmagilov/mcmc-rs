use afl::fuzz;

fn main() {
    fuzz!(|data: &[u8]| {
        mcmc_rs_fuzz::fuzz_input(data);
    });
}
