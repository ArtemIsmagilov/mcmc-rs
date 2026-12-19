# Contributing

Thanks for improving `mcmc-rs`. This file collects the commands used to test,
benchmark, profile and check the crate.

## Tests

```bash
docker compose up
cargo test --features smol-rustls-tls
docker compose down
```

## Benchmarks

```bash
cargo bench --bench bench_time --features smol-rustls-tls
cargo bench --bench bench_perf --features smol-rustls-tls
```

## Profiling

* with samply

```bash
samply record cargo bench --bench bench_prof --features smol-rt
```

* with flamegraph-rs

```bash
cargo flamegraph --bench bench_prof --features smol-rt --post-process "grep 'bench_prof::main'"
```

## Test coverage

```bash
cargo llvm-cov --features smol-rustls-tls
```

## Mutation testing

```bash
cargo mutants --features smol-rustls-tls
```

## Quality code

```bash
debtmap analyze .
```

## Formatting doc tests

```bash
cargo fmt -- --config format_code_in_doc_comments=true
```

## Fuzzing test

```bash
cd fuzz
cargo afl build --features afl-fuzzer
AFL_EXIT_ON_TIME=15 \
AFL_I_DONT_CARE_ABOUT_MISSING_CRASHES=1 \
AFL_SKIP_CPUFREQ=1 \
cargo afl fuzz \
  -i in \
  -o out \
  -x memcached.dict \
  -V 30 \
  target/debug/fuzz_target_1
```

Looking crash

```bash
./target/debug/fuzz_target_1 < out/default/crashes/id:000000*
xxd out/default/crashes/id:000000*
```

### Honggfuzz

Install dependencies (Ubuntu/Debian) and the cargo subcommand:

```bash
sudo apt install build-essential binutils-dev libunwind-dev libblocksruntime-dev liblzma-dev
cargo install honggfuzz --version 0.5.63 --locked
```

Run fuzzing:

```bash
cd fuzz
mkdir -p hfuzz_workspace/honggfuzz_target/input
cp in/* hfuzz_workspace/honggfuzz_target/input/
HFUZZ_BUILD_ARGS="--features honggfuzz-fuzzer" \
HFUZZ_RUN_ARGS="-t 10 -n 4 -w memcached.dict --run_time 30 --exit_upon_crash" \
  cargo hfuzz run honggfuzz_target
```

Looking crash

```bash
./hfuzz_target/x86_64-unknown-linux-gnu/release/honggfuzz_target \
  hfuzz_workspace/honggfuzz_target/SIG*.fuzz
xxd hfuzz_workspace/honggfuzz_target/SIG*.fuzz
```

## Security scanning

```bash
opengrep scan --config auto
```

## Compile some configs

```bash
cargo hack check \
          --feature-powerset \
          --no-dev-deps \
          --mutually-exclusive-features \
          smol-rt,tokio-rt \
          --at-least-one-of \
          smol-rt,tokio-rt
```

## Show alloc

```bash
cargo bench --bench bench_alloc -F smol-rt
```

## Latency

```bash
cargo bench --bench bench_latency -F smol-rt
```
