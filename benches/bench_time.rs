use std::hint::black_box;

use criterion::{
    BenchmarkId, Criterion, Throughput, async_executor::SmolExecutor, criterion_group,
    criterion_main,
};
use futures_concurrency::prelude::*;

use mcmc_rs::{Connection, TlsConfig};

fn criterion_benchmark(c: &mut Criterion) {
    let targets = ["unix", "tls", "tcp", "udp"];
    for name in targets {
        let conn = smol::block_on(async {
            let c = match name {
                "tcp" => Connection::default().await.unwrap(),
                "unix" => Connection::unix_connect("/tmp/memcached0.sock")
                    .await
                    .unwrap(),
                "udp" => Connection::udp_connect("127.0.0.1:0", "127.0.0.1:11214")
                    .await
                    .unwrap(),
                "tls" => Connection::tls_connect(
                    "localhost",
                    11216,
                    TlsConfig::with_additional_ca("sets/ca.crt")
                        .with_client_identity("sets/client.crt", "sets/client.key"),
                )
                .await
                .unwrap(),
                _ => unreachable!(),
            };
            c.set("key0", 0, 0, false, b"a").await.unwrap();
            c
        });
        let mut group = c.benchmark_group(format!("multiplexed_get/{name}"));
        // UDP throttles at 128 in-flight round trips by default, so the UDP
        // levels above 128 measure the same saturated client rather than more
        // concurrency.
        for concurrency in [1, 8, 32, 128, 256, 512, 1024] {
            group.throughput(Throughput::Elements(concurrency as u64));
            group.bench_with_input(
                BenchmarkId::from_parameter(concurrency),
                &concurrency,
                |b, &conc| {
                    b.to_async(SmolExecutor).iter(|| async {
                        let futs: Vec<_> =
                            (0..conc).map(|_| conn.get(black_box(b"key0"))).collect();
                        let results = futs.join().await;
                        for r in results {
                            black_box(r.unwrap());
                        }
                    });
                },
            );
        }
        group.finish();
    }
}

criterion_group!(benches, criterion_benchmark);
criterion_main!(benches);
