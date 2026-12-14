use std::hint::black_box;
use std::time::Instant;

use criterion::{Criterion, async_executor::SmolExecutor, criterion_group, criterion_main};
use futures_concurrency::prelude::*;

use mcmc_rs::{Connection, TlsConfig};

fn criterion_benchmark(c: &mut Criterion) {
    let targets = ["unix", "tls", "tcp", "udp"];
    for name in targets {
        let conn = smol::block_on(async {
            match name {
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
                _ => panic!(),
            }
        });
        smol::block_on(async {
            conn.set("key0", 0, 0, false, b"a").await.unwrap();
        });
        c.bench_function(&format!("small value: {name}->get"), |b| {
            let x = &conn;
            b.to_async(SmolExecutor).iter_custom(|iters| async move {
                let v: Vec<_> = (0..iters).map(|_| x.get(black_box(b"key0"))).collect();
                let start = Instant::now();
                let result = black_box(v.join().await);
                let elapsed = start.elapsed();
                result.into_iter().for_each(|r| {
                    r.unwrap();
                });
                elapsed
            });
        });
    }
}

criterion_group!(benches, criterion_benchmark);
criterion_main!(benches);
