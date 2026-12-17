use std::hint::black_box;
use std::time::Duration;

use criterion::{
    BenchmarkId, Criterion, Throughput, async_executor::SmolExecutor, criterion_group,
    criterion_main,
};
use futures_concurrency::prelude::*;

use mcmc_rs::{Connection, PoolManagedConnection, TlsConfig};

/// Requests issued per pool iteration. Fixed so pool sizes are comparable and
/// the throughput reported by Criterion is the aggregate rate.
const POOL_CONCURRENCY: usize = 512;

fn tls_config() -> TlsConfig<'static> {
    TlsConfig::with_additional_ca("sets/ca.crt")
        .with_client_identity("sets/client.crt", "sets/client.key")
}

async fn connect(name: &str) -> Connection {
    match name {
        "tcp" => Connection::default().await.unwrap(),
        "unix" => Connection::unix_connect("/tmp/memcached0.sock")
            .await
            .unwrap(),
        "udp" => Connection::udp_connect("127.0.0.1:0", "127.0.0.1:11214")
            .await
            .unwrap(),
        "tls" => Connection::tls_connect("localhost", 11216, tls_config())
            .await
            .unwrap(),
        _ => unreachable!(),
    }
}

async fn connect_pool(name: &str, size: usize) -> PoolManagedConnection {
    match name {
        "tcp" => PoolManagedConnection::tcp_connect("127.0.0.1:11211", size)
            .await
            .unwrap(),
        "unix" => PoolManagedConnection::unix_connect("/tmp/memcached0.sock", size)
            .await
            .unwrap(),
        "udp" => PoolManagedConnection::udp_connect("127.0.0.1:0", "127.0.0.1:11214", size)
            .await
            .unwrap(),
        "tls" => PoolManagedConnection::tls_connect("localhost", 11216, tls_config(), size)
            .await
            .unwrap(),
        _ => unreachable!(),
    }
}

fn criterion_benchmark(c: &mut Criterion) {
    for (payload_name, payload) in [("64B", vec![b'x'; 64]), ("16KB", vec![b'x'; 16 * 1024])] {
        // Baseline: one multiplexed connection per transport.
        for name in ["unix", "tls", "tcp", "udp"] {
            let conn = smol::block_on(async {
                let c = connect(name).await;
                c.set("key0", 0, 0, false, &payload).await.unwrap();
                c
            });
            let mut group = c.benchmark_group(format!("multiplexed_get/{payload_name}/{name}"));
            group.sample_size(20);
            group.measurement_time(Duration::from_secs(3));
            for concurrency in [1, 8, 32, 128, 256, 512, 1024] {
                group.throughput(Throughput::Elements(concurrency as u64));
                group.bench_with_input(
                    BenchmarkId::from_parameter(concurrency),
                    &concurrency,
                    |b, &conc| {
                        b.to_async(SmolExecutor).iter(|| async {
                            let futs: Vec<_> =
                                (0..conc).map(|_| conn.get(black_box(b"key0"))).collect();
                            let results = black_box(futs.try_join().await.unwrap());
                            assert!(results.iter().all(|x| x.is_some()))
                        });
                    },
                );
            }
            group.finish();
        }

        // Scaling: a pool of sockets lets memcached use several worker threads.
        // Size 1 is the control and shows the pool overhead relative to the
        // multiplexed baseline above.
        for name in ["unix", "tls", "tcp"] {
            let mut group = c.benchmark_group(format!("pool_get/{payload_name}/{name}"));
            group.sample_size(20);
            group.measurement_time(Duration::from_secs(3));
            group.throughput(Throughput::Elements(POOL_CONCURRENCY as u64));
            for size in [1, 2, 4, 8] {
                let pool = smol::block_on(async {
                    let p = connect_pool(name, size).await;
                    p.set("key0", 0, 0, false, &payload).await.unwrap();
                    p
                });
                group.bench_with_input(BenchmarkId::from_parameter(size), &pool, |b, pool| {
                    b.to_async(SmolExecutor).iter(|| async {
                        let futs: Vec<_> = (0..POOL_CONCURRENCY)
                            .map(|_| {
                                let p = pool.clone();
                                smol::spawn(async move { p.get(black_box(b"key0")).await })
                            })
                            .collect();
                        let results = black_box(futs.try_join().await.unwrap());
                        assert!(results.iter().all(|x| x.is_some()))
                    });
                });
            }
            group.finish();
        }
    }
}

criterion_group!(benches, criterion_benchmark);
criterion_main!(benches);
