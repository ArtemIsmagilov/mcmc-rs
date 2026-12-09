use std::time::Instant;

use hdrhistogram::Histogram;
use mcmc_rs::{Connection, Result};

fn main() -> Result<()> {
    smol::block_on(async {
        let conn = Connection::unix_connect("/tmp/memcached0.sock").await?;
        conn.set(b"k", 0, 0, false, b"v").await?;

        let mut get_h = Histogram::<u64>::new(2).unwrap();

        for _ in 0..50 {
            assert!(conn.get(b"k").await?.is_some());
        }

        for _ in 0..50_000 {
            let t = Instant::now();
            let item = conn.get(b"k").await?;
            get_h += t.elapsed().as_micros() as u64;
            assert!(item.is_some());
        }

        println!(
            "get: p50={}us p99={}us p99.9={}us max={}us",
            get_h.value_at_quantile(0.5),
            get_h.value_at_quantile(0.99),
            get_h.value_at_quantile(0.999),
            get_h.max(),
        );
        Ok(())
    })
}
