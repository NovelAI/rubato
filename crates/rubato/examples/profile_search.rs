//! Times the phases of one search on a node directory, opened read-only.
//!
//! Usage: profile_search <node_dir> <window_secs> <limit> <iters> <threads> <traceql>
//!
//! Prints the wall time of `Store::search` (first run, then warm runs), and a
//! single-threaded breakdown into the candidate lookup, block reads (pread,
//! decompress, parse) and evaluation, in the order the scan visits blocks.

use std::collections::BTreeSet;
use std::fs::File;
use std::os::unix::fs::FileExt;
use std::path::PathBuf;
use std::time::{Duration, Instant};

use anyhow::Result;
use rubato::otlp::{self, TraceId};
use rubato::store::{Cand, Store, StoreConfig, candidates, now_ns};
use traceql::TraceView;

fn ms(d: Duration) -> String {
    format!("{:.2}", d.as_secs_f64() * 1e3)
}

fn main() -> Result<()> {
    let a: Vec<String> = std::env::args().collect();
    let (dir, window, limit, iters, threads, q) =
        (PathBuf::from(&a[1]), a[2].parse::<u64>()?, a[3].parse::<usize>()?, a[4].parse::<usize>()?, a[5].parse::<usize>()?, traceql::parse(&a[6])?);
    let end = now_ns();
    let start = end - window * 1_000_000_000;
    let mut cfg = StoreConfig { dir: dir.clone(), search_threads: threads, block_cache_bytes: 512 << 20, ..Default::default() };
    // NO_SUMMARY=1 ignores the per-block value sets, so non-indexed predicates read every block in the window.
    if std::env::var_os("NO_SUMMARY").is_some() {
        cfg.index.summary.clear();
    }

    let t = Instant::now();
    let store = Store::open_readonly(cfg.clone())?;
    let open = t.elapsed();
    let all = store.segments();
    let mut segs: Vec<_> = all.iter().filter(|s| s.seg.meta.max_ns >= start && s.seg.meta.min_ns <= end).cloned().collect();
    segs.sort_by_key(|s| std::cmp::Reverse(s.seg.meta.max_ns));
    let blocks: usize = segs.iter().map(|s| s.seg.blocks.len()).sum();
    let ulen: usize = segs.iter().flat_map(|s| s.seg.blocks.iter().map(|b| b.ulen)).sum();
    println!(
        "open {} ms, {} segments, {} in window with {} blocks (mean {} kB uncompressed)",
        ms(open),
        all.len(),
        segs.len(),
        blocks,
        ulen / blocks.max(1) / 1000
    );

    // Store::search as the node runs it, on a store whose block cache is empty.
    // Its own cache fills from the first run; the OS page cache may already hold data.
    let mut walls = Vec::new();
    for _ in 0..iters.max(1) {
        let t = Instant::now();
        let (hits, stats) = store.search(&q, start, end, limit, 3)?;
        walls.push(t.elapsed());
        if walls.len() == 1 {
            println!(
                "search first {} ms: {} hits, {} traces visited, {} kB read",
                ms(walls[0]),
                hits.len(),
                stats.traces.load(std::sync::atomic::Ordering::Relaxed),
                stats.bytes.load(std::sync::atomic::Ordering::Relaxed) / 1000
            );
        }
    }
    let mut warm = walls[1..].to_vec();
    warm.sort();
    if !warm.is_empty() {
        println!("search warm p50 {} ms, min {} ms over {}", ms(warm[warm.len() / 2]), ms(warm[0]), warm.len());
    }

    // Single-threaded breakdown, in the scan's visiting order.
    let pre = q.prefilter();
    let t = Instant::now();
    let mut units: Vec<(usize, u32, Option<BTreeSet<TraceId>>)> = Vec::new();
    let mut slowest = (Duration::ZERO, String::new());
    for (i, s) in segs.iter().enumerate() {
        let ts = Instant::now();
        let c = candidates(&s.seg, pre, &cfg.index, (start, end))?;
        let d = ts.elapsed();
        if std::env::var_os("PER_SEGMENT").is_some() {
            let n = s.seg.blocks.len();
            let mean = s.seg.blocks.iter().map(|b| b.ulen).sum::<usize>() / n.max(1) / 1000;
            println!("  {} format {}, {n} blocks of {mean} kB: candidates {} ms", s.seg.meta.id, s.seg.format, ms(d));
        }
        if d > slowest.0 {
            slowest = (d, s.seg.meta.id.clone());
        }
        match c {
            Cand::All => units.extend((0..s.seg.blocks.len() as u32).map(|b| (i, b, None))),
            Cand::Blocks(b) => units.extend(b.iter().map(|b| (i, b, None))),
            Cand::Traces(t) => units.extend(t.into_iter().map(|(b, t)| (i, b, Some(t)))),
        }
    }
    let cand = t.elapsed();
    units.retain(|(i, b, _)| segs[*i].seg.blocks.get(*b as usize).is_some_and(|x| x.max_ns >= start && x.min_ns <= end));
    println!("candidates {} ms over {} segments (slowest {} ms, {}), {} blocks to read", ms(cand), segs.len(), ms(slowest.0), slowest.1, units.len());

    let (mut pread, mut unz, mut whole, mut decode, mut eval) = (Duration::ZERO, Duration::ZERO, Duration::ZERO, Duration::ZERO, Duration::ZERO);
    let (mut read_blocks, mut bytes, mut visited, mut hits) = (0usize, 0usize, 0usize, 0usize);
    'outer: for (i, b, tids) in &units {
        let s = &segs[*i].seg;
        let info = s.blocks[*b as usize];
        let f = File::open(rubato::segment::data_path(&s.dir, &s.meta.id))?;
        let mut c = vec![0u8; info.clen];
        let t = Instant::now();
        f.read_exact_at(&mut c, info.offset)?;
        pread += t.elapsed();
        let t = Instant::now();
        let u = zstd::bulk::decompress(&c, info.ulen)?;
        unz += t.elapsed();
        drop(u);
        let t = Instant::now();
        let block = s.read_block_uncached(*b)?;
        whole += t.elapsed();
        read_blocks += 1;
        bytes += info.clen;
        for e in &block.dir {
            if e.end_ns < start || e.start_ns > end || tids.as_ref().is_some_and(|t| !t.contains(&e.trace_id)) {
                continue;
            }
            visited += 1;
            let t = Instant::now();
            let frag = otlp::decode(&block.bytes[e.off..e.off + e.len])?;
            decode += t.elapsed();
            let t = Instant::now();
            let view = TraceView::new(&frag);
            let m = pre.holds_for(&view) && !q.eval_search(&view, 3).is_empty();
            eval += t.elapsed();
            hits += m as usize;
            if hits >= limit {
                break 'outer;
            }
        }
    }
    println!(
        "single thread until {limit} hits: {read_blocks} blocks, {} kB, {visited} traces, {hits} hits; pread {} ms, decompress {} ms, pread+decompress+parse {} ms, decode {} ms, eval {} ms",
        bytes / 1000,
        ms(pread),
        ms(unz),
        ms(whole),
        ms(decode),
        ms(eval)
    );
    Ok(())
}
