//! Markdown rendering of query results and `rubato-bench compare`.

use std::path::PathBuf;

use anyhow::{Context, Result};
use clap::Args;
use serde_json::Value;

#[derive(Args, Debug, Clone)]
pub struct CompareArgs {
    /// Results files written by `query`, shown left to right.
    #[arg(required = true, num_args = 1..)]
    pub results: Vec<PathBuf>,
}

fn ms(v: &Value) -> String {
    match v.as_f64() {
        Some(x) if x >= 100.0 => format!("{x:.0}"),
        Some(x) if x >= 10.0 => format!("{x:.1}"),
        Some(x) => format!("{x:.2}"),
        None => "-".into(),
    }
}

fn bytes(v: &Value) -> String {
    match v.as_f64() {
        Some(b) if b >= 1e9 => format!("{:.1} GB", b / 1e9),
        Some(b) if b >= 1e6 => format!("{:.1} MB", b / 1e6),
        Some(b) if b >= 1e3 => format!("{:.1} kB", b / 1e3),
        Some(b) => format!("{b:.0} B"),
        None => "-".into(),
    }
}

/// `ok`, `ERR n/m` when requests failed, `FAIL n/m`, `skipped` when the type
/// did not run, or `-` when it ran no check, for one query result. Failed
/// requests come first: their latencies are in the percentiles, so a target
/// that fails fast would otherwise look fast.
fn correctness(q: &Value) -> String {
    if q["skipped_reason"].is_string() {
        return "skipped".into();
    }
    let errors = q["errors"].as_u64().unwrap_or(0);
    if errors > 0 {
        return format!("ERR {errors}/{}", q["requests"].as_u64().unwrap_or(0));
    }
    let c = &q["checks"];
    let (p, f) = (c["passed"].as_u64().unwrap_or(0), c["failed"].as_u64().unwrap_or(0));
    if f > 0 {
        format!("FAIL {f}/{}", p + f)
    } else if p > 0 {
        "ok".into()
    } else {
        "-".into()
    }
}

pub fn markdown(r: &Value) -> String {
    let mut out = format!("target: {}\n\n", r["label"].as_str().unwrap_or_default());
    out.push_str("| query | n | err | p50 ms | p90 ms | p99 ms | max ms | qps | correct | inspected (mean) |\n");
    out.push_str("|---|---|---|---|---|---|---|---|---|---|\n");
    for q in r["queries"].as_array().map(Vec::as_slice).unwrap_or_default() {
        let l = &q["latency_ms"];
        out.push_str(&format!(
            "| {} | {} | {} | {} | {} | {} | {} | {} | {} | {} |\n",
            q["name"].as_str().unwrap_or_default(),
            q["requests"],
            q["errors"].as_u64().unwrap_or(0),
            ms(&l["p50"]),
            ms(&l["p90"]),
            ms(&l["p99"]),
            ms(&l["max"]),
            q["qps"].as_f64().map_or("-".into(), |x| format!("{x:.2}")),
            correctness(q),
            bytes(&q["inspected_bytes"]["mean"]),
        ));
    }
    let failures: Vec<String> = r["queries"]
        .as_array()
        .map(Vec::as_slice)
        .unwrap_or_default()
        .iter()
        .flat_map(|q| {
            let name = q["name"].as_str().unwrap_or_default().to_string();
            let samples = q["failure_samples"].as_array().cloned().unwrap_or_default();
            let errors = q["error_samples"].as_array().cloned().unwrap_or_default();
            samples
                .into_iter()
                .chain(errors)
                .map(move |s| format!("- {name}: {} ({}x)", s["message"].as_str().unwrap_or_default(), s["count"]))
        })
        .collect();
    if !failures.is_empty() {
        out.push_str("\nfailures and errors:\n\n");
        out.push_str(&failures.join("\n"));
        out.push('\n');
    }
    out
}

pub fn compare(args: CompareArgs) -> Result<String> {
    let runs: Vec<Value> = args
        .results
        .iter()
        .map(|p| -> Result<Value> {
            let s = std::fs::read_to_string(p).with_context(|| format!("reading {}", p.display()))?;
            serde_json::from_str(&s).with_context(|| format!("parsing {}", p.display()))
        })
        .collect::<Result<_>>()?;
    let mut names: Vec<String> = Vec::new();
    for r in &runs {
        for q in r["queries"].as_array().map(Vec::as_slice).unwrap_or_default() {
            let n = q["name"].as_str().unwrap_or_default().to_string();
            if !names.contains(&n) {
                names.push(n);
            }
        }
    }
    let labels: Vec<String> = runs.iter().map(|r| r["label"].as_str().unwrap_or("?").to_string()).collect();
    let mut out = String::from("| query |");
    for l in &labels {
        out.push_str(&format!(" {l} p50 ms | {l} p99 ms | {l} correct |"));
    }
    if runs.len() == 2 {
        out.push_str(" p50 ratio |");
    }
    out.push_str("\n|---|");
    for _ in &labels {
        out.push_str("---|---|---|");
    }
    if runs.len() == 2 {
        out.push_str("---|");
    }
    out.push('\n');
    for n in &names {
        out.push_str(&format!("| {n} |"));
        let mut p50s = Vec::new();
        for r in &runs {
            let q = r["queries"].as_array().and_then(|qs| qs.iter().find(|q| q["name"] == n.as_str()));
            match q {
                Some(q) => {
                    p50s.push(q["latency_ms"]["p50"].as_f64());
                    out.push_str(&format!(" {} | {} | {} |", ms(&q["latency_ms"]["p50"]), ms(&q["latency_ms"]["p99"]), correctness(q)));
                }
                None => {
                    p50s.push(None);
                    out.push_str(" - | - | - |");
                }
            }
        }
        if runs.len() == 2 {
            match (p50s[0], p50s[1]) {
                (Some(a), Some(b)) if a > 0.0 => out.push_str(&format!(" {:.2}x |", b / a)),
                _ => out.push_str(" - |"),
            }
        }
        out.push('\n');
    }
    Ok(out)
}
