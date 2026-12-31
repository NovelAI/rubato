//! `rubato-bench query`: runs common query forms against a Tempo HTTP API and
//! checks the answers against the manifest written by `gen`.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use clap::Args;
use prost::Message;
use rand::{RngExt, SeedableRng};
use rand_chacha::ChaCha8Rng;
use rusqlite::{Connection, OptionalExtension};
use serde_json::{Value, json};

use crate::client::{AuthArgs, http_client, new_histogram, percentiles_ms, wall_ns};
use crate::workload::{ALWAYS_SPAN_KEYS, BACKEND, MEDIA_API, PAYMENTS, SERVICES, SVC_BACKEND, SVC_MEDIA_API, SVC_PAYMENTS};

#[derive(Args, Debug, Clone)]
pub struct QueryArgs {
    /// Base URL of the Tempo HTTP API, e.g. http://127.0.0.1:3200 or a Grafana
    /// datasource proxy URL such as https://grafana/api/datasources/proxy/uid/<uid>.
    #[arg(long)]
    pub target: String,
    /// Manifest written by `gen`.
    #[arg(long, default_value = "manifest.db")]
    pub manifest: PathBuf,
    /// Name of the target in the results; defaults to the target URL.
    #[arg(long)]
    pub label: Option<String>,
    /// JSON results file.
    #[arg(long, default_value = "results.json")]
    pub out: PathBuf,
    /// Requests per query type. Ignored when --duration is given.
    #[arg(long, default_value_t = 20)]
    pub count: u64,
    /// Run each query type for this long instead of --count requests.
    #[arg(long)]
    pub duration: Option<humantime::Duration>,
    /// Concurrent requests per query type.
    #[arg(long, default_value_t = 1)]
    pub concurrency: usize,
    /// Distinct parameter sets (trace IDs, correlation IDs, ...) per query type.
    #[arg(long, default_value_t = 10)]
    pub instances: usize,
    /// Only expect traces whose last push was acknowledged at least this long before
    /// the suite started. Younger traces may appear in results but are not required.
    #[arg(long, default_value = "30s")]
    pub settle: humantime::Duration,
    /// Run only query types whose name starts with one of these prefixes (comma separated).
    #[arg(long, value_delimiter = ',')]
    pub only: Vec<String>,
    /// Timeout of one request.
    #[arg(long, default_value = "120s")]
    pub timeout: humantime::Duration,
    #[arg(long, default_value_t = 1)]
    pub seed: u64,
    /// Do not fail checks on trace IDs or tag values that the manifest does not know,
    /// for example when the target also holds data from earlier runs.
    #[arg(long)]
    pub allow_foreign: bool,
    /// Pick traces for trace-by-ID lookups only among those that ended less
    /// than this long before the suite started, such as the target's
    /// retention, so that traces it has expired are not expected.
    #[arg(long)]
    pub max_age: Option<humantime::Duration>,
    /// Exit with an error when any check fails or any request errors.
    #[arg(long)]
    pub strict: bool,
    /// End the TraceQL metrics window this long before the suite starts. Tempo
    /// without a metrics generator answers metrics only from backend blocks,
    /// which hold data older than query_backend_after (30m by default).
    #[arg(long, default_value = "0s")]
    pub metrics_offset: humantime::Duration,
    #[command(flatten)]
    pub auth: AuthArgs,
}

type GroupPred = Box<dyn Fn(&Group) -> bool>;

struct Group<'a> {
    service: u8,
    name: &'a str,
    error: bool,
    http_status: Option<i64>,
    max_duration_ns: u64,
}

/// A TraceQL search whose expected matches are derived from span groups. A trace
/// matches when every spanset predicate matches at least one of its groups.
struct SearchDef {
    name: &'static str,
    q: String,
    window: Duration,
    limit: u32,
    spansets: Vec<GroupPred>,
}

const HOUR: Duration = Duration::from_secs(3600);

fn search_defs() -> Vec<SearchDef> {
    let dash = |name, span_name: &'static str, ok: bool| {
        let q = if ok {
            format!(r#"{{ resource.service.name = "{MEDIA_API}" && name = "{span_name}" && status != error && span.http.status_code = 200 }}"#)
        } else {
            format!(r#"{{ resource.service.name = "{MEDIA_API}" && name = "{span_name}" && status = error }}"#)
        };
        let pred: GroupPred = Box::new(move |g| g.service == SVC_MEDIA_API && g.name == span_name && if ok { !g.error && g.http_status == Some(200) } else { g.error });
        SearchDef { name, q, window: 6 * HOUR, limit: 500, spansets: vec![pred] }
    };
    vec![
        dash("dash_image_ok_6h", "Generate Image", true),
        dash("dash_image_err_6h", "Generate Image", false),
        dash("dash_text_ok_6h", "Generate Text", true),
        dash("dash_text_err_6h", "Generate Text", false),
        SearchDef {
            name: "payments_errors_6h",
            q: format!(r#"{{ resource.service.name = "{BACKEND}" }} && {{ resource.service.name = "{PAYMENTS}" }} && {{ status = error }}"#),
            window: 6 * HOUR,
            limit: 500,
            spansets: vec![Box::new(|g| g.service == SVC_BACKEND), Box::new(|g| g.service == SVC_PAYMENTS), Box::new(|g| g.error)],
        },
        SearchDef {
            name: "scan_duration_gt_2s_1h",
            q: "{ duration > 2s }".into(),
            window: HOUR,
            limit: 100,
            spansets: vec![Box::new(|g| g.max_duration_ns > 2_000_000_000)],
        },
        SearchDef {
            name: "scan_status_5xx_1h",
            q: "{ span.http.status_code >= 500 }".into(),
            window: HOUR,
            limit: 100,
            spansets: vec![Box::new(|g| g.http_status.is_some_and(|s| s >= 500))],
        },
    ]
}

/// A search for an exact attribute value, whose expected result is an exact set.
struct LookupDef {
    name: &'static str,
    key: &'static str,
    window: Duration,
    limit: u32,
    select_user: bool,
}

const LOOKUPS: [LookupDef; 5] = [
    LookupDef { name: "corr_1h", key: "correlation_id", window: HOUR, limit: 20, select_user: true },
    LookupDef { name: "corr_24h", key: "correlation_id", window: Duration::from_secs(24 * 3600), limit: 20, select_user: true },
    LookupDef { name: "corr_7d", key: "correlation_id", window: Duration::from_secs(7 * 24 * 3600), limit: 20, select_user: true },
    LookupDef { name: "user_id_24h", key: "user_id", window: Duration::from_secs(24 * 3600), limit: 100, select_user: false },
    LookupDef { name: "payment_intent_24h", key: "payment_intent_id", window: Duration::from_secs(24 * 3600), limit: 20, select_user: false },
];

struct TraceMeta {
    start_ns: u64,
    end_ns: u64,
    settled: bool,
    services: u8,
    /// Bit `d * 8 + s` is set when spanset `s` of search definition `d` matches.
    flags: u64,
}

/// Every trace in the manifest, with precomputed matches for the search definitions.
struct Universe {
    index: HashMap<u128, u32>,
    metas: Vec<TraceMeta>,
}

impl Universe {
    fn load(conn: &Connection, defs: &[SearchDef], cutoff_ns: u64) -> Result<Self> {
        let names: Vec<String> = conn
            .prepare("SELECT name FROM names ORDER BY id")?
            .query_map([], |r| r.get(0))?
            .collect::<rusqlite::Result<_>>()?;
        let mut index = HashMap::new();
        let mut metas = Vec::new();
        let mut rows: Vec<i64> = Vec::new();
        let mut stmt = conn.prepare("SELECT id, trace_id, start_ns, end_ns, acked_ns, failed, services FROM traces ORDER BY id")?;
        let mut q = stmt.query([])?;
        while let Some(r) = q.next()? {
            let id: i64 = r.get(0)?;
            let tid: String = r.get(1)?;
            let acked: Option<i64> = r.get(4)?;
            let failed: bool = r.get(5)?;
            index.insert(u128::from_str_radix(&tid, 16)?, metas.len() as u32);
            rows.push(id);
            metas.push(TraceMeta {
                start_ns: r.get::<_, i64>(2)? as u64,
                end_ns: r.get::<_, i64>(3)? as u64,
                settled: !failed && acked.is_some_and(|a| a as u64 <= cutoff_ns),
                services: r.get(6)?,
                flags: 0,
            });
        }
        // Row IDs are assigned in insertion order, so the position of a row ID is found by search.
        let mut stmt = conn.prepare("SELECT trace, service, name, error, http_status, max_duration_ns FROM span_groups")?;
        let mut q = stmt.query([])?;
        while let Some(r) = q.next()? {
            let row: i64 = r.get(0)?;
            let Ok(pos) = rows.binary_search(&row) else { continue };
            let name_id: i64 = r.get(2)?;
            let g = Group {
                service: r.get(1)?,
                name: names.get((name_id - 1) as usize).map_or("", |s| s.as_str()),
                error: r.get(3)?,
                http_status: r.get(4)?,
                max_duration_ns: r.get::<_, i64>(5)? as u64,
            };
            let m = &mut metas[pos];
            for (d, def) in defs.iter().enumerate() {
                for (s, pred) in def.spansets.iter().enumerate() {
                    if pred(&g) {
                        m.flags |= 1 << (d * 8 + s);
                    }
                }
            }
        }
        Ok(Self { index, metas })
    }

    fn matches(&self, i: u32, def: usize, spansets: usize) -> bool {
        let mask = ((1u64 << spansets) - 1) << (def * 8);
        self.metas[i as usize].flags & mask == mask
    }
}

/// Traces a search may return: those matching search definition `d` (with
/// `n` spansets) that overlap the window `[start, end]`, or an explicit set.
enum Allowed {
    Def { d: usize, n: usize, start: i64, end: i64 },
    Set(HashSet<u128>),
}

enum Check {
    Trace { expected_spans: u32, proto: bool },
    Search { allowed: Allowed, required: Vec<u128>, limit: u32, user_ids: Option<HashMap<u128, Vec<String>>> },
    Tags { v2: bool, span: Vec<String>, resource: Vec<String> },
    TagValues { ty: &'static str, required: BTreeSet<String>, known: BTreeSet<String> },
    /// Span counts per service: every series total must lie in its bounds.
    /// The lower bound counts settled traces inside the window, the upper
    /// bound every trace that overlaps it. `per_second` holds the step of a
    /// `rate()`, whose samples are counts divided by the step.
    Metrics { bounds: Option<BTreeMap<String, (u64, u64)>>, per_second: Option<f64>, instant: bool },
}

struct Instance {
    path: String,
    params: Vec<(&'static str, String)>,
    accept: Option<&'static str>,
    check: Check,
}

struct QueryType {
    name: String,
    description: String,
    window_s: Option<u64>,
    limit: Option<u32>,
    instances: Vec<Instance>,
}

enum Verdict {
    Pass,
    Fail(String),
}

struct Outcome {
    verdict: Verdict,
    inspected_bytes: Option<u64>,
    returned: Option<u64>,
    select_values: u64,
}

pub async fn run(args: QueryArgs) -> Result<Value> {
    let started_ns = wall_ns();
    let started_at = humantime::format_rfc3339_seconds(std::time::SystemTime::now()).to_string();
    let cutoff_ns = started_ns.saturating_sub(Duration::from(args.settle).as_nanos() as u64);
    let conn = crate::manifest::open_read(&args.manifest)?;
    let defs = search_defs();
    let t = Instant::now();
    let universe = Universe::load(&conn, &defs, cutoff_ns)?;
    let settled = universe.metas.iter().filter(|m| m.settled).count();
    eprintln!("manifest: {} traces, {settled} settled, loaded in {:.1}s", universe.metas.len(), t.elapsed().as_secs_f64());
    if settled == 0 {
        bail!("the manifest has no settled traces; wait for --settle after gen finishes or lower --settle");
    }
    let manifest_every = manifest_every(&conn)?;
    let mut rng = ChaCha8Rng::seed_from_u64(args.seed);
    let types = build_types(&conn, &universe, &defs, &args, started_ns, cutoff_ns, &mut rng)?;
    let types: Vec<QueryType> = types
        .into_iter()
        .filter(|t| args.only.is_empty() || args.only.iter().any(|p| t.name.starts_with(p.as_str())))
        .collect();
    if types.is_empty() {
        bail!("no query types selected");
    }
    // A sampled manifest lacks most of the traces that a search returns or
    // that a metric counts, so only trace by ID stays exact.
    let skip = (manifest_every > 1).then(|| {
        format!(
            "the manifest records one trace in {manifest_every} (gen --manifest-every {manifest_every}), and this check needs every trace; only trace-by-ID types (trace_*) run on a sampled manifest"
        )
    });
    let runs = |t: &QueryType| skip.is_none() || t.name.starts_with("trace_");
    if let Some(reason) = &skip
        && !types.iter().any(runs)
    {
        bail!("no selected query type can run: {reason}");
    }

    let client = http_client(&args.auth, args.timeout.into())?;
    let base = args.target.trim_end_matches('/').to_string();
    let universe = Arc::new(universe);
    let mut results = Vec::new();
    for qt in types {
        if !runs(&qt) {
            let reason = skip.as_deref().unwrap_or_default();
            eprintln!("skipping {}: {reason}", qt.name);
            results.push(json!({ "name": qt.name, "description": qt.description, "requests": 0, "skipped_reason": reason }));
            continue;
        }
        eprintln!("running {} ({} instances)", qt.name, qt.instances.len());
        let r = run_type(&client, &base, qt, &universe, &args).await;
        results.push(r);
    }
    let out = json!({
        "label": args.label.clone().unwrap_or_else(|| args.target.clone()),
        "target": args.target,
        "started_at": started_at,
        "manifest": {
            "path": args.manifest.display().to_string(),
            "traces": universe.metas.len(),
            "settled_traces": settled,
            "manifest_every": manifest_every,
            "gen_summary": conn.query_row("SELECT value FROM meta WHERE key = 'gen_summary'", [], |r| r.get::<_, String>(0)).ok().and_then(|s| serde_json::from_str::<Value>(&s).ok()),
        },
        "settings": {
            "count": args.count,
            "duration_s": args.duration.map(|d| Duration::from(d).as_secs_f64()),
            "concurrency": args.concurrency,
            "settle_s": Duration::from(args.settle).as_secs_f64(),
            "instances": args.instances,
        },
        "queries": results,
    });
    std::fs::write(&args.out, serde_json::to_string_pretty(&out)?).with_context(|| format!("writing {}", args.out.display()))?;
    println!("{}", crate::report::markdown(&out));
    if args.strict {
        let bad: Vec<&str> = out["queries"]
            .as_array()
            .map(Vec::as_slice)
            .unwrap_or_default()
            .iter()
            .filter(|q| q["errors"].as_u64().unwrap_or(0) > 0 || q["checks"]["failed"].as_u64().unwrap_or(0) > 0)
            .filter_map(|q| q["name"].as_str())
            .collect();
        if !bad.is_empty() {
            bail!("failed checks or errors in {}", bad.join(", "));
        }
    }
    Ok(out)
}

/// The `--manifest-every` that `gen` recorded in the manifest; 1 for a
/// manifest without it.
fn manifest_every(conn: &Connection) -> Result<u64> {
    let params: Option<String> = conn.query_row("SELECT value FROM meta WHERE key = 'gen_params'", [], |r| r.get(0)).optional()?;
    let Some(params) = params else { return Ok(1) };
    let params: Value = serde_json::from_str(&params).context("parsing gen_params in the manifest")?;
    Ok(params["manifest_every"].as_u64().unwrap_or(1))
}

fn sample<T>(rng: &mut ChaCha8Rng, mut v: Vec<T>, n: usize) -> Vec<T> {
    let n = n.min(v.len());
    for i in 0..n {
        let j = rng.random_range(i..v.len());
        v.swap(i, j);
    }
    v.truncate(n);
    v
}

const SETTLED_SQL: &str = "(t.acked_ns IS NOT NULL AND t.failed = 0 AND t.acked_ns <= :cutoff)";
const WINDOW_SQL: &str = "(t.start_ns <= :end AND t.end_ns >= :start)";

fn window_params(started_ns: u64, window: Duration) -> (i64, i64) {
    let end = started_ns as i64;
    (end - window.as_nanos() as i64, end)
}

fn search_params(q: String, started_ns: u64, window: Duration, limit: u32) -> Vec<(&'static str, String)> {
    let end = started_ns / 1_000_000_000 + 1;
    vec![
        ("q", q),
        ("start", (end - window.as_secs()).to_string()),
        ("end", end.to_string()),
        ("limit", limit.to_string()),
    ]
}

fn build_types(
    conn: &Connection,
    u: &Universe,
    defs: &[SearchDef],
    args: &QueryArgs,
    started_ns: u64,
    cutoff_ns: u64,
    rng: &mut ChaCha8Rng,
) -> Result<Vec<QueryType>> {
    let n = args.instances.max(1);
    let mut types = Vec::new();
    let cutoff = cutoff_ns as i64;

    // Trace by ID, for the most recently acknowledged and the oldest settled traces.
    let oldest_end = args.max_age.map_or(0, |a| started_ns.saturating_sub(Duration::from(a).as_nanos() as u64)) as i64;
    let pick_traces = |order: &str| -> Result<Vec<(String, u32)>> {
        let sql = format!("SELECT t.trace_id, t.span_count FROM traces t WHERE {SETTLED_SQL} AND t.end_ns >= :oldest_end ORDER BY {order} LIMIT :n");
        let mut stmt = conn.prepare(&sql)?;
        let rows = stmt.query_map(rusqlite::named_params! {":cutoff": cutoff, ":oldest_end": oldest_end, ":n": n as i64}, |r| Ok((r.get(0)?, r.get(1)?)))?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    };
    let recent = pick_traces("t.acked_ns DESC")?;
    let oldest = pick_traces("t.start_ns ASC")?;
    for (name, api, ids, proto) in [
        ("trace_v1_recent", "/api/traces/", &recent, false),
        ("trace_v1_oldest", "/api/traces/", &oldest, false),
        ("trace_v2_recent", "/api/v2/traces/", &recent, false),
        ("trace_v2_oldest", "/api/v2/traces/", &oldest, false),
        ("trace_v2_proto_recent", "/api/v2/traces/", &recent, true),
    ] {
        types.push(QueryType {
            name: name.into(),
            description: format!("GET {api}{{id}}{}", if proto { " (protobuf)" } else { "" }),
            window_s: None,
            limit: None,
            instances: ids
                .iter()
                .map(|(id, spans)| Instance {
                    path: format!("{api}{id}"),
                    params: vec![],
                    accept: Some(if proto { "application/protobuf" } else { "application/json" }),
                    check: Check::Trace { expected_spans: *spans, proto },
                })
                .collect(),
        });
    }

    // Exact-value lookups. The three correlation windows share their correlation IDs.
    let mut chosen: HashMap<&str, Vec<String>> = HashMap::new();
    for l in &LOOKUPS {
        let values = if let Some(v) = chosen.get(l.key) {
            v.clone()
        } else {
            let (start, end) = window_params(started_ns, HOUR);
            let sql = format!(
                "SELECT a.value, COUNT(*) AS n, SUM({SETTLED_SQL} AND {WINDOW_SQL}) AS ok
                 FROM trace_attrs a JOIN traces t ON t.id = a.trace
                 WHERE a.key = :key AND a.value <> ''
                 GROUP BY a.value HAVING n <= :limit AND ok >= 1"
            );
            let mut stmt = conn.prepare(&sql)?;
            let rows: Vec<(String, i64)> = stmt
                .query_map(
                    rusqlite::named_params! {":key": l.key, ":limit": l.limit as i64 / 2, ":cutoff": cutoff, ":start": start, ":end": end},
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )?
                .collect::<rusqlite::Result<_>>()?;
            // Half of the values are shared by several traces when the data has such values.
            let (multi, single): (Vec<_>, Vec<_>) = rows.into_iter().partition(|(_, c)| *c > 1);
            let mut v: Vec<String> = sample(rng, multi, n / 2).into_iter().map(|(s, _)| s).collect();
            let rest = n - v.len();
            v.extend(sample(rng, single, rest).into_iter().map(|(s, _)| s));
            chosen.insert(l.key, v.clone());
            v
        };
        let (start, end) = window_params(started_ns, l.window);
        let mut instances = Vec::new();
        for value in values {
            let sql = format!(
                "SELECT t.trace_id, {SETTLED_SQL} AND {WINDOW_SQL},
                        (SELECT group_concat(u.value, char(31)) FROM trace_attrs u WHERE u.trace = t.id AND u.key = 'user_id'),
                        {WINDOW_SQL}
                 FROM trace_attrs a JOIN traces t ON t.id = a.trace WHERE a.key = :key AND a.value = :value"
            );
            let mut stmt = conn.prepare(&sql)?;
            let mut allowed = HashSet::new();
            let mut required = Vec::new();
            let mut users = HashMap::new();
            let rows = stmt.query_map(
                rusqlite::named_params! {":key": l.key, ":value": value, ":cutoff": cutoff, ":start": start, ":end": end},
                |r| Ok((r.get::<_, String>(0)?, r.get::<_, bool>(1)?, r.get::<_, Option<String>>(2)?, r.get::<_, bool>(3)?)),
            )?;
            for row in rows {
                let (tid, req, us, in_window) = row?;
                let id = u128::from_str_radix(&tid, 16)?;
                // A trace outside the requested window must not come back.
                if in_window {
                    allowed.insert(id);
                }
                if req {
                    required.push(id);
                }
                users.insert(id, us.map(|s| s.split('\u{1f}').map(String::from).collect()).unwrap_or_default());
            }
            let mut q = format!(r#"{{ span.{} = "{value}" }}"#, l.key);
            if l.select_user {
                q.push_str(r#" | select(span."user_id")"#);
            }
            instances.push(Instance {
                path: "/api/search".into(),
                params: search_params(q, started_ns, l.window, l.limit),
                accept: None,
                check: Check::Search { allowed: Allowed::Set(allowed), required, limit: l.limit, user_ids: l.select_user.then_some(users) },
            });
        }
        let example = instances.first().map(|i| i.params[0].1.clone()).unwrap_or_default();
        types.push(QueryType {
            name: l.name.into(),
            description: example,
            window_s: Some(l.window.as_secs()),
            limit: Some(l.limit),
            instances,
        });
    }

    // Static searches: one instance each, since the query text does not vary.
    for (d, def) in defs.iter().enumerate() {
        let (start, end) = window_params(started_ns, def.window);
        let required: Vec<u128> = u
            .index
            .iter()
            .filter(|&(_, &i)| {
                let m = &u.metas[i as usize];
                m.settled && m.start_ns as i64 <= end && m.end_ns as i64 >= start && u.matches(i, d, def.spansets.len())
            })
            .map(|(id, _)| *id)
            .collect();
        types.push(QueryType {
            name: def.name.into(),
            description: def.q.clone(),
            window_s: Some(def.window.as_secs()),
            limit: Some(def.limit),
            instances: vec![Instance {
                path: "/api/search".into(),
                params: search_params(def.q.clone(), started_ns, def.window, def.limit),
                accept: None,
                check: Check::Search { allowed: Allowed::Def { d, n: def.spansets.len(), start, end }, required, limit: def.limit, user_ids: None },
            }],
        });
    }

    // Tag discovery over the last hour.
    let (start, end) = window_params(started_ns, HOUR);
    let in_window = |m: &TraceMeta| m.settled && m.start_ns as i64 <= end && m.end_ns as i64 >= start;
    let has_data = u.metas.iter().any(in_window);
    let tag_params = || {
        let end_s = started_ns / 1_000_000_000 + 1;
        vec![("start", (end_s - 3600).to_string()), ("end", end_s.to_string())]
    };
    let span_keys: Vec<String> = if has_data { ALWAYS_SPAN_KEYS.iter().map(|s| s.to_string()).collect() } else { vec![] };
    let resource_keys: Vec<String> = if has_data { vec!["service.name".into()] } else { vec![] };
    for (name, path, v2) in [("tags_v1", "/api/search/tags", false), ("tags_v2", "/api/v2/search/tags", true)] {
        types.push(QueryType {
            name: name.into(),
            description: format!("GET {path}"),
            window_s: Some(3600),
            limit: None,
            instances: vec![Instance {
                path: path.into(),
                params: tag_params(),
                accept: None,
                check: Check::Tags { v2, span: span_keys.clone(), resource: resource_keys.clone() },
            }],
        });
    }
    let services_seen = u.metas.iter().filter(|m| in_window(m)).fold(0u8, |acc, m| acc | m.services);
    let services: BTreeSet<String> =
        (0..SERVICES.len()).filter(|i| services_seen & (1 << i) != 0).map(|i| SERVICES[i].to_string()).collect();
    let distinct = |sql: &str, window_filter: bool| -> Result<BTreeSet<String>> {
        let sql = if window_filter { format!("{sql} AND {SETTLED_SQL} AND {WINDOW_SQL}") } else { sql.to_string() };
        let mut stmt = conn.prepare(&sql)?;
        let named: Vec<(&str, &dyn rusqlite::ToSql)> = if window_filter {
            vec![(":cutoff", &cutoff), (":start", &start), (":end", &end)]
        } else {
            vec![]
        };
        let rows = stmt.query_map(named.as_slice(), |r| r.get::<_, String>(0))?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    };
    let status_sql = "SELECT DISTINCT CAST(g.http_status AS TEXT) FROM span_groups g JOIN traces t ON t.id = g.trace WHERE g.http_status IS NOT NULL";
    // `WHERE 1` gives `distinct` a WHERE clause to append its window conditions to.
    let name_sql = "SELECT DISTINCT n.name FROM traces t JOIN names n ON n.id = t.root_name WHERE 1";
    let all_names: BTreeSet<String> = conn
        .prepare("SELECT name FROM names")?
        .query_map([], |r| r.get(0))?
        .collect::<rusqlite::Result<_>>()?;
    for (name, tag, ty, required, known) in [
        ("tag_values_service", "resource.service.name", "string", services, SERVICES.iter().map(|s| s.to_string()).collect()),
        ("tag_values_status_code", "span.http.status_code", "int", distinct(status_sql, true)?, distinct(status_sql, false)?),
        ("tag_values_name", "name", "string", distinct(name_sql, true)?, all_names),
    ] {
        types.push(QueryType {
            name: name.into(),
            description: format!("GET /api/v2/search/tag/{tag}/values"),
            window_s: Some(3600),
            limit: None,
            instances: vec![Instance {
                path: format!("/api/v2/search/tag/{tag}/values"),
                params: tag_params(),
                accept: None,
                check: Check::TagValues { ty, required, known },
            }],
        });
    }
    types.extend(metrics_types(conn, args, started_ns, cutoff_ns)?);
    Ok(types)
}

/// TraceQL metrics over the last hour with a 60 s step, as the Grafana
/// dashboards and Traces Drilldown issue them.
fn metrics_types(conn: &Connection, args: &QueryArgs, started_ns: u64, cutoff_ns: u64) -> Result<Vec<QueryType>> {
    const STEP: u64 = 60;
    // Tempo widens a range to whole steps, so the range is whole steps
    // already, and every span that starts in it is counted.
    let end_s = (started_ns / 1_000_000_000 + 1).saturating_sub(Duration::from(args.metrics_offset).as_secs()).next_multiple_of(STEP);
    let start_s = end_s - 3600;
    let counts = |errors_only: bool| -> Result<BTreeMap<String, (u64, u64)>> {
        let sql = format!(
            "SELECT g.service,
                    SUM(CASE WHEN {SETTLED_SQL} AND t.start_ns >= :start AND t.end_ns < :end THEN g.count ELSE 0 END),
                    SUM(g.count)
             FROM span_groups g JOIN traces t ON t.id = g.trace
             WHERE t.start_ns <= :end AND t.end_ns >= :start {}
             GROUP BY g.service",
            if errors_only { "AND g.error = 1" } else { "" }
        );
        let s = 1_000_000_000i64;
        let mut stmt = conn.prepare(&sql)?;
        let rows = stmt.query_map(
            rusqlite::named_params! {
                ":cutoff": cutoff_ns as i64, ":start": start_s as i64 * s, ":end": end_s as i64 * s,
            },
            |r| Ok((r.get::<_, i64>(0)?, r.get::<_, i64>(1)?, r.get::<_, i64>(2)?)),
        )?;
        let mut out = BTreeMap::new();
        for r in rows {
            let (svc, lo, hi) = r?;
            out.insert(SERVICES[svc as usize].to_string(), (lo as u64, hi as u64));
        }
        Ok(out)
    };
    let errors = counts(true)?;
    let all = counts(false)?;
    let range = |q: &str| vec![("q", q.to_string()), ("start", start_s.to_string()), ("end", end_s.to_string()), ("step", format!("{STEP}s"))];
    let errors_q = "{ status = error } | count_over_time() by (resource.service.name)";
    let mut out = Vec::new();
    for (name, path, q, bounds, per_second, instant) in [
        ("metrics_errors_by_service_1h", "/api/metrics/query_range", errors_q.to_string(), Some(errors.clone()), None, false),
        ("metrics_rate_by_service_1h", "/api/metrics/query_range", "{ } | rate() by (resource.service.name)".to_string(), Some(all), Some(STEP as f64), false),
        (
            "metrics_p90_by_name_1h",
            "/api/metrics/query_range",
            format!(r#"{{ resource.service.name = "{MEDIA_API}" }} | quantile_over_time(duration, .9) by (name)"#),
            None,
            None,
            false,
        ),
        ("metrics_errors_instant_1h", "/api/metrics/query", errors_q.to_string(), Some(errors), None, true),
    ] {
        let mut params = range(&q);
        if instant {
            params.retain(|(k, _)| *k != "step");
        }
        out.push(QueryType {
            name: name.into(),
            description: q,
            window_s: Some(3600),
            limit: None,
            instances: vec![Instance {
                path: path.into(),
                params,
                accept: None,
                check: Check::Metrics { bounds: if args.allow_foreign { bounds.map(|b| b.into_iter().map(|(k, (lo, _))| (k, (lo, u64::MAX))).collect()) } else { bounds }, per_second, instant },
            }],
        });
    }
    Ok(out)
}

async fn run_type(client: &reqwest::Client, base: &str, qt: QueryType, u: &Arc<Universe>, args: &QueryArgs) -> Value {
    let QueryType { name, description, window_s, limit, instances } = qt;
    if instances.is_empty() {
        return json!({ "name": name, "description": description, "requests": 0, "skipped_reason": "no instances: the manifest has no suitable data" });
    }
    let instances = Arc::new(instances);
    let counter = Arc::new(AtomicU64::new(0));
    let hist = Arc::new(Mutex::new(new_histogram()));
    #[derive(Default)]
    struct Agg {
        errors: u64,
        error_samples: BTreeMap<String, u64>,
        passed: u64,
        failed: u64,
        failure_samples: BTreeMap<String, u64>,
        inspected: Vec<u64>,
        returned: Vec<u64>,
        select_values: u64,
    }
    let agg = Arc::new(Mutex::new(Agg::default()));
    let deadline = args.duration.map(|d| Instant::now() + Duration::from(d));
    let count = args.count;
    let start = Instant::now();
    let mut tasks = Vec::new();
    for _ in 0..args.concurrency.max(1) {
        let (client, base, instances, counter, hist, agg, u) =
            (client.clone(), base.to_string(), instances.clone(), counter.clone(), hist.clone(), agg.clone(), u.clone());
        let allow_foreign = args.allow_foreign;
        tasks.push(tokio::spawn(async move {
            loop {
                let i = counter.fetch_add(1, Relaxed);
                match deadline {
                    Some(d) if Instant::now() >= d => break,
                    None if i >= count => break,
                    _ => {}
                }
                let inst = &instances[(i % instances.len() as u64) as usize];
                let mut req = client.get(format!("{base}{}", inst.path)).query(&inst.params);
                if let Some(a) = inst.accept {
                    req = req.header("accept", a);
                }
                let t = Instant::now();
                let resp = req.send().await;
                let result = match resp {
                    Ok(r) => {
                        let status = r.status();
                        r.bytes().await.map(|b| (status, b))
                    }
                    Err(e) => Err(e),
                };
                let us = t.elapsed().as_micros() as u64;
                hist.lock().unwrap().saturating_record(us.max(1));
                let mut a = agg.lock().unwrap();
                match result {
                    Err(e) => {
                        a.errors += 1;
                        *a.error_samples.entry(truncate(&format!("request: {e}"))).or_default() += 1;
                    }
                    Ok((status, body)) if !status.is_success() && !(status.as_u16() == 404 && matches!(inst.check, Check::Trace { .. })) => {
                        a.errors += 1;
                        let text = String::from_utf8_lossy(&body);
                        *a.error_samples.entry(truncate(&format!("HTTP {}: {}", status.as_u16(), text.trim()))).or_default() += 1;
                    }
                    Ok((status, body)) => {
                        let o = check(&inst.check, status.as_u16(), &body, &u, allow_foreign).unwrap_or_else(|o| o);
                        match o.verdict {
                            Verdict::Pass => a.passed += 1,
                            Verdict::Fail(m) => {
                                a.failed += 1;
                                *a.failure_samples.entry(truncate(&m)).or_default() += 1;
                            }
                        }
                        a.inspected.extend(o.inspected_bytes);
                        a.returned.extend(o.returned);
                        a.select_values += o.select_values;
                    }
                }
            }
        }));
    }
    for t in tasks {
        let _ = t.await;
    }
    let wall = start.elapsed().as_secs_f64();
    let h = hist.lock().unwrap();
    let a = agg.lock().unwrap();
    let requests = h.len();
    let mean = |v: &[u64]| if v.is_empty() { Value::Null } else { json!((v.iter().sum::<u64>() as f64 / v.len() as f64).round()) };
    let top = |m: &BTreeMap<String, u64>| {
        let mut v: Vec<_> = m.iter().collect();
        v.sort_by(|x, y| y.1.cmp(x.1));
        v.into_iter().take(5).map(|(k, n)| json!({ "message": k, "count": n })).collect::<Vec<_>>()
    };
    json!({
        "name": name,
        "description": description,
        "window_s": window_s,
        "limit": limit,
        "instances": instances.len(),
        "requests": requests,
        "errors": a.errors,
        "error_samples": top(&a.error_samples),
        "latency_ms": percentiles_ms(&h),
        "qps": if wall > 0.0 { (requests as f64 / wall * 100.0).round() / 100.0 } else { 0.0 },
        "checks": { "passed": a.passed, "failed": a.failed },
        "failure_samples": top(&a.failure_samples),
        "inspected_bytes": { "mean": mean(&a.inspected), "max": a.inspected.iter().max() },
        "returned_traces_mean": mean(&a.returned),
        "select_user_id_values": a.select_values,
    })
}

/// `s` on one line, cut to at most 300 bytes at a character boundary.
pub(crate) fn truncate(s: &str) -> String {
    let mut s = s.replace('\n', " ");
    if s.len() > 300 {
        let mut cut = 300;
        while !s.is_char_boundary(cut) {
            cut -= 1;
        }
        s.truncate(cut);
    }
    s
}

/// Parses a trace ID as Tempo prints it: lowercase hex, possibly without leading zeros.
fn parse_trace_id(s: &str) -> Option<u128> {
    if s.is_empty() || s.len() > 32 {
        return None;
    }
    u128::from_str_radix(s, 16).ok()
}

fn json_u64(v: &Value) -> Option<u64> {
    v.as_u64().or_else(|| v.as_str().and_then(|s| s.parse().ok()))
}

fn count_spans(v: &Value) -> u64 {
    match v {
        Value::Object(m) => m
            .iter()
            .map(|(k, v)| match (k.as_str(), v) {
                ("spans", Value::Array(a)) => a.len() as u64,
                _ => count_spans(v),
            })
            .sum(),
        Value::Array(a) => a.iter().map(count_spans).sum(),
        _ => 0,
    }
}

/// `tempopb.TraceByIDResponse`. Its `Trace` message shares field 1 (repeated
/// ResourceSpans) with OTLP's `TracesData`, so that type decodes it.
#[derive(Clone, PartialEq, Message)]
struct TraceByIdResponse {
    #[prost(message, optional, tag = "1")]
    trace: Option<opentelemetry_proto::tonic::trace::v1::TracesData>,
    #[prost(message, optional, tag = "2")]
    metrics: Option<TraceByIdMetrics>,
}

#[derive(Clone, PartialEq, Message)]
struct TraceByIdMetrics {
    #[prost(uint64, tag = "1")]
    inspected_bytes: u64,
}

fn fail(msg: String) -> Outcome {
    Outcome { verdict: Verdict::Fail(msg), inspected_bytes: None, returned: None, select_values: 0 }
}

fn json(body: &[u8]) -> Result<Value, Outcome> {
    serde_json::from_slice(body).map_err(|e| fail(format!("JSON decode: {e}")))
}

/// The outcome of a response; `Err` is a failure found before the content
/// was checked.
fn check(c: &Check, status: u16, body: &[u8], u: &Universe, allow_foreign: bool) -> Result<Outcome, Outcome> {
    match c {
        Check::Trace { expected_spans, proto } => {
            if status == 404 {
                return Err(fail("trace not found (404)".into()));
            }
            let (spans, inspected) = if *proto {
                let r = TraceByIdResponse::decode(body).map_err(|e| fail(format!("protobuf decode: {e}")))?;
                let spans = r.trace.iter().flat_map(|t| &t.resource_spans).flat_map(|rs| &rs.scope_spans).map(|ss| ss.spans.len() as u64).sum();
                (spans, r.metrics.map(|m| m.inspected_bytes))
            } else {
                let v = json(body)?;
                (count_spans(&v), json_u64(&v["metrics"]["inspectedBytes"]))
            };
            let verdict = if spans == *expected_spans as u64 {
                Verdict::Pass
            } else {
                Verdict::Fail(format!("expected {expected_spans} spans, got {spans}"))
            };
            Ok(Outcome { verdict, inspected_bytes: inspected, returned: Some(spans), select_values: 0 })
        }
        Check::Search { allowed, required, limit, user_ids } => {
            let v = json(body)?;
            let inspected = json_u64(&v["metrics"]["inspectedBytes"]);
            let traces = v["traces"].as_array().map(Vec::as_slice).unwrap_or_default();
            let mut seen = HashSet::new();
            let (mut wrong, mut foreign, mut dup, mut bad_select, mut select_values) = (vec![], vec![], 0, vec![], 0);
            for t in traces {
                let tid = t["traceID"].as_str().unwrap_or_default();
                let Some(id) = parse_trace_id(tid) else {
                    wrong.push(format!("unparseable traceID {tid:?}"));
                    continue;
                };
                if !seen.insert(id) {
                    dup += 1;
                }
                let ok = match allowed {
                    Allowed::Set(s) => s.contains(&id),
                    Allowed::Def { d, n, start, end } => u.index.get(&id).is_some_and(|&i| {
                        let m = &u.metas[i as usize];
                        m.start_ns as i64 <= *end && m.end_ns as i64 >= *start && u.matches(i, *d, *n)
                    }),
                };
                if !ok {
                    if u.index.contains_key(&id) {
                        wrong.push(format!("{id:032x}"));
                    } else {
                        foreign.push(format!("{id:032x}"));
                    }
                }
                // A trace outside the manifest has no known user IDs; the
                // foreign check above covers it.
                if let Some(users) = user_ids.as_ref().filter(|_| u.index.contains_key(&id)) {
                    // `spanSet` repeats the first of `spanSets`; read it only when `spanSets` is absent.
                    let sets: Vec<&serde_json::Value> = match t["spanSets"].as_array() {
                        Some(a) => a.iter().collect(),
                        None => t.get("spanSet").into_iter().collect(),
                    };
                    let sets = sets.into_iter();
                    for span in sets.flat_map(|s| s["spans"].as_array().map(Vec::as_slice).unwrap_or_default()) {
                        for a in span["attributes"].as_array().map(Vec::as_slice).unwrap_or_default() {
                            if a["key"] == "user_id" {
                                select_values += 1;
                                let val = a["value"]["stringValue"].as_str().unwrap_or_default();
                                if !users.get(&id).is_some_and(|us| us.iter().any(|x| x == val)) {
                                    bad_select.push(format!("{id:032x} user_id={val:?}"));
                                }
                            }
                        }
                    }
                }
            }
            let mut problems = Vec::new();
            if !wrong.is_empty() {
                problems.push(format!("{} returned traces do not match the query (e.g. {})", wrong.len(), wrong[0]));
            }
            if !foreign.is_empty() && !allow_foreign {
                problems.push(format!("{} returned traces are not in the manifest (e.g. {})", foreign.len(), foreign[0]));
            }
            if dup > 0 {
                problems.push(format!("{dup} duplicate traces"));
            }
            if traces.len() > *limit as usize {
                problems.push(format!("{} traces returned for limit {limit}", traces.len()));
            }
            if !bad_select.is_empty() {
                problems.push(format!("{} selected user_id values do not match (e.g. {})", bad_select.len(), bad_select[0]));
            }
            // With at least `limit` expected traces, a full answer has `limit` of them.
            if required.len() >= *limit as usize && traces.len() < *limit as usize {
                problems.push(format!("{} traces returned although at least {limit} match", traces.len()));
            }
            // Recall is checkable only when neither the expected set nor the answer hit the limit.
            if required.len() < *limit as usize && traces.len() < *limit as usize {
                let missing: Vec<_> = required.iter().filter(|id| !seen.contains(id)).collect();
                if !missing.is_empty() {
                    problems.push(format!("{} of {} expected traces missing (e.g. {:032x})", missing.len(), required.len(), missing[0]));
                }
            }
            let verdict = if problems.is_empty() { Verdict::Pass } else { Verdict::Fail(problems.join("; ")) };
            Ok(Outcome { verdict, inspected_bytes: inspected, returned: Some(traces.len() as u64), select_values })
        }
        Check::Tags { v2, span, resource } => {
            let v = json(body)?;
            let strs = |a: &Value| -> BTreeSet<String> {
                a.as_array().map(Vec::as_slice).unwrap_or_default().iter().filter_map(|s| s.as_str().map(String::from)).collect()
            };
            let (span_got, resource_got) = if *v2 {
                let scopes = v["scopes"].as_array().map(Vec::as_slice).unwrap_or_default();
                let scope = |n: &str| scopes.iter().find(|s| s["name"] == n).map(|s| strs(&s["tags"])).unwrap_or_default();
                (scope("span"), scope("resource"))
            } else {
                let all = strs(&v["tagNames"]);
                (all.clone(), all)
            };
            let missing: Vec<_> = span.iter().filter(|k| !span_got.contains(*k)).chain(resource.iter().filter(|k| !resource_got.contains(*k))).collect();
            let verdict = if missing.is_empty() { Verdict::Pass } else { Verdict::Fail(format!("missing tags {missing:?}")) };
            Ok(Outcome { verdict, inspected_bytes: json_u64(&v["metrics"]["inspectedBytes"]), returned: Some(span_got.len() as u64), select_values: 0 })
        }
        Check::TagValues { ty, required, known } => {
            let v = json(body)?;
            let values = v["tagValues"].as_array().map(Vec::as_slice).unwrap_or_default();
            let mut got = BTreeSet::new();
            let mut problems = Vec::new();
            for tv in values {
                let val = tv["value"].as_str().unwrap_or_default().to_string();
                if tv["type"] != *ty {
                    problems.push(format!("value {val:?} has type {}, expected {ty}", tv["type"]));
                }
                if !allow_foreign && !known.contains(&val) {
                    problems.push(format!("unknown value {val:?}"));
                }
                got.insert(val);
            }
            let missing: Vec<_> = required.difference(&got).collect();
            if !missing.is_empty() {
                problems.push(format!("missing values {missing:?}"));
            }
            let verdict = if problems.is_empty() { Verdict::Pass } else { Verdict::Fail(problems.join("; ")) };
            Ok(Outcome { verdict, inspected_bytes: json_u64(&v["metrics"]["inspectedBytes"]), returned: Some(got.len() as u64), select_values: 0 })
        }
        Check::Metrics { bounds, per_second, instant } => {
            let v = json(body)?;
            let series = v["series"].as_array().map(Vec::as_slice).unwrap_or_default();
            let num = |x: &Value| x.as_f64().or_else(|| x.as_str().and_then(|s| s.parse().ok()));
            let mut problems = Vec::new();
            let mut totals: BTreeMap<String, f64> = BTreeMap::new();
            for s in series {
                let label = s["labels"]
                    .as_array()
                    .and_then(|l| l.first())
                    .map(|l| l["value"]["stringValue"].as_str().unwrap_or_default().to_string())
                    .unwrap_or_default();
                let values: Vec<Option<f64>> =
                    if *instant { vec![num(&s["value"])] } else { s["samples"].as_array().map(Vec::as_slice).unwrap_or_default().iter().map(|x| num(&x["value"])).collect() };
                if values.iter().any(|x| x.is_none_or(|x| !x.is_finite() && !x.is_nan())) {
                    problems.push(format!("series {label:?} has a missing or infinite value"));
                }
                // Tempo reports empty quantile buckets as NaN.
                let total: f64 = values.iter().flatten().filter(|x| !x.is_nan()).sum::<f64>() * per_second.unwrap_or(1.0);
                *totals.entry(label).or_default() += total;
            }
            match bounds {
                Some(b) => {
                    for (svc, &(lo, hi)) in b {
                        let got = totals.get(svc).copied().unwrap_or(0.0).round() as u64;
                        if got < lo || got > hi {
                            problems.push(format!("{svc}: {got} spans, expected {lo} to {hi}"));
                        }
                    }
                }
                None if series.is_empty() => problems.push("no series".into()),
                None => {}
            }
            let verdict = if problems.is_empty() { Verdict::Pass } else { Verdict::Fail(problems.join("; ")) };
            Ok(Outcome { verdict, inspected_bytes: json_u64(&v["metrics"]["inspectedBytes"]), returned: Some(series.len() as u64), select_values: 0 })
        }
    }
}
