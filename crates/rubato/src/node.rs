//! A node: accepts spans and answers queries, alone or as part of a cluster.
//!
//! A node answers local queries from its own store and from the stores of
//! node directories it has adopted. In a cluster, the node that receives a
//! request coordinates it across all live nodes.

use std::collections::BTreeSet;
use std::sync::Arc;

use anyhow::{Result, anyhow};
use opentelemetry_proto::tonic::trace::v1::ResourceSpans;
use parking_lot::RwLock;

use crate::otlp::{self, Fragment, TraceId};
use crate::segment::IndexValue;
use crate::store::{Hit, Store};

pub struct Node {
    pub name: String,
    pub store: Arc<Store>,
    pub cluster: Option<Arc<crate::cluster::Cluster>>,
    /// Stores of other nodes' directories that this node maintains and serves.
    pub adopted: RwLock<Vec<(String, Arc<Store>)>>,
    /// Copies accepted exports to another OTLP endpoint.
    pub tee: Option<crate::tee::Tee>,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct SearchRequest {
    pub query: String,
    pub start_ns: u64,
    pub end_ns: u64,
    pub limit: usize,
    pub spss: usize,
}

#[derive(Debug, Default, Clone, serde::Serialize, serde::Deserialize)]
pub struct SearchResult {
    pub hits: Vec<Hit>,
    pub inspected_bytes: u64,
    pub inspected_traces: u64,
    pub segments: u64,
    pub nodes: u32,
    pub failed_nodes: u32,
}

impl SearchResult {
    /// Adds another node's result, combining hits of the same trace.
    pub fn absorb(&mut self, other: SearchResult) {
        self.inspected_bytes += other.inspected_bytes;
        self.inspected_traces += other.inspected_traces;
        self.segments += other.segments;
        self.nodes += other.nodes;
        self.failed_nodes += other.failed_nodes;
        let mut index: std::collections::HashMap<TraceId, usize> = self.hits.iter().enumerate().map(|(i, h)| (h.trace_id, i)).collect();
        for h in other.hits {
            match index.get(&h.trace_id) {
                Some(&i) => self.hits[i].combine(h),
                None => {
                    index.insert(h.trace_id, self.hits.len());
                    self.hits.push(h);
                }
            }
        }
    }

    pub fn finish(&mut self, limit: usize) {
        self.hits.sort_by_key(|h| std::cmp::Reverse(h.start_ns));
        self.hits.truncate(limit);
    }
}

/// An export that does not decode: the client's error, not the server's.
#[derive(Debug, thiserror::Error)]
#[error("invalid OTLP protobuf: {0}")]
pub struct InvalidExport(pub String);

#[derive(Debug, thiserror::Error)]
pub enum QueryError {
    #[error("invalid TraceQL query: {0}")]
    BadQuery(String),
    #[error(transparent)]
    Internal(#[from] anyhow::Error),
}

/// The most points one metrics series may have, as in Prometheus. Each series
/// allocates its points up front, so this bounds the memory of one query.
pub const MAX_METRICS_POINTS: u64 = 11_000;

/// Checks the points per series of a range and step that `Query::metrics`
/// accepted.
fn check_points(start_ns: u64, end_ns: u64, step_ns: u64) -> Result<(), QueryError> {
    let points = ((end_ns - start_ns) / step_ns).saturating_add(1);
    if points > MAX_METRICS_POINTS {
        return Err(QueryError::BadQuery(format!(
            "range and step give {points} points per series; the limit is {MAX_METRICS_POINTS}, use a larger step"
        )));
    }
    Ok(())
}

impl Node {
    pub fn new(name: String, store: Arc<Store>, cluster: Option<Arc<crate::cluster::Cluster>>) -> Node {
        Node { name, store, cluster, adopted: RwLock::new(Vec::new()), tee: None }
    }

    /// The node's own store followed by its adopted stores, with the names
    /// of their directories: a query over these stores covers those
    /// directories.
    pub fn local_stores(&self) -> (Vec<String>, Vec<Arc<Store>>) {
        let adopted = self.adopted.read();
        std::iter::once((self.name.clone(), self.store.clone())).chain(adopted.iter().cloned()).unzip()
    }

    /// The stores a query here answers for: in a cluster, only those of
    /// directories whose lease this process holds and renewed within the
    /// fence interval. A process whose renewals stall, or that missed a newer
    /// claim, may no longer be the only holder, so its answer leaves those
    /// directories to the coordinator, which reads them through a view or
    /// counts them as incomplete. In a cluster each directory is named with
    /// the epoch it is held under, as `name@epoch`.
    fn query_stores(&self) -> (Vec<String>, Vec<Arc<Store>>) {
        let (dirs, stores) = self.local_stores();
        let Some(c) = &self.cluster else { return (dirs, stores) };
        dirs.into_iter().zip(stores).filter_map(|(d, s)| Some((format!("{d}@{}", c.membership.commit_epoch(&d)?), s))).unzip()
    }

    /// Accepts a decoded OTLP export, as `ingest_encoded` does.
    pub async fn ingest(self: &Arc<Self>, batches: Vec<ResourceSpans>) -> Result<usize> {
        // the bytes of an ExportTraceServiceRequest: both messages hold the spans in field 1
        let body = otlp::encode(&batches);
        self.ingest_encoded(&body).await
    }

    /// Accepts an encoded OTLP export (an `ExportTraceServiceRequest`): stores
    /// it here, and in a cluster lets the forwarder move other owners' traces
    /// to them. Returns the spans rejected for a trace ID that is not 16
    /// bytes or values nested too deeply. An export that does not decode is
    /// an error of kind `InvalidExport`.
    pub async fn ingest_encoded(self: &Arc<Self>, body: &[u8]) -> Result<usize> {
        self.accept(body, true).await
    }

    /// Accepts an export that a tee copied here, as `ingest_encoded` does,
    /// without copying it again.
    pub async fn ingest_copy(self: &Arc<Self>, body: &[u8]) -> Result<usize> {
        if let Some(t) = &self.tee {
            t.stats.looped.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
        self.accept(body, false).await
    }

    async fn accept(self: &Arc<Self>, body: &[u8], copy: bool) -> Result<usize> {
        let started = crate::rt::now();
        let (traces, dropped) = otlp::decode_split(body).map_err(|e| anyhow::Error::new(InvalidExport(format!("{e:#}"))))?;
        crate::latency::SPLIT.observe(crate::rt::elapsed(started));
        if dropped > 0 {
            tracing::debug!(dropped, "rejected spans with invalid trace IDs or values nested too deeply");
        }
        match &self.cluster {
            // Stored here first, so the push waits for one local WAL commit;
            // the forwarder then moves other owners' traces to them.
            Some(c) => {
                c.check_accepting()?;
                let tids: Vec<_> = traces.iter().map(|t| t.trace_id).collect();
                self.store.push(traces).await?;
                // Owners are looked up once the traces are live: the forwarder
                // requeues live traces after a membership change, so a change
                // during the push is not missed.
                c.enqueue_transit(c.not_owned(tids));
            }
            None => self.store.push(traces).await?,
        }
        if let Some(t) = self.tee.as_ref().filter(|_| copy) {
            t.send(body.to_vec());
        }
        crate::latency::PUSH.observe(crate::rt::elapsed(started));
        Ok(dropped)
    }

    /// Stores fragments that a peer forwarded to this node as their owner.
    pub async fn ingest_owned(&self, frags: Vec<otlp::SplitTrace>) -> Result<()> {
        if let Some(c) = &self.cluster {
            c.check_accepting()?;
        }
        self.store.push_handed(frags).await
    }

    /// Finds a trace, with the number of parts of the data that may hold
    /// more of it and did not answer or could not be read. Finding nothing
    /// while such a part exists is an error, not a missing trace.
    pub async fn find_trace(self: &Arc<Self>, tid: TraceId) -> Result<(Option<Fragment>, u32)> {
        let (frag, incomplete) = match &self.cluster {
            Some(c) => c.find_trace(self, tid).await,
            None => self.find_trace_local(tid).await?.0,
        };
        if frag.is_none() && incomplete > 0 {
            anyhow::bail!("trace not found, and {incomplete} of the parts of the data that may hold it did not answer or could not be read");
        }
        Ok((frag, incomplete))
    }

    /// The trace in this node's stores, with how many of them miss segments
    /// that they could not open, and the directories read.
    pub async fn find_trace_local(&self, tid: TraceId) -> Result<((Option<Fragment>, u32), Vec<String>)> {
        let (dirs, stores) = self.query_stores();
        Ok((Self::find_trace_in(stores, tid).await?, dirs))
    }

    /// The trace in `stores`, with how many of them miss segments that they
    /// could not open.
    pub async fn find_trace_in(stores: Vec<Arc<Store>>, tid: TraceId) -> Result<(Option<Fragment>, u32)> {
        crate::rt::blocking(move || {
            let (mut frags, mut incomplete) = (Vec::new(), 0);
            for s in stores {
                let (f, missing) = s.find_trace_checked(&tid)?;
                frags.extend(f);
                incomplete += u32::from(missing);
            }
            Ok(((!frags.is_empty()).then(|| otlp::merge(frags)), incomplete))
        })
        .await?
    }

    pub async fn search(self: &Arc<Self>, req: SearchRequest) -> Result<SearchResult, QueryError> {
        let q = traceql::parse(&req.query).map_err(|e| QueryError::BadQuery(e.to_string()))?;
        if q.kind() != traceql::QueryKind::Search {
            return Err(QueryError::BadQuery("a metrics query must use /api/metrics/query_range".into()));
        }
        if let Some(c) = &self.cluster {
            return Ok(c.search(self, req, crate::store::most_recent(&q)).await?);
        }
        Ok(self.search_local(req).await?.0)
    }

    pub async fn search_local(&self, req: SearchRequest) -> Result<(SearchResult, Vec<String>)> {
        let (dirs, stores) = self.query_stores();
        Ok((Self::search_in(stores, req).await?, dirs))
    }

    pub async fn search_in(stores: Vec<Arc<Store>>, req: SearchRequest) -> Result<SearchResult> {
        crate::rt::blocking(move || {
            let q = traceql::parse(&req.query).map_err(|e| anyhow!("{e}"))?;
            let most_recent = crate::store::most_recent(&q);
            let mut out = SearchResult { nodes: 1, ..Default::default() };
            for s in stores {
                // Any `limit` matches answer the search, so once earlier
                // stores filled it, later ones are not read; the newest need
                // every store. Each store is asked for the whole limit: a
                // trace in two stores counts once, so a store asked only for
                // what the others left could leave the node short while it
                // holds more, and the coordinator would not ask it again.
                if !most_recent && out.hits.len() >= req.limit {
                    break;
                }
                let (hits, stats) = s.search(&q, req.start_ns, req.end_ns, req.limit, req.spss)?;
                use std::sync::atomic::Ordering::Relaxed;
                out.absorb(SearchResult {
                    hits,
                    inspected_bytes: stats.bytes.load(Relaxed),
                    inspected_traces: stats.traces.load(Relaxed),
                    segments: stats.segments as u64,
                    nodes: 0,
                    // Segments the store could not open are missing.
                    failed_nodes: u32::from(stats.incomplete),
                });
            }
            out.finish(req.limit);
            Ok(out)
        })
        .await?
    }

    /// The metrics partial of this node's stores, with how many of them miss
    /// segments that they could not open, and the directories read.
    pub async fn metrics_local(&self, query: String, start_ns: u64, end_ns: u64, step_ns: u64) -> Result<((traceql::MetricsPartial, u32), Vec<String>)> {
        let (dirs, stores) = self.query_stores();
        Ok((Self::metrics_in(stores, query, start_ns, end_ns, step_ns).await?, dirs))
    }

    /// The metrics partial of `stores`, with how many of them miss segments
    /// that they could not open, as a search counts them.
    pub async fn metrics_in(stores: Vec<Arc<Store>>, query: String, start_ns: u64, end_ns: u64, step_ns: u64) -> Result<(traceql::MetricsPartial, u32)> {
        let q = traceql::parse(&query).map_err(|e| anyhow!("{e}"))?;
        // One evaluator per scan thread: a scan runs its callbacks on at most
        // that many threads at once, so a callback always finds a free one.
        // Their partial states merge like those of separate nodes.
        let threads = stores.iter().map(|s| s.search_threads()).max().unwrap_or(1);
        let pool = (0..threads)
            .map(|_| q.metrics(start_ns, end_ns, step_ns).map(parking_lot::Mutex::new))
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| anyhow!("{e}"))?;
        check_points(start_ns, end_ns, step_ns)?;
        let (from, to) = pool[0].lock().window();
        let (pool, incomplete) = crate::rt::blocking(move || -> Result<(Vec<parking_lot::Mutex<traceql::MetricsEvaluator>>, u32)> {
            let mut incomplete = 0;
            for s in stores {
                let stats = s.scan(q.prefilter(), from, to, |_, view| {
                    // Should the count above ever fall short, the scan panics,
                    // which fails the query instead of spinning.
                    let mut ev = pool.iter().find_map(|e| e.try_lock()).expect("a free evaluator");
                    ev.observe(view);
                    true
                })?;
                incomplete += u32::from(stats.incomplete);
            }
            Ok((pool, incomplete))
        })
        .await??;
        let mut partials = pool.into_iter().map(|e| e.into_inner().into_partial());
        let mut out = partials.next().expect("at least one evaluator");
        for p in partials {
            out.merge(p).map_err(|e| anyhow!(e))?;
        }
        Ok((out, incomplete))
    }

    /// Evaluates a metrics query over the cluster. Returns the series and the
    /// number of parts of the data that are missing from them.
    pub async fn metrics(self: &Arc<Self>, query: String, start_ns: u64, end_ns: u64, step_ns: u64) -> Result<(Vec<traceql::Series>, u32), QueryError> {
        let q = traceql::parse(&query).map_err(|e| QueryError::BadQuery(e.to_string()))?;
        // The checks every part repeats, made here so that a bad query or
        // range is the caller's error rather than a failure of every part.
        q.metrics(start_ns, end_ns, step_ns).map_err(|e| QueryError::BadQuery(e.to_string()))?;
        check_points(start_ns, end_ns, step_ns)?;
        if let Some(max) = self.store.cfg.metrics_max_duration
            && end_ns - start_ns > max.as_nanos() as u64
        {
            return Err(QueryError::BadQuery(format!(
                "metrics query range of {}s exceeds the maximum of {}s (--metrics-max-duration-secs)",
                (end_ns - start_ns) / 1_000_000_000,
                max.as_secs()
            )));
        }
        let (partial, failed) = match &self.cluster {
            Some(c) => c.metrics(self, query, start_ns, end_ns, step_ns).await?,
            None => self.metrics_local(query, start_ns, end_ns, step_ns).await?.0,
        };
        Ok((partial.finish(&q), failed))
    }

    /// Tag names of this node's stores. The catalog queries block, and wait
    /// for a cut's commit, so they run on a blocking thread.
    pub async fn tag_names_local(&self, window: (u64, u64)) -> Result<(Vec<(i64, String)>, Vec<String>)> {
        let (dirs, stores) = self.query_stores();
        let names = crate::rt::blocking(move || {
            let mut out = BTreeSet::new();
            for s in stores {
                out.extend(s.tag_names(window)?);
            }
            anyhow::Ok(out.into_iter().collect())
        })
        .await??;
        Ok((names, dirs))
    }

    pub async fn tag_values_local(&self, scope: Option<i64>, key: String, window: (u64, u64)) -> Result<(Vec<IndexValue>, Vec<String>)> {
        let (dirs, stores) = self.query_stores();
        let values = crate::rt::blocking(move || {
            let mut out = BTreeSet::new();
            for s in stores {
                out.extend(s.tag_values(scope, &key, window)?);
            }
            anyhow::Ok(out.into_iter().collect())
        })
        .await??;
        Ok((values, dirs))
    }

    pub async fn tag_names(self: &Arc<Self>, window: (u64, u64)) -> Result<Vec<(i64, String)>> {
        match &self.cluster {
            Some(c) => Ok(c.tag_names(self, window).await),
            None => Ok(self.tag_names_local(window).await?.0),
        }
    }

    pub async fn tag_values(self: &Arc<Self>, scope: Option<i64>, key: String, window: (u64, u64)) -> Result<Vec<IndexValue>> {
        match &self.cluster {
            Some(c) => Ok(c.tag_values(self, scope, key, window).await),
            None => Ok(self.tag_values_local(scope, key, window).await?.0),
        }
    }
}
