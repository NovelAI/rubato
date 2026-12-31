# traceql

The crate parses and evaluates TraceQL with the semantics of Grafana Tempo v2.8.2. The storage engine of rubato uses it in three steps. It calls `parse`, reads `Query::prefilter` to choose candidate traces from indexes and block summaries, and evaluates each candidate trace with `Query::eval_search` or a `MetricsEvaluator`. Evaluation decides results. The prefilter only removes traces that cannot match.

## Interface

`parse` returns a `Query` or a `ParseError` with a message and a byte offset. Errors from validation and from predicate construction carry offset 0.

`TraceView::new` takes the `ResourceSpans` of one trace. It builds a flat span table, the trace start, end and duration, and the root span name and service once. The nested set numbering for structural operators and the hex forms of span IDs are computed on first use.

`Query::eval_search(trace, spss)` returns the spansets that the query produces for the trace. An empty vector means the trace does not match. Each `SpanSet` holds at most `spss` spans, the count of all matched spans in `matched`, and spanset attributes such as `count()` or `by(resource.service.name)`. An `spss` of 0 means Tempo's default of 3. `MatchedSpan.attributes` holds the attributes Tempo returns in `/api/search`: the attributes named in the query conditions and in `select(...)`, keyed by attribute name without scope, minus `name`, `duration`, the trace-level intrinsics, `trace:id` and `span:id`.

`Query::hint(name)` returns the value of a `with(name = value)` hint. Tempo uses `most_recent = true` to change result ordering. All other hints only affect Tempo's execution and have no effect here.

`Query::metrics(start, end, step)` aligns the range to the step as Tempo's query-frontend does, unless the request is an instant query (`end - start == step`). `MetricsEvaluator::observe` adds one trace. `into_partial` returns a `MetricsPartial`, which serializes with `to_bytes` and `from_bytes` and merges with `merge`. Each node evaluates its own traces and the coordinator merges the partials. `MetricsPartial::finish` applies the second stage (`topk`, `bottomk`) and returns series sorted by their Prometheus label text, as Tempo sorts them. Samples are `(timestamp in milliseconds, value)` pairs at the start of each step.

The search combiner is outside the crate. Tempo combines the spansets of one trace that share their `by(...)` attributes and keeps the one with the highest `matched` count. The storage layer of rubato (`Hit::combine` in `store.rs`) performs that step.

## Supported language

The parser implements the grammar of Tempo's `expr.y`.

- Spanset filters with `= != > >= < <= =~ !~`, arithmetic `+ - * / % ^`, `&&`, `||`, `!`, unary minus, and `!= nil` existence checks.
- Scopes `span.`, `resource.`, unscoped `.x`, `event.`, `link.` and `instrumentation.`, with quoted names such as `span."user.id"`.
- Intrinsics `name`, `status`, `statusMessage`, `kind`, `duration`, `traceDuration`, `rootName`, `rootServiceName`, `nestedSetLeft`, `nestedSetRight`, `nestedSetParent`, and the scoped forms `span:name`, `span:status`, `span:statusMessage`, `span:kind`, `span:duration`, `span:id`, `span:parentID`, `trace:id`, `trace:duration`, `trace:rootName`, `trace:rootService`, `event:name`, `event:timeSinceStart`, `link:traceID`, `link:spanID`, `instrumentation:name`, `instrumentation:version`.
- Spanset operators `&&`, `||`, `>`, `>>`, `<`, `<<`, `~`, the negated forms `!>`, `!>>`, `!<`, `!<<`, `!~`, and the union forms `&>`, `&>>`, `&<`, `&<<`, `&~`.
- Pipelines with `select(...)`, `by(...)`, `coalesce()`, scalar filters on `count()`, `avg()`, `min()`, `max()` and `sum()`, and wrapped pipelines inside spanset operators.
- Metrics functions `rate`, `count_over_time`, `min_over_time`, `max_over_time`, `avg_over_time`, `sum_over_time`, `quantile_over_time`, `histogram_over_time` and `compare`, each with `by(...)`, and the second stage `topk` and `bottomk`.
- Query hints `with(...)`.

Tempo rejects `parent.` attributes, the `parent` and `childCount` intrinsics, scalar filters other than `aggregate op literal`, and arithmetic between scalar pipelines. The crate rejects them with the same validation rules.

## Semantics

Tempo evaluates a query in two layers, and results depend on both. The vparquet4 fetch layer reads the columns named by the extracted conditions, applies their predicates, and passes the engine only the spans and attribute values that pass. The engine then evaluates the pipeline on those spans. The crate reproduces both layers. The fetch emulation is in `src/fetch.rs` and the condition extraction in `src/conditions.rs`. The following behaviours of Tempo follow from the fetch layer and are reproduced.

- A filter that is a conjunction of conditions (all-conditions mode) passes only spans that satisfy every condition. `{ !(name = "db") }` therefore matches nothing, because the fetch layer keeps only spans named `db` and the engine negates the comparison.
- A literal matches only attribute values of its own type. `{ span.steps > 9.5 }` does not match an integer attribute `steps = 10`, and `{ span.http.status_code = "200" }` does not match the integer 200.
- An attribute value that fails every predicate on its column is nil to the engine.
- Unscoped attributes look in span attributes first, then resource, event, link and scope attributes. A span attribute that exists but fails the predicate shadows a matching resource attribute.
- In any-condition mode a span with no events or links behaves as if it had one empty event or link, whose `event:name` reads as the empty string. For event and link attributes the engine sees the value of the first event or link that has the key, whether or not that value passed the predicate.
- Returned span attributes show the last non-nil value, so for event attributes the value of the last matching event.
- Status and kind comparisons with integers use TraceQL's numbering (error 0, ok 1, unset 2) in the engine and OTLP's numbering in the fetch layer. `{ status = 2 }` therefore never matches.
- `trace:id` compares against the hex form without leading zeros.
- Integer `a ^ b` evaluates as `b ^ a`, `&&` and `||` share one precedence level and associate to the left, and conditions with a literal on the left are not flipped in the fetch layer.
- `&>>` and `&<<` follow Tempo's `descendantOfUnion` merge walk, which does not report every matching pair.
- For metrics, Tempo skips the engine when all conditions are intrinsics or there is a single condition. The crate does the same, so `{ !(name = "db") } | rate()` counts spans named `db`. `sum_over_time` becomes NaN for a step once a span without the attribute follows one with it. The next span with the attribute starts the sum again. A step that is NaN at the end of a partial is dropped before merging, as Tempo's `SeriesSet.ToProto` drops NaN samples before each hop between its components, so the merged sum counts only the other partials and depends on how spans split across evaluators. `compare()` counts array attributes in its totals but emits no value series for them.

## Prefilter

`Query::prefilter` derives a trace-level predicate from the query. Conjunctions of equality conditions inside one filter become `And` of the parts. `{A} && {B}` and every structural operator, including the negated forms, become `And` of both sides, because Tempo returns nothing when either side is empty. `{A} || {B}` and `||` inside a filter become `Or`. Equality on `resource.`, `span.`, unscoped, `event.`, `link.` and `instrumentation.` attributes becomes `AttrEq`. Equality on `name`, `status` and `kind` becomes `SpanName`, `Status` and `Kind`. Bounds on `duration` become `SpanDuration`. Negations, `!=`, regexes, other comparisons and trace-level intrinsics become `True`. A condition with the literal on the left, such as `{ 5 = span.x }`, becomes `True`, because Tempo's metrics fetch layer does not flip it. A numeric equality becomes `True` when a first-pass fetch plan of the query reads generic values of the other numeric type at the attribute's own level (span, resource, event, link or instrumentation), because the engine compares integers and floats by value. `Prefilter::Or(vec![])` means that no trace matches, for example for `{ false }`.

`Prefilter::holds_for` is the reference evaluation. `AttrEq` holds when some span has the attribute in the given scope with a value of the literal's type equal to the literal, or an array containing it. `Unscoped` checks span and resource attributes. When a query also uses the same name with event, link or instrumentation scope, the unscoped condition yields `True`, because Tempo's unscoped lookup can reach those values. `SpanDuration` compares `end - start` as a signed 64-bit number. The storage engine must implement each variant with these semantics.

## Known differences from Tempo

- Errors during evaluation, such as `!` on a string, make `eval_search` return no spansets for that trace. Tempo fails the whole request.
- Tempo builds column predicates when it reads a block, so a query such as `{ duration > 1s * 2s }` parses in Tempo and fails at search time. The crate rejects it in `parse`.
- A regex whose right side is an attribute is compiled per evaluation. Tempo compiles the first value it sees and reuses it.
- Tempo's attribute collector reuses array buffers between spans, so array values in Tempo's search results often belong to another span. The crate returns the span's own array. The same reuse makes Tempo's `compare()` value series for array attributes unstable. The crate emits no value series for array attributes and counts them in the totals.
- When a predicate on one generic attribute matches a value of another attribute at the same level, Tempo returns only the matching array elements. The crate returns the whole array.
- A `select(...)` of event or link attributes drops spans without events or links in Tempo's second pass. The crate does not drop them.
- `compare()` merges counts exactly across partials and applies its top-10 limit once. Tempo applies the limit per job, breaks ties in map order, and can therefore return other values for attributes with more than 10 values.
- `topk` and `bottomk` break ties by series label order. Tempo breaks ties in map order.
- `avg_over_time` keeps a sum and a count per step instead of Tempo's incremental weighted mean, so values can differ in the last bits.
- Exemplars are not computed.
- Where Tempo's behaviour is a defect, the crate differs: `avg` of negative integers is negative (Tempo divides them as unsigned), `sum` and `avg` add an integer and a double attribute as doubles (Tempo skips operands whose type differs from the running sum), an integer power is computed by squaring (Tempo multiplies once per unit of the exponent, so a large exponent runs for years), `span:id`, `span:parentID` and `link:spanID` match IDs with a leading zero byte (Tempo never does), a scalar filter error names the operand type (Tempo prints `(%v)`), a trace whose first span starts at time 0 has its full duration, `min` and `max` order doubles by value (Tempo orders two doubles by their bits as signed integers, which reverses negative ones), and `<`, `<=`, `>` and `>=` order strings by their bytes (Tempo's engine compares the strings' backquoted forms, so where one string is a prefix of the other and the next byte sorts below the backquote, as in `"1" < "10"` or `"cat" < "cat!"`, Tempo's order is the reverse).
- Queries of more than 2048 tokens or 128 levels of nesting are refused; Tempo has no such limits.
- A span with no events or links matches no event or link condition that carries a predicate, such as `{ event:name = "" }` or `{ link:traceID != "x" }`. Tempo's vparquet4 blocks match such spans for some predicates on the missing row and not for others: `event:name = ""` and `event:timeSinceStart < 15ns` match, `event:name =~ ""` and `event:timeSinceStart = 0s` do not.
- Regular expressions follow the regex crate's syntax with Go's `\Q...\E` quoting added, and with `\d`, `\w`, `\s`, `\b` and their negations ASCII-only, as in Go. A repetition count above 1000, which Go's RE2 refuses, is accepted, and some forms are accepted by only one side: Go accepts octal escapes, `[\d-z]` and `a{,5}`, which the crate refuses, and the crate accepts `(?x)`, `a**` and `a{2}{3}`, which Go refuses.
- Span ordering inside a spanset follows the order of spans in the `ResourceSpans`. Tempo orders spans after rebatching resources, so the spans that fall within the `spss` limit can differ. `matched` does not differ.

## Tests

`cargo test -p traceql` runs the fast suite.

- `tests/tempo_examples.rs` runs the query corpus of Tempo's `pkg/traceql/test_examples.yaml`, 155 valid queries and 148 queries that fail to parse or validate. The test accepts 154 queries and rejects 149: the 148 and `{ duration > 1s * 2s }` (`REJECTED_EARLY`), which Tempo parses and fails at search time.
- `tests/engine.rs` evaluates about 95 queries against one hand-built trace and checks results, returned attributes, `spss` handling and error offsets.
- `tests/metrics.rs` checks metrics values on a small trace, instant queries, and that partials merged through `to_bytes` and `from_bytes` equal one evaluation over all traces.
- `tests/prefilter.rs` checks that the prefilter holds for every generated trace that any corpus query matches, and checks the derived prefilter of the common query forms.

`tests/common/mod.rs` generates synthetic traces: the services `media-api-prod-us-east`, `backend-prod-us-east`, `payments-prod-us-east` and `gallery-prod-us-east`, HTTP server spans with `correlation_id`, `user_id`, `user.id` or `account_id` and integer `http.status_code`, error statuses, client spans with events and links, orphan spans, and about 14 spans per trace. It also holds the search and metrics query corpus.

`tests/differential.rs` compares the crate with Tempo 2.8.2. It runs only with `RUBATO_DIFF_TEMPO=1` and needs docker with the image `grafana/tempo:2.8.2`.

```
RUBATO_DIFF_TEMPO=1 cargo test -p traceql --test differential -- --nocapture
```

The test starts a container named `rubato-traceql-tempo` on host ports 13210 (HTTP API), 14327 (OTLP/gRPC) and 14328 (OTLP/HTTP). `RUBATO_DIFF_PORTS=http,grpc,otlphttp` overrides the ports, and `RUBATO_DIFF_KEEP=1` keeps the container. The test pushes 600 traces dated 50 to 40 minutes in the past over OTLP/HTTP, flushes the ingester, and waits until Tempo's backend blocks and the metrics-generator's blocks contain all traces. Tempo answers TraceQL metrics only from metrics-generator blocks, so the configuration enables the `local-blocks` processor with `flush_to_storage`. For each search query the test compares the set of trace IDs, the `matched` count and spanset attributes of each spanset, and the returned spans and their attributes when all matches fit in `spss`. For each metrics query it compares series labels, timestamps and values with a relative tolerance of 1e-6. Array attribute values, zero-value ties in `topk` and `bottomk`, nil-valued `compare()` value series, and the values chosen for truncated `compare()` attributes are left out of the comparison for the reasons given under Known differences from Tempo.

`tests/perf.rs` measures `eval_search` throughput. It is ignored by default.

```
cargo test --release -p traceql --test perf -- --ignored --nocapture
```

## Provenance

The grammar, the evaluation rules, the fetch emulation and the metrics algorithms are ports of Grafana Tempo v2.8.2 (`pkg/traceql` and `tempodb/encoding/vparquet4`). `tests/tempo_examples.rs` contains the query strings of Tempo's `test_examples.yaml`. Tempo is licensed under AGPL-3.0.
