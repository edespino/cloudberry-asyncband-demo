# Design: a ConnectorX source for Apache Cloudberry over parallel retrieve

Date: 2026-11-27. Status: approved by Ed on 2026-11-27 ("go with your recommendations fully"). Nothing here is built yet.

**Superseded on 2026-11-28.** Revision 2 of this design (binary results, several readers) lives in the `segfetch` repository at `docs/superpowers/specs/2026-11-27-connectorx-source-design.md`. This copy is revision 1 and is kept as it was approved.

Sentences marked **Lead's call** are choices the lead made while writing this. Ed approved them as a set and can still change any of them. Section 11 records the six open questions and how each was settled.

## 1. Intent

A data scientist with pandas or Polars and no Spark pulls a large table out of Cloudberry or SynxDB. Today every row goes through the coordinator. The demo in this repo showed that parallel retrieve cursors are about 5 times faster than that on 100M rows, and within 25 percent of gpfdist, with nothing to set up on the server (`bench/BENCH.md`).

This project turns that into something a notebook user can install and call: one function that takes a connection string and a query and returns a dataframe, reading from every segment at once.

Why now: the demo is done, its numbers are published, and Ed chose to move to the design. Why this shape: Ed wants Asyncband to do real work in it, and wants ConnectorX because it already has users and already knows how to turn Postgres rows into Arrow.

From Ed's opportunity note (taken as given, not checked by the lead):

- Parallel retrieve cursors exist in Cloudberry, Greenplum, and EDB's WarehousePG. No friendly client uses them.
- The only existing parallel path into a compute engine is the Greenplum Spark connector, which is commercial and needs Spark.
- ConnectorX has no Greenplum or Cloudberry source. Its own research paper argues that client side partitioning causes load imbalance and proposes server side result partitioning. Parallel retrieve is that.
- Still unproven: how many users have this pain, whether segments are reachable in Kubernetes deployments, and whether stock ConnectorX already runs against Cloudberry through its Postgres source.

The last of those can be answered on the cluster now and is the first spike (section 10). The note's plan was to propose a Cloudberry source to the ConnectorX maintainers if the numbers held. The numbers held against the coordinator and not against gpfdist, and Ed chose a separate package first (section 6.1).

## 2. Goals

1. A Python function that returns the result of a scan or filter query as Arrow, Polars, or pandas, reading directly from the segments.
2. Speed close to the demo's: on the benchmark cluster, 100M rows into Arrow in a time that is no more than 20 percent above the demo's parallel Parquet run. **Lead's call** on the 20 percent.
3. A failure on any stream stops every other stream at once, rolls the coordinator transaction back, raises one clear error in Python, and leaves no session open on the server.
4. Asyncband carries admission, backpressure, and cancellation. No `tokio::sync` for coordination.
5. The retrieve core is usable without ConnectorX and without Python.

## 3. Non-goals

- Beating gpfdist. The benchmark says it does not, and the pitch does not claim it.
- Queries that need a gather step. They produce one coordinator endpoint. The function runs them, through that one endpoint, and says so in a warning. It does not rewrite queries.
- A general Cloudberry driver: no writes, no prepared statements, no pooling.
- An upstream pull request to ConnectorX. Ed chose a separate package. The source is shaped so it could be offered later (section 9), and that is all.
- A runtime other than Tokio for I/O.
- Windows. **Lead's call.**

## 4. Anti-goals

Things that would make this a failure even if it works:

- Asyncband present but idle, where removing it would change nothing.
- A hang. Every network wait has a timeout or a cancellation path, as in the demo.
- A silent wrong answer: a short read reported as success, or a row count that differs from what the segments sent.
- "Apache" in a crate, package, binary, or repository name.
- Demo code polished into the product. This is a rewrite that reuses what the demo taught, not its source file.

## 5. Constraints

Found in this repo and in ConnectorX 0.4.6 (MIT, on crates.io, last commit 2026-11-26):

- **The client must reach every segment host and port.** This does not go away. The function checks it early and fails with a message that names the segment it could not reach.
- **ConnectorX runs one blocking thread per partition.** Its dispatcher uses rayon. Each partition hands back a synchronous parser, and the dispatcher calls `fetch_next` and then pulls cells one at a time.
- **ConnectorX consumes the source when it makes partitions** (`Source::partition(self)`). Whatever keeps the coordinator transaction open has to be shared with the partitions, because the source object is gone by then.
- **ConnectorX's Arrow destinations do not need row counts in advance** (`needs_count()` is false for both). Per segment counts are not known up front, so this matters.
- **ConnectorX's source traits, its transport macro, its Postgres type system, and its text row parser are public.** A crate outside ConnectorX can implement a source. Its Python module is a `cdylib` and cannot be reused, so this project needs its own.
- **Cloudberry behavior seen in the demo:**
    - A retrieve session logs in as the declaring user with the endpoint token as the password and `-c gp_retrieve_conn=true` as a startup option. No `pg_hba.conf` entry was needed on the segments.
    - When a retrieve session ends early, the coordinator session returns SQLSTATE 25M01 on its next statement. The first `ROLLBACK` fails and a second is needed.
    - A dropped client connection is not enough to stop promptly in the middle of a large `RETRIEVE`. The socket has to be closed at once.
    - `RETRIEVE ALL` made some streams start late. Batches of 100,000 rows did not.
    - One retrieve stream runs at about 1.8M rows per second, and that limit looks to be on the server side.
    - Rows arrive as text over the simple query protocol. Whether `RETRIEVE` works over the extended protocol with binary results is not known.
- **Asyncband** is at 0.8.1 (release candidate at the time of writing). Features are opt in. It does no I/O and starts no threads.

## 6. Approaches

Two decisions were made in conversation before this document.

### 6.1 Where the source lives

| | Option | Trade |
|---|---|---|
| 1 | A separate crate and Python package that uses ConnectorX as a library | Owned here, Asyncband is an ordinary dependency, no outside review. Users install a second package. |
| 2 | Inside ConnectorX as an upstream pull request | The distribution channel with existing users. Asks maintainers to take an incubating dependency and a source that needs a multi segment cluster to test. |
| 3 | Option 1 now, shaped so it can be offered upstream later | Both, in order. |

**Ed picked 1.**

### 6.2 How rows get from the segments into ConnectorX

| | Approach | Trade |
|---|---|---|
| A | The core owns the streams. It runs the coordinator session and one retrieve task per endpoint on its own runtime and feeds a bounded queue per endpoint. Each ConnectorX partition drains one queue. | Asyncband does real work. A failure stops everything at once. The core stands alone. Every row crosses one queue. |
| B | A thin source. Each ConnectorX partition opens its own blocking retrieve session and reuses ConnectorX's Postgres code as is. | Least code, no queue. Asyncband is a flag and a counter. Cancellation is only checked between batches. Nothing reusable. |
| C | The core builds Arrow itself and skips ConnectorX's dispatcher. | Fastest. ConnectorX is then used in name only. Dropped for that reason. |

**Ed picked A.** The cost of the queue is measured first (section 10, step 1) so it is a number and not a guess.

## 7. Design

Three pieces: `segfetch-core`, `segfetch-connectorx`, and the Python package `segfetch`.

```
Python:   read_sql(conn, query, ...)  ->  Arrow / Polars / pandas
            |
[py]      Python extension module (pyo3). Releases the GIL, calls [source],
            hands Arrow back through the Arrow C data interface.
            |
[source]  ConnectorX Source / SourcePartition / PartitionParser.
            One partition per endpoint. Blocking. Thin.
            |   bounded queue per endpoint, chunks of rows
[core]    Async retrieve core. Tokio for I/O, Asyncband for coordination.
            Coordinator session + one retrieve task per endpoint.
            |
          Cloudberry coordinator and segments
```

### 7.1 The core

A Rust library crate. It knows nothing about ConnectorX, Arrow, or Python.

**What it gives a caller.** `Export::start(config, query)` connects to the coordinator, opens the transaction, declares the cursor, reads the endpoints, and returns:

- the column names and Postgres types of the query,
- one `Stream` per endpoint, each with `recv()` that yields the next chunk of rows, or the end, or the error that stopped the export,
- a `finish()` that closes the cursor and commits when every stream ended cleanly, and rolls back otherwise.

A blocking form of the same three calls exists for callers that are not async. ConnectorX is one.

**Inside.**

- One Tokio runtime owned by the export. **Lead's call:** multi thread, worker count the smaller of the endpoint count and the CPU count.
- The coordinator session lives in a supervisor task for the whole export. It is the only thing that speaks on that session.
- One task per endpoint. It waits for a `Semaphore` permit (`max_open`), connects, then loops on `RETRIEVE <batch> FROM ENDPOINT`, reading rows as they arrive and sending chunks into its queue.
- **Queue:** `asyncband::mpsc::bounded` per endpoint. The retrieve task awaits `send`, so a slow consumer slows that one stream and nothing else. **Lead's call:** a chunk is up to 4,096 rows and a queue holds 8 chunks. Both are settings.
- **Cancellation:** one `asyncband::shutdown` pair for the export. Any task that fails calls `request_shutdown()`. Every retrieve task waits on `shutdown_requested()` beside its socket read and beside its queue send. Dropping the last `Stream` or the `Export` requests shutdown too, so a caller that walks away cleans up.
- **Socket close:** a stream that stops early aborts its connection task. This is the fix the demo needed.
- **Leak check:** each connection task holds a `ShutdownGuard` until its socket is closed. `finish()` awaits `Shutdown` with a timeout and returns an error if a connection is still open. It is a real result, not a log line.
- **Rollback:** on failure the supervisor sends `ROLLBACK`, and sends it again if the first returns 25M01.
- **Timeouts:** connect, each coordinator statement, and "no rows for N seconds" on a stream. All are settings with defaults.
- **Pre-flight:** after the endpoints are read and before any retrieve task starts, a TCP connect to each endpoint with a short timeout. Any failure ends the export with one error that lists every unreachable host and port.
- **Errors:** the first failure wins and is what every `recv()` and `finish()` report. It carries the segment host and port and the server's own message when there is one.

**Asyncband features used:** `semaphore`, `shutdown` (which brings `latch` and `waitgroup`), `mpsc`, and `blocking` for the blocking form.

### 7.2 The ConnectorX source

A second Rust crate. It depends on the core and on `connectorx` with `dst_arrow` and `src_postgres` (the second only for the public Postgres type system and text parser).

- **`Source`.** `fetch_metadata` calls `Export::start` and maps the column types to ConnectorX's `PostgresTypeSystem`. `partition(self)` returns one partition per stream. The export handle goes into an `Arc` that every partition holds, which is how the coordinator transaction outlives the source object.
- **`SourcePartition`.** Holds one `Stream`. `result_rows` does nothing, because the Arrow destinations do not ask for counts.
- **`PartitionParser`.** `fetch_next` blocks on the stream's next chunk through the blocking form and wraps it in ConnectorX's `PostgresSimpleSourceParser`, which already turns text cells into every type ConnectorX supports for Postgres. Cell access is forwarded to it. **Lead's call:** reuse that parser and do not write a second set of conversions.
    - That parser is built from a `Vec` of the `postgres` crate's `SimpleQueryMessage`, which is tokio-postgres's type. So a chunk from the core is a `Vec<tokio_postgres::SimpleQueryMessage>`, and the core and ConnectorX must resolve to the same tokio-postgres version. The core's public API therefore names a tokio-postgres type. Accepted for the first version.
    - **Not verified:** that a parser of this project's own can forward cell access to a fresh `PostgresSimpleSourceParser` per chunk within ConnectorX's lifetimes. The signatures were read; nothing was compiled. If it does not work, the fallback is this project's own text parser for a short list of types (integers, floats, boolean, text, numeric, date, timestamp) with everything else as text. Step 3 in section 10 settles it first.
- **`Transport`.** One declaration with ConnectorX's `impl_transport!` macro, routing this source to `ArrowDestination` and `ArrowStreamDestination`, with the same type mappings ConnectorX uses for Postgres.
- **Queries.** ConnectorX passes a list of queries, one per partition. This source takes exactly one. Partitioning comes from the endpoints, not from a split column. `partition_on` is an error with a message that says why.
- **Errors.** A stream error surfaces from `fetch_next`. ConnectorX stops handing out new work and returns it. The other partitions get the same error from their own next `recv()`, because the core has already shut down.
- **After the run.** The entry point calls `finish()` once the dispatcher returns, whatever it returned.

### 7.3 The Python package

- One extension module built with pyo3 and maturin. **Lead's call**, because it is what ConnectorX itself uses.
- `read_sql(conn, query, *, return_type="arrow", max_open=None, batch_rows=100_000, connect_timeout=10, idle_timeout=120)`.
    - `conn` is an ordinary Postgres URL pointing at the coordinator: `postgresql://user:password@coordinator:5432/db`. No new URL scheme.
    - `return_type` is `"arrow"`, `"polars"`, or `"pandas"`. The module produces Arrow. The other two are a conversion in Python.
- The GIL is released for the whole read.
- Ctrl-C in a notebook requests shutdown and raises `KeyboardInterrupt` after the rollback.
- Errors are one Python exception type with the segment and the server message.
- A warning when the query produced a single endpoint on the coordinator.
- The unreachable segment error below comes from the core, not from Python: `Export::start` tries a TCP connect to every endpoint with a short timeout once the endpoints are known, and fails with every unreachable host and port listed before any data moves. Rust callers get the same check.

### 7.4 What a user sees

```python
import segfetch

df = segfetch.read_sql(
    "postgresql://analyst@cdw:5432/warehouse",
    "SELECT * FROM events WHERE day = '2026-11-01'",
    return_type="polars",
)
```

```
segfetch.ExportError: segment sdw1:6001 stopped: terminating connection due to
administrator command. 7 other streams cancelled, transaction rolled back.
```

```
segfetch.UnreachableSegments: cannot connect to sdw1:6000, sdw1:6001, sdw1:6002,
sdw1:6003 from this machine. Parallel retrieve needs a direct connection to every
segment host.
```

## 8. Testing

- **Core, no cluster:** unit tests for the parts that need none (configuration, error selection, chunking).
- **Core, real cluster:** integration tests behind an environment variable that names a cluster. They cover: counts equal `count(*)`; `max_open` below the endpoint count; a slow consumer; an injected failure; a server side termination (the demo's `kill-one.sh` method); a consumer that drops its streams halfway; a gather query. Each failure test asserts no endpoints, no open transaction, and no retrieve sessions afterward, the way `demo/FAILURE.md` checked.
- **The leak check is tested to fail:** a test holds a connection open on purpose and asserts that `finish()` reports it. The demo never did this.
- **Source:** the same cluster tests through ConnectorX into Arrow, comparing against a read of the same query through ConnectorX's ordinary Postgres source.
- **Python:** the same against a dataframe, plus Ctrl-C.
- **Never simulate segments.** Same rule as the demo.
- **Benchmark:** `bench/bench.sh` gains a fifth path, this package into Arrow, on the same cluster shape.

## 9. Kept open for later

Not built now, and not ruled out by this design:

- Offering the source to ConnectorX. The source crate keeps to ConnectorX's trait shapes and type system so the move would be mostly a change of home. The Asyncband dependency would be the thing to discuss with them. Ed's note points at the argument to make: their own paper asks databases for server side result partitioning.
- Binary results, if the spike in section 10 finds that `RETRIEVE` supports them.
- TLS to the coordinator and segments.
- An Arrow record batch iterator for results that do not fit in memory. ConnectorX has `ArrowStreamDestination`; the first version collects everything.

## 10. Order of work

Each step ends with something that runs on the real cluster.

1. **Three spikes, throwaway.**
    - (a) Run stock ConnectorX against the cluster through its Postgres source, with and without `partition_on`. This answers the open question in Ed's note and gives the number this project has to beat: what a ConnectorX user gets today.
    - (b) Put the demo's rows through an Asyncband bounded queue to a blocking consumer thread and measure the cost against the demo's direct path. If the queue costs more than 10 percent, come back to Ed before going on.
    - (c) Try `RETRIEVE` over the extended protocol with binary results.
2. **Core:** `start`, streams, `finish`, with the real cluster tests.
3. **Source:** the ConnectorX traits and transport, into Arrow from a Rust test.
4. **Python:** `read_sql` returning Arrow, then Polars and pandas.
5. **Failure behavior through Python**, including Ctrl-C and the unreachable segment error.
6. **Benchmark and README.**

## 11. The six questions, as settled

Ed answered all six with "go with your recommendations fully" on 2026-11-27. Each line is the lead's recommendation, now the decision.

1. **Names.** Project `segfetch`. Crates `segfetch-core` and `segfetch-connectorx`. Python package `segfetch`. No new URL scheme; an ordinary `postgresql://` URL. The name carries neither "Apache" nor "Cloudberry", so nothing needs confirming with the Cloudberry PPMC, and it fits Greenplum and WarehousePG as well. `segfetch` was free on crates.io and PyPI on 2026-11-27. That is a lookup, not a trademark search, and nothing was reserved.
2. **Home.** A new repository, separate from this demo, which stays throwaway. It starts as a local directory. Creating it on GitHub and pushing wait for Ed's word.
3. **The gate.** Building starts now, with the spikes. The five customer conversations go on in parallel and are Ed's. Their outcome gates what comes after the first version: wider type and TLS work, SynxDB testing, and any approach to the ConnectorX maintainers.
4. **SynxDB.** Not a required target for the first version. The first version is tested on Apache Cloudberry 2.2.0. SynxDB is tested when a cluster is available, and the README says what was tested.
5. **Credentials and TLS.** Password authentication in the first version, as tokio-postgres provides it. No TLS in the first version; it is listed in section 9.
6. **Asyncband version.** Build against the vendored 0.8.1 release candidate source while the vote is open. Pin `=0.8.1` from crates.io once it is released.

## 12. Left to the builder

- Module layout inside each crate, and internal type names.
- The exact chunk size and queue depth after measuring (section 7.1 gives starting values).
- How the blocking form is offered (a wrapper type or a feature flag).
- Mapping from Postgres type OIDs to `PostgresTypeSystem` for types ConnectorX does not list. Start with text.
- Test harness details and how the cluster is named in the environment.
- Packaging details for the Python wheel.
