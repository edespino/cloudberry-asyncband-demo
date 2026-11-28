# segfetch: Spikes and Retrieve Core Implementation Plan

**Note, 2026-11-28.** Tasks 1 to 3 (the spikes) were done from this plan. Tasks 4 to 9 were replaced by `docs/superpowers/plans/2026-11-28-segfetch-core.md` in the `segfetch` repository, which the core was built from.

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Answer the three open technical questions with throwaway spikes, then build `segfetch-core`, a Rust library that exports one query from Cloudberry segments through parallel retrieve cursors with Asyncband doing admission, backpressure, and cancellation.

**Architecture:** The export owns a Tokio runtime. A supervisor task holds the coordinator transaction. One task per endpoint reads rows and sends chunks into a bounded Asyncband queue. The public API (`start`, `recv`, `finish`) is made of futures that do not depend on the caller's runtime, so a blocking wrapper is a thin layer over Asyncband's blocking adapter.

**Tech Stack:** Rust (edition 2021, toolchain 1.86 or newer), tokio 1, tokio-postgres 0.7, asyncband 0.8.1 (features `semaphore`, `shutdown`, `mpsc`, `oneshot`, `blocking`), futures-util 0.3, thiserror. Python 3.9 with connectorx for spike A only.

**Spec:** `docs/superpowers/specs/2026-11-27-connectorx-source-design.md` in the `cloudberry-asyncband-demo` repo. Task 1 copies it into the new repo.

**Scope:** This plan covers section 10 steps 1 and 2 of the spec. The ConnectorX source and the Python package get their own plans after Task 2 and Task 3 report, because both spikes can change those designs.

## Global Constraints

- No "apache" in any crate, package, binary, or repository name. Names are `segfetch`, `segfetch-core`, `segfetch-connectorx`.
- Tokio for I/O, Asyncband for coordination. No `tokio::sync` anywhere.
- Every network wait has a timeout or a cancellation path. A hang is a failure.
- Never simulate segments. Tests that need a database use a real cluster.
- Asyncband comes from the vendored 0.8.1 release candidate source as a path dependency until 0.8.1 is released, then `=0.8.1`. `vendor/` is not committed.
- License Apache-2.0. No credentials in code or committed files. Cluster settings come from the environment.
- Written text (README, results, commit messages): no em dashes or en dashes, plain wording.
- New repository at `~/workspace/segfetch`, local only. Do not create it on GitHub and do not push until Ed says so.
- `cargo fmt --check` and `cargo clippy --all-targets -- -D warnings` pass before every commit that touches Rust.
- Cluster tests read `SEGFETCH_TEST_URL` (a `postgresql://` URL for the coordinator). When it is unset they print `skipped: SEGFETCH_TEST_URL not set` and pass. They run on a host that can reach every segment.
- The demo table for tests is `retrieve_demo` (10,000,000 rows, from `trial/setup.sql` in the demo repo).

## Review Focus

Inputs the spec implies and that are most likely to bite a user. Each has a test in the task named.

1. A query that returns no rows: every stream ends cleanly, `finish` returns `rows == 0`. (Task 6)
2. A query that fails to declare (syntax error, missing table): `start` returns `Error::Coordinator` with the server message, and no transaction is left open. (Task 5)
3. A password with characters that need URL escaping (`@`, `/`, `%`): `Config::from_url` decodes it. (Task 4)
4. The caller drops the export and its streams without calling `finish`: the server ends with no endpoints, no open transaction, no retrieve sessions. (Task 7)
5. A row with NULLs and a row wider than one network read: counts still match and NULL cells arrive as `None`. (Task 6)

---

### Task 1: Repository and spike A, stock ConnectorX against the cluster

**Files:**
- Create: `~/workspace/segfetch/` with `git init`, `LICENSE` (Apache-2.0, copied from the demo repo), `.gitignore` (`target/`, `vendor/`, `.env`, `.env.*`, `!.env.example`, `*.pem`, `*.parquet`, `__pycache__/`, `venv/`), `README.md` (three lines: what it is, status "not built yet", pointer to the spec)
- Create: `docs/superpowers/specs/2026-11-27-connectorx-source-design.md` and `docs/superpowers/plans/2026-11-27-segfetch-spikes-and-core.md` (copies)
- Create: `spikes/stock_connectorx.py`, `spikes/RESULTS.md`

**Interfaces:**
- Produces: `spikes/RESULTS.md` section "A. Stock ConnectorX", with a table of seconds for each case below. Later plans cite these numbers as the baseline.

- [ ] **Step 1: Create the repository and the files above. Commit `Repository skeleton, spec and plan`.**

- [ ] **Step 2: Write `spikes/stock_connectorx.py`**

It takes the coordinator URL from `SEGFETCH_TEST_URL` and a table name argument, and times `connectorx.read_sql(url, f"SELECT * FROM {table}", return_type="arrow", ...)` for these cases, printing rows and seconds for each and catching and printing any exception per case instead of stopping:

| Case | Arguments |
|---|---|
| binary, one partition | `protocol="binary"` |
| cursor, one partition | `protocol="cursor"` |
| binary, 8 partitions | `protocol="binary", partition_on="id", partition_num=8` |
| cursor, 8 partitions | `protocol="cursor", partition_on="id", partition_num=8` |

- [ ] **Step 3: Run it on the client VM against `retrieve_demo` and `retrieve_demo_100m`**

Run: `pip install connectorx pyarrow` in a venv, then `python spikes/stock_connectorx.py retrieve_demo` and again with `retrieve_demo_100m`.
Expected: each case prints a row count equal to the table's `count(*)` or an error message. Either outcome is a result.

- [ ] **Step 4: Write section A of `spikes/RESULTS.md`**

Cluster, ConnectorX version, the table of results, any error text verbatim, and one sentence answering: does stock ConnectorX run against Cloudberry through its Postgres source. Put the demo's coordinator and parallel numbers from `bench/BENCH.md` pass 3 beside them.

- [ ] **Step 5: Commit `Spike A: stock ConnectorX against Cloudberry`**

### Task 2: Spike B, the cost of the queue hop

**Files:**
- Create: `spikes/queue-cost/Cargo.toml`, `spikes/queue-cost/src/main.rs`
- Modify: `spikes/RESULTS.md`

**Interfaces:**
- Produces: `spikes/RESULTS.md` section "B. Queue hop" with the percent cost. A cost above 10 percent stops the plan and goes to Ed.

- [ ] **Step 1: Write the spike binary**

Start from `demo/src/main.rs` in the demo repo at commit 73984de (parallel mode only, no Parquet, no bars). Add a `--path direct|queue` flag:
- `direct`: each endpoint task counts rows itself, as the demo does.
- `queue`: each endpoint task sends `Vec<SimpleQueryMessage>` chunks of up to 4,096 rows into `asyncband::mpsc::bounded(8)`. One OS thread per endpoint (std::thread) receives with `asyncband::blocking::FutureExt::block_on(rx.recv())` and counts rows.

Both print `<rows> rows in <seconds>s`.

- [ ] **Step 2: Run both paths 5 times each on `retrieve_demo_100m` from the client VM, alternating**

Expected: every run prints 100000000 rows.

- [ ] **Step 3: Record section B**

Best and median for each path, and `cost = (queue_best - direct_best) / direct_best` as a percent. Then one run each with chunk sizes 1,024 and 16,384 and queue depths 2 and 32, to show which way the numbers move.

- [ ] **Step 4: Gate**

If cost is above 10 percent at every setting tried: commit, stop, and report to Ed with the table. Otherwise note the best setting and continue.

- [ ] **Step 5: Commit `Spike B: cost of the Asyncband queue hop`**

### Task 3: Spike C, RETRIEVE over the extended protocol with binary results

**Files:**
- Create: `spikes/binary-retrieve/Cargo.toml`, `spikes/binary-retrieve/src/main.rs`
- Modify: `spikes/RESULTS.md`

**Interfaces:**
- Produces: `spikes/RESULTS.md` section "C. Binary RETRIEVE": works or does not, with the server's error text if not, and rows per second for one endpoint if it does.

- [ ] **Step 1: Write the spike**

Coordinator session: `BEGIN`, `DECLARE c PARALLEL RETRIEVE CURSOR FOR SELECT * FROM retrieve_demo`, read one endpoint from `gp_endpoints`. Retrieve session to that endpoint, then try in order, printing the outcome of each and continuing after an error with a fresh retrieve session:
1. `client.query("RETRIEVE 1000 FROM ENDPOINT <name>", &[])` (extended protocol, binary results in tokio-postgres).
2. `client.prepare("RETRIEVE 1000 FROM ENDPOINT <name>")`.
3. `client.query_raw` over the same statement, reading 1,000,000 rows and timing it.

Always `ROLLBACK` the coordinator at the end. Timeouts on every await.

- [ ] **Step 2: Run it once against the cluster. Record section C with the exact output.**

- [ ] **Step 3: Commit `Spike C: RETRIEVE over the extended protocol`**

### Task 4: Core crate, configuration and errors

**Files:**
- Create: `Cargo.toml` (workspace with member `segfetch-core`), `segfetch-core/Cargo.toml`, `segfetch-core/src/lib.rs`, `segfetch-core/src/config.rs`, `segfetch-core/src/error.rs`
- Test: unit tests inside `config.rs` and `error.rs`

**Interfaces:**
- Produces:

```rust
pub struct Config {
    pub host: String, pub port: u16, pub user: String,
    pub password: Option<String>, pub dbname: String,
    pub max_open: usize,            // default 64
    pub batch_rows: u64,            // default 100_000, rows per RETRIEVE
    pub chunk_rows: usize,          // default 4_096 (or Task 2's best)
    pub queue_chunks: usize,        // default 8 (or Task 2's best)
    pub connect_timeout: Duration,  // default 10 s
    pub statement_timeout: Duration,// default 120 s
    pub idle_timeout: Duration,     // default 120 s, no rows on a stream
    pub preflight_timeout: Duration,// default 3 s
    pub leak_timeout: Duration,     // default 5 s
}
impl Config { pub fn from_url(url: &str) -> Result<Config, Error>; }

#[derive(Debug, Clone, thiserror::Error)]
pub enum Error {
    Config(String),
    Connect { host: String, port: u16, message: String },
    Unreachable(Vec<(String, u16)>),
    Coordinator(String),
    Stream { host: String, port: u16, message: String },
    Timeout(String),
    Leak { open: usize },
    Cancelled,
}
```

`Error` is `Clone` because the first failure is handed to every stream.

- [ ] **Step 1: Write failing unit tests**

```rust
#[test] fn url_basic() {
    let c = Config::from_url("postgresql://ana:pw@cdw:5433/wh").unwrap();
    assert_eq!((c.host.as_str(), c.port, c.user.as_str(), c.dbname.as_str()), ("cdw", 5433, "ana", "wh"));
    assert_eq!(c.password.as_deref(), Some("pw"));
    assert_eq!((c.max_open, c.batch_rows), (64, 100_000));
}
#[test] fn url_defaults_port_and_no_password() {
    let c = Config::from_url("postgres://ana@cdw/wh").unwrap();
    assert_eq!((c.port, c.password), (5432, None));
}
#[test] fn url_decodes_password() {
    let c = Config::from_url("postgresql://ana:p%40ss%2Fw%25rd@cdw/wh").unwrap();
    assert_eq!(c.password.as_deref(), Some("p@ss/w%rd"));
}
#[test] fn url_rejects_other_schemes_and_missing_parts() {
    for bad in ["mysql://a@h/d", "postgresql://cdw/wh", "postgresql://ana@cdw", "not a url"] {
        assert!(matches!(Config::from_url(bad), Err(Error::Config(_))), "{bad}");
    }
}
#[test] fn unreachable_message_lists_every_endpoint() {
    let e = Error::Unreachable(vec![("sdw1".into(), 6000), ("sdw1".into(), 6001)]);
    let m = e.to_string();
    assert!(m.contains("sdw1:6000") && m.contains("sdw1:6001") && m.contains("every segment"));
}
```

- [ ] **Step 2: Run `cargo test -p segfetch-core`. Expected: does not compile.**
- [ ] **Step 3: Implement `Config`, `Config::from_url`, and `Error` with `Display` text.** Parse the URL by hand or with the `url` crate. The `Unreachable` text is: `cannot connect to <host:port, ...> from this machine. Parallel retrieve needs a direct connection to every segment host.`
- [ ] **Step 4: Run the tests. Expected: 5 passed.**
- [ ] **Step 5: Commit `Core: configuration and error types`**

### Task 5: Core, the coordinator handshake

**Files:**
- Create: `segfetch-core/src/export.rs`, `segfetch-core/src/coordinator.rs`, `segfetch-core/src/preflight.rs`
- Test: `segfetch-core/tests/handshake.rs`, unit test in `preflight.rs`

**Interfaces:**
- Consumes: `Config`, `Error` from Task 4.
- Produces:

```rust
pub struct Column { pub name: String, pub type_: tokio_postgres::types::Type }
pub struct EndpointInfo { pub host: String, pub port: u16, pub segment: i32, pub on_coordinator: bool }
pub struct Summary { pub rows: u64, pub endpoints: usize }
pub struct Export { /* private */ }
impl Export {
    pub async fn start(config: Config, query: &str) -> Result<(Export, Vec<Stream>), Error>;
    pub fn columns(&self) -> &[Column];
    pub fn endpoints(&self) -> &[EndpointInfo];
    pub async fn finish(self) -> Result<Summary, Error>;
}
pub(crate) async fn preflight(endpoints: &[EndpointInfo], timeout: Duration) -> Result<(), Error>;
```

`Stream` is declared here with no methods; Task 6 fills it in. In this task `start` returns one `Stream` per endpoint and `finish` rolls back, since nothing was read.

How it works, which the signatures do not show:
- `start` builds a multi thread Tokio runtime owned by the `Export` (worker threads: the CPU count, capped at 16). It spawns the supervisor task on it and waits for the handshake result on an `asyncband::oneshot`, so `start` does not need the caller to be on Tokio.
- Supervisor: connect with `connect_timeout`; `BEGIN`; `DECLARE segfetch_cur PARALLEL RETRIEVE CURSOR FOR <query>`; `SELECT hostname, port, auth_token, endpointname, username, gp_segment_id FROM gp_endpoints WHERE cursorname = 'segfetch_cur' ORDER BY gp_segment_id`; column names and types from `client.prepare(query)`; then `preflight`.
- `on_coordinator` is `gp_segment_id == -1`.
- Any failure after `BEGIN` sends `ROLLBACK` (twice if the first returns SQLSTATE 25M01) before `start` returns the error.
- `auth_token` never leaves the crate and is never printed or put in an error.

- [ ] **Step 1: Write the failing tests**

`preflight.rs` unit test: bind a `std::net::TcpListener` on `127.0.0.1:0`, take its port, drop it, and assert `preflight` on that port returns `Error::Unreachable` naming it within 5 s; a second listener that stays open returns `Ok`.

`tests/handshake.rs` (cluster):

```rust
#[test] fn endpoints_match_primaries() {
    // start on "SELECT * FROM retrieve_demo"
    // assert endpoints().len() == count of gp_segment_configuration where content >= 0 and role = 'p'
    // assert no endpoint has on_coordinator
    // assert column names == ["id", "payload", "ts"] and columns()[0].type_ == Type::INT4
    // finish() -> Ok(Summary { rows: 0, .. })
}
#[test] fn gather_query_gives_one_coordinator_endpoint() {
    // "SELECT * FROM retrieve_demo ORDER BY id LIMIT 10" -> 1 endpoint, on_coordinator == true
}
#[test] fn bad_query_is_a_coordinator_error_and_leaves_nothing() {
    // "SELECT * FROM no_such_table" -> Err(Error::Coordinator(m)) with m containing "no_such_table"
    // then, on a fresh connection: no row in pg_stat_activity with state like 'idle in transaction%'
    // and usename = current_user, and count(*) from gp_endpoints == 0
}
#[test] fn wrong_port_is_a_connect_error_within_timeout() {
    // same URL with port 1, connect_timeout 2 s -> Err(Error::Connect { .. }) in under 5 s
}
```

Tests run the async API with `asyncband::blocking::FutureExt::block_on`, which also proves the API does not need a Tokio context.

- [ ] **Step 2: Run `cargo test -p segfetch-core`. Expected: does not compile.**
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run with `SEGFETCH_TEST_URL` set on the client VM. Expected: all pass. Run with it unset. Expected: cluster tests print the skip line and pass.**
- [ ] **Step 5: Commit `Core: coordinator handshake, endpoints, pre-flight`**

### Task 6: Core, streams

**Files:**
- Create: `segfetch-core/src/stream.rs`, `segfetch-core/src/retrieve.rs`
- Modify: `segfetch-core/src/export.rs`
- Test: `segfetch-core/tests/streams.rs`

**Interfaces:**
- Consumes: Task 5's `Export`, `EndpointInfo`.
- Produces:

```rust
pub type Chunk = Vec<tokio_postgres::SimpleQueryMessage>; // only Row messages
impl Stream {
    pub async fn recv(&mut self) -> Result<Option<Chunk>, Error>; // Ok(None) at the clean end
    pub fn endpoint(&self) -> &EndpointInfo;
}
```

`finish` now commits (`CLOSE segfetch_cur`, `COMMIT`) when every stream reached its end, and returns `Summary { rows, endpoints }` where `rows` is what the retrieve tasks sent.

How it works:
- One task per endpoint on the export's runtime: `Semaphore::acquire_owned(1)` (`max_open` permits), connect with user from `gp_endpoints`, password `auth_token`, startup option `-c gp_retrieve_conn=true`, `connect_timeout`.
- Loop `RETRIEVE <batch_rows> FROM ENDPOINT <name>` with `simple_query_raw`, reading with `ready_chunks(chunk_rows)`; keep only `Row` messages; `send` each chunk into `asyncband::mpsc::bounded(queue_chunks)`. A statement that returns no rows ends the stream.
- `idle_timeout` bounds every wait for more rows.
- `recv` is the receiver's `recv`, mapping a closed queue to `Ok(None)` or to the export's stored error.

- [ ] **Step 1: Write the failing tests (cluster)**

```rust
#[test] fn counts_match() {
    // drain every stream on its own std::thread with block_on(recv())
    // sum of rows == 10_000_000 == finish().rows; per stream rows > 0
}
#[test] fn max_open_one_runs_streams_one_at_a_time() {
    // config.max_open = 1; record, per stream, Instant of first and last chunk
    // assert no two streams' [first, last] intervals overlap; total still 10_000_000
}
#[test] fn slow_consumer_slows_only_its_stream() {
    // drain all streams but one normally; the last sleeps 50 ms per chunk for its first 40 chunks
    // assert the other streams all finish before the slow one; total still 10_000_000
}
#[test] fn empty_result() {
    // "SELECT * FROM retrieve_demo WHERE id < 0": every recv() -> Ok(None), finish().rows == 0
}
#[test] fn nulls_and_wide_rows() {
    // "SELECT id, CASE WHEN id % 2 = 0 THEN NULL ELSE repeat('x', 70000) END AS wide
    //    FROM retrieve_demo WHERE id <= 2000"
    // 2000 rows; row.get(1) is None for even ids and has length 70000 for odd ids
}
#[test] fn gather_query_reads_through_its_one_endpoint() {
    // "SELECT * FROM retrieve_demo ORDER BY id LIMIT 10" -> 10 rows, ids 1..=10 in order
}
```

- [ ] **Step 2: Run. Expected: does not compile.**
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run on the client VM. Expected: all pass.**
- [ ] **Step 5: Commit `Core: retrieve streams with admission and backpressure`**

### Task 7: Core, the failure path

**Files:**
- Modify: `segfetch-core/src/export.rs`, `segfetch-core/src/retrieve.rs`, `segfetch-core/src/coordinator.rs`, `segfetch-core/src/config.rs`
- Create: `segfetch-core/tests/failure.rs`, `segfetch-core/tests/common/mod.rs`

**Interfaces:**
- Consumes: Tasks 5 and 6.
- Produces: no new public API except one test hook:

```rust
#[doc(hidden)] pub struct FailInjection { pub endpoint: usize, pub after_rows: u64 }
// Config gains: #[doc(hidden)] pub fail: Option<FailInjection>,
```

- `tests/common/mod.rs`: `fn server_is_clean(url) -> bool` (no `gp_endpoints` rows, no session of this user idle in a transaction, no session on any segment whose query starts with `retrieve`, checked through `gp_dist_random('pg_stat_activity')`), polled for up to 5 s.

How it works:
- One `asyncband::shutdown` pair per export. A retrieve task that fails stores its error if none is stored (first wins) and calls `request_shutdown()`.
- Every retrieve task selects on `shutdown_requested()` beside its socket read and beside its queue `send`.
- A task that stops early aborts its connection task so the socket closes at once.
- The supervisor, on shutdown: `ROLLBACK`, and again if the first returns 25M01, each under `statement_timeout`.
- After shutdown every `recv` returns the stored error. `finish` returns it too.
- `Drop` for `Export` requests shutdown and blocks until the supervisor has rolled back, bounded by `leak_timeout`. Dropping every `Stream` before its end does the same.
- The coordinator connection ending on its own is a failure like any other: `Error::Coordinator`, shutdown.

- [ ] **Step 1: Write the failing tests (cluster, `retrieve_demo`)**

```rust
#[test] fn injected_failure_stops_everything() {
    // fail = endpoint 2 after 300_000 rows
    // every stream's recv eventually returns Err(Error::Stream { message, .. }) with "injected"
    // time from the first Err seen to the last stream returning Err < 1 s
    // finish() -> the same error; server_is_clean()
}
#[test] fn ten_failures_in_a_row_never_hang() {
    // endpoints 0..=7 then 0, 1; after_rows = i * 100_000; each whole run under 30 s; server_is_clean() after each
}
#[test] fn dropping_everything_cleans_up() {
    // start, read 3 chunks from each stream, drop streams and export without finish
    // server_is_clean()
}
#[test] fn dropping_one_stream_early_fails_the_export() {
    // drop stream 0 after 1 chunk, keep draining the others
    // the others end with Err(Error::Cancelled); finish() -> Err; server_is_clean()
}
#[test] fn server_side_termination() {
    // only when SEGFETCH_TEST_KILL_URL is set: a postgresql:// URL for one segment that accepts a
    // utility mode session from the test host. A second thread waits for a retrieve session there
    // (pg_stat_activity, query ilike 'retrieve%'), sleeps 1 s, calls pg_terminate_backend.
    // Uses retrieve_demo_100m. every stream ends in Err; the first error names that segment's host and port;
    // server_is_clean()
}
```

- [ ] **Step 2: Run. Expected: fail (no injection, no shutdown).**
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run on the client VM, three times in a row. Expected: all pass every time.** `server_side_termination` needs a `trust` line for the test host in one segment's `pg_hba.conf`; add it to one segment on the test cluster and say so in the task report.
- [ ] **Step 5: Commit `Core: cancellation, rollback, and cleanup on every exit`**

### Task 8: Core, the leak check as a result

**Files:**
- Modify: `segfetch-core/src/export.rs`, `segfetch-core/src/retrieve.rs`
- Test: `segfetch-core/tests/leak.rs`

**Interfaces:**
- Consumes: Task 7's shutdown pair.
- Produces: `finish` returns `Err(Error::Leak { open })` when a retrieve connection is still open `leak_timeout` after the last stream ended. Test hook: `#[doc(hidden)] pub hold_connection_open: bool` on `Config`, which makes endpoint 0's connection task keep its socket and its guard after its stream ends.

How it works: each connection task owns a `ShutdownGuard` clone until its socket is closed. On `finish` the supervisor awaits the `Shutdown` future under `tokio::time::timeout(leak_timeout)` on the export's runtime and sends the outcome back to `finish` over an `asyncband::oneshot`. `open` is the number of connection tasks that have not finished, counted with an atomic that each connection task decrements when it ends.

- [ ] **Step 1: Write the failing tests (cluster)**

```rust
#[test] fn clean_run_reports_no_leak() { /* finish() is Ok */ }
#[test] fn held_connection_is_reported() {
    // hold_connection_open = true, leak_timeout = 2 s; drain everything
    // finish() == Err(Error::Leak { open: 1 }), returned between 2 s and 4 s after the last stream ended
}
```

- [ ] **Step 2: Run. Expected: `held_connection_is_reported` fails.**
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run. Expected: both pass.**
- [ ] **Step 5: Commit `Core: leak check returns an error when a connection stays open`**

### Task 9: Core, the blocking form, an example, and the numbers

**Files:**
- Create: `segfetch-core/src/blocking.rs`, `segfetch-core/examples/count.rs`, `segfetch-core/README.md`
- Modify: `segfetch-core/src/lib.rs`, top level `README.md`, `spikes/RESULTS.md` (a short "Core" section)
- Test: `segfetch-core/tests/blocking.rs`

**Interfaces:**
- Consumes: the async API.
- Produces:

```rust
pub mod blocking {
    pub struct Export; pub struct Stream;
    impl Export {
        pub fn start(config: Config, query: &str) -> Result<(Export, Vec<Stream>), Error>;
        pub fn columns(&self) -> &[Column];
        pub fn endpoints(&self) -> &[EndpointInfo];
        pub fn finish(self) -> Result<Summary, Error>;
    }
    impl Stream {
        pub fn recv(&mut self) -> Result<Option<Chunk>, Error>;
        pub fn endpoint(&self) -> &EndpointInfo;
    }
}
```

Each method is the async one run with `asyncband::blocking::FutureExt::block_on`. This is the surface the ConnectorX source will use.

- [ ] **Step 1: Write the failing test (cluster)**

```rust
#[test] fn blocking_counts_match_from_plain_threads() {
    // no async anywhere in the test: one std::thread per stream calling recv() until None
    // total == 10_000_000 == finish().unwrap().rows
}
```

- [ ] **Step 2: Run. Expected: does not compile.**
- [ ] **Step 3: Implement `blocking`, and `examples/count.rs`: reads `SEGFETCH_URL` and an optional query argument, drains with the blocking API, prints `<rows> rows in <seconds>s across <n> endpoints`, exits 1 with the error text on failure.**
- [ ] **Step 4: Run the test. Expected: pass. Run `cargo run --release --example count -- "SELECT * FROM retrieve_demo_100m"` three times on the client VM.**
- [ ] **Step 5: Write `segfetch-core/README.md`** (what it is, the reachability requirement, the API in ten lines, how to run the tests, what was tested and on what) **and add the three times to `spikes/RESULTS.md` beside the demo's 7.64 s. If the best is more than 20 percent above 7.64 s, say so at the top of the task report.**
- [ ] **Step 6: Commit `Core: blocking API, example, and first numbers`**
