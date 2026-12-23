# Changelog

## 0.2.0 - 2026-12-22

Faster matching, and fixes for a remote crash and several ways to lose matches. Upgrading is
recommended for everyone on 0.1.0. Some configurations that 0.1.0 accepted are now refused at
startup; read "Before you upgrade" first.

### Before you upgrade

**The sidecar now refuses to start when:**

- An output prefix is not a plain subject. This includes a wildcard input with no `output_prefix`,
  because the prefix defaults to the input subject. Set `output_prefix` explicitly.
- The output subjects (`<output_prefix>.<id>`, and the updates prefix when the output stream is on)
  match an input subject. Matched messages would loop back as input.
- `stats_interval_seconds` is below 1.
- An attribute name is defined twice. `--attr` adds to the config file's attributes; it doesn't
  replace them.
- A stored lease still can't be read after a few retries. 0.1.0 silently dropped it.

**Changed behaviour:**

- **Exit status:** a refused or failed startup exits 1. 0.1.0 exited 0, or stayed up doing nothing.
  SIGINT and SIGTERM still exit 0.
- **Expression limits:** an expression can have at most 4,096 `and`/`or`/`not` operators, on every
  engine. With pstree, its expansion is also limited to 4,096 clauses and 1,000,000 predicates and
  values. Stored subscriptions over a limit are not restored.
- **Shutdown can take longer:** queued messages are now finished first. Processing the queue,
  finishing publications and closing the connection each get up to 30 s, so check your supervisor's
  kill timeout (Kubernetes allows 30 s in total by default).
- **Listing subscriptions:** a page can hold fewer than `limit` entries even when more follow. Keep
  going while `offset` + `returned` is less than `total_matching`.
- **Malformed input:** truncated BEVE documents and Arrow batches with rows but no columns are now
  rejected. Both count in `match_failures`.

Stored leases and subscription ids keep their format, so nothing needs migrating.

### Fixed

Crashes and stalls:

- One very large subscribe expression crashed every instance, since requests are broadcast.
- Steady matching load could block subscription changes indefinitely, stalling all NATS I/O.
- Loading or expiring many leases at once stalled matching and NATS I/O. Loading 100,000
  subscriptions under full load went from 59.7 s to 1.6 s.
- Subscription changes were logged while matching was blocked, so a slow log pipe could stall it.
- Input decoders have a nesting limit, and bounds and overflow fixes found by fuzzing.

Lost matches:

- An instance that was starting or disconnected when a client subscribed never learned of the
  subscription. It now looks for missed ones after startup, after every reconnect, and every
  `lease_check_interval_seconds`.
- On shutdown, matches of queued messages beyond the publish limits were dropped without a warning.
- A message whose matches exceeded `publish_max_inflight_bytes` was dropped every time.
- A failed lease write could remove a subscription that an overlapping request had just created.
- The first stats report paused publishing for 20 ms.

Replies and errors:

- Listing many subscriptions, or sending a request with invalid UTF-8, got no reply.
- A mistyped command-line option aborted the process instead of printing an error.

### Performance

0.1.0 against 0.2.0 on `sidecar_pipeline_bench`: Release builds, pstree, 3 worker threads, 3,000
subscriptions, 500-row batches, Ryzen 9 7900X. Medians of 8 alternating runs; both versions published
the same number of matches on every workload.

| Workload | 0.1.0 | 0.2.0 | Speedup |
|---|---:|---:|---:|
| Arrow, one-attribute filters | 14.0M rows/s | 50.7M rows/s | 3.6x |
| Arrow, mixed filters | 1.74M rows/s | 26.1M rows/s | 15x |
| MessagePack, mixed filters | 1.76M rows/s | 20.7M rows/s | 11.8x |
| Arrow, mixed filters, many matches per row | 1.16M rows/s | 2.00M rows/s | 1.7x |
| Same, publishing to a local NATS server | 2.57M messages/s | 3.64M messages/s | 1.4x |

- "Mixed filters" combine equality and range conditions on four attributes. Most of that gain comes
  from pstree now choosing which condition to index from the data it sees.
- In the first three rows few messages match. In the last two, each row matches about 24
  subscriptions.
- The benchmark feeds the worker pool directly, so these are the sidecar's own limits. Receiving
  input over NATS is not included, and end-to-end throughput will be lower.
- **Memory:** publishing to NATS with many matches peaked at 251 MB, down from 1,378 MB. With
  publishing stubbed out the same workload peaked higher, at 423 MB against 73 MB, because matching
  now outruns the publisher. The benchmark raises the publish limits far above their defaults; the
  defaults cap this backlog at an estimated 64 MB.

The a-tree and be-tree engines were not measured for this release.

### Dependencies

Updated nats_asio, pstree, zerialize and the vcpkg baseline (asio 1.38).

## 0.1.0 - 2026-12-14

First tagged version.
