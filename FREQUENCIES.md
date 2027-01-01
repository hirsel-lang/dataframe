# Exact frequencies with bounded sorting

Use this when retaining every group or every distinct pair would dominate memory.
Pass a frame of visible rows to `frequency_batch` and give each result to one
`FrequencyTable`. This example ranks regions by distinct user count and also
returns the number of events and total width in each region.

```hirsel
let mut t = result.unwrap(dataframe.frequencies(scratch, 8388608, 1073741824, 16))
for part in frames {
    let batch = result.unwrap(dataframe.frequency_batch(
        part, ["RegionID"], Some("UserID"), ["ResolutionWidth"],
    ))
    result.unwrap(dataframe.push_frequencies(mut t, take batch))
}
let summary = result.unwrap(dataframe.finish_frequencies(take t, 10, MostDistinct))
```

For a two-key, two-sum batch whose columns have the fixed numeric layout
`I64, I32, I32, I32`, `frequency_batch_typed(part, keys, sums)` uses a
fixed-width record path and otherwise falls back to `frequency_batch` with the
same result and error behavior.

- `summary.groups` counts all observed keys, including a null key.
  With no key columns, any nonempty input forms one group. An empty stream has zero groups.
  A zero limit still counts groups and checks every sum for overflow.
- `summary.top` holds up to the requested number of rows. `MostRows` and
  `MostDistinct` rank descending. `ByKey` and ties use the ascending typed
  key tuple, with nulls last. Tuple boundaries, zero bytes and empty values
  are significant. The keys follow frame ordering for NaN and signed zero.
- A distinct metric counts different non-null values per key across **all** batches.
  Without one, the count is zero. Ranking a declared batch by an absent distinct
  column returns `NoDistinctColumn`.
- Sums accept I32, U32 and I64, skip nulls and return a signed I64 cell or
  `Missing` if the group had no valid input. A wider internal total allows cancellation
  before the final range check. Errors include the name of the overflowing column.
- Every batch must have the same ordered names and types for keys, distinct metric
  and summed fields. Encodings and other columns may differ. A layout mismatch leaves
  the table usable. Discard a failed sorter. Finishing consumes it.

## Memory and I/O

The [spill library](https://github.com/hirsel-lang/collections/tree/main/spill) owns the
sort, temporary files, fan-in, maximum record length and scratch limit. Its budgets
exclude the in-memory input batch, grouping scratch for that batch, immutable records
awaiting delivery, the current reduction and the returned winners. Bound the number
of in-flight batches as well as their size. A small input can finish entirely in memory.
For high-cardinality streaming joins and sort, see [ordered runs](ORDERED.md).

For repeated keys a batch may combine equal tuples before sorting. The tuple includes
the distinct metric, so a user appearing in two batches is counted once per group.
The row weight preserves event counts. The sample takes adjacent pairs of visible
rows across the batch. This catches clusters shorter than the interval between
samples. Sampling only decides whether to try combining and can never discard
rows. `summary.io.rows` counts records entering the sorter
after this reduction. `summary.io.groups` counts sorted tuples including a distinct
suffix when present. The I/O fields count bytes in scratch operations, excluding
filesystem metadata and device write amplification.

## Tests and measurement

The [differential laws](laws/external_laws.hirsel) use the ordinary resident group-by
and stable sort as a second implementation. They also verify sums from row arithmetic,
sparse dictionary lookups, nulls, overflow, interrupted sorts and multiple merge passes.
The [DuckDB grouped-distinct tests](https://github.com/duckdb/duckdb/blob/d1dc88f950d456d72493df452dabdcd13aa413dd/test/sql/aggregate/distinct/grouped/partitioned_case.test_slow)
motivate repeating values across partitions. Keep repeated values, sparse selections
and almost-unique pairs in the same experiment.

```sh
hirsel test . --frozen --grant Fs --filter external_groups --filter external_totals --filter sparse_keys
hirsel build bench --release --frozen -o frames
./frames frequencies hits_0.parquet 5 8388608
./frames frequent-clustered hits_0.parquet 5 8388608
./frames frequent-ids hits_0.parquet 5 8388608
./frames frequent-mixed hits_0.parquet 5 8388608
./frames frequent-skew hits_0.parquet 5 8388608
./frames frequent-sparse hits_0.parquet 5 8388608
./frames frequent-values hits_0.parquet 5 8388608
./frames frequent-pairs hits_0.parquet 5 8388608
hirsel prof run bench --frozen --release --set host.prof.stack_bytes=65408 --out counts.hprof -- frequencies hits_0.parquet 40 8388608
hirsel prof top counts.hprof
```

Supply [the first ClickBench Parquet shard](https://datasets.clickhouse.com/hits_compatible/athena_partitioned/hits_0.parquet).
The [driver](bench/frequencies.hirsel) loads and prepares the input once.
`frequencies` counts distinct users and two sums per region in 65,536-row batches.
`frequent-clustered` does the same work in one batch. The output must match,
including ties. `frequent-ids` and `frequent-mixed` also use one batch, grouping
by user alone and by user with search phrase. The remaining cases use 65,536-row
batches. They cover skewed search phrases, distinct users per nonempty phone
model, URLs with common prefixes and nearly unique ID pairs with two sums.

Each iteration reports nanoseconds for the whole query and its three stages.
`prepare` includes local grouping and encoding, `push` includes any run flushes,
and `finish` includes the remaining sort, merge, reduction and selection.
`visible`, `records` and `tuples` show the input, sorter and distinct tuple counts.
Formatting and output comparison follow the timer. Repeat with a larger workspace
and compare the final output as well as the run counters.
