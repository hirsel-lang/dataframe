# Grouping batches of rows

Use `frame_group_by` for one materialized frame. For a stream of frames, reduce each batch to a
`GroupPartial` before releasing its input columns. A partial can cross a worker boundary. Merge
adjacent partials with `merge_groups(left, right)` in source order.

For many batches, `GroupFold` combines equally sized runs of batches. It holds at most one
partial per power of two. This avoids rehashing the entire history on each push.

```hirsel
let keys: List[String] = ["RegionID"]
let metrics: List[(String, dataframe.Agg)] = [
    ("users", CountDistinct("UserID")),
    ("visits", Count("UserID")),
    ("width", Mean("ResolutionWidth")),
]
let mut fold = dataframe.group_fold(dataframe.partial_group_by(first, keys, metrics)?)?
for batch in rest {
    let next = dataframe.partial_group_by(batch, keys, metrics)?
    fold = dataframe.push_groups(fold, next)?
}
let answer = dataframe.finish_groups(dataframe.folded_groups(fold)?)?
```

Seed an empty stream with an empty frame carrying the source schema. Failed merges leave both
inputs available for retry. A result keeps first-seen group order and the key columns precede
the aggregates. Key names, aggregate names, source columns, aggregate kinds and types must
agree across batches. Masks, encodings and dictionaries may differ. `frame_concat(batches)`
appends visible rows in order for equal column names, order and types. A scan worker can return
its `Frame` directly. The receiving task owns the list of columns and their names. Column values
and the live mask remain shared.

## Computed columns

`partial_group_by_computed(f, computed, keys, aggs)` groups `f` with further columns, each given
by a name and an expression that may use the ones before it. The answer is that of `frame_with`
followed by `partial_group_by`.

```hirsel
let price: dataframe.Expr = Col("price")
let discount: dataframe.Expr = Col("discount")
let revenue: dataframe.Expr = Mul(
    box.new(take price),
    box.new(Sub(box.new(LitI64(100)), box.new(take discount))),
)
let part = dataframe.partial_group_by_computed(
    f,
    [("revenue", take revenue)],
    ["flag", "status"],
    [("revenue", Sum("revenue")), ("rows", Count("flag"))],
)?
```

If every key is a dictionary column and the dictionaries make fewer than 255 combinations, the
rows are added up in blocks of 1,024. Integer columns that only sums and means read are then
never written out as a whole, and rows that a filter hid are not copied away first.

## Many groups

`finish_partials` merges any number of partials on several cores and finishes the result. It
divides the groups by key into shares of about 131,072, and each worker merges one share of
every partial in a single pass. A function then gets each finished share.

Data that is stored in the order of an integer key, such as orders by number or events by time,
needs no hashing. A batch whose key never falls from one row to the next is grouped by comparing
neighbors. If every partial has such a key, a share is a range of keys instead, which each
partial holds in one piece.

```hirsel
fn large(take f: dataframe.Frame) -> Result[dataframe.Frame, dataframe.Fault] {
    dataframe.frame_filter(f, Lt(box.new(LitI64(300)), box.new(Col("quantity"))))
}

let orders = dataframe.finish_partials(tasks, partials, large, 4, 1073741824)?
```

Filter in that function, or keep the first rows of each share for a later top k, and the
groups it drops are never in memory together. Return the frame as it is to keep every group.
The partials decide the order of the groups, not the worker count. It is first-seen order only
within a share, so sort if order matters. A `GroupFold` keeps first-seen order and holds a merged
state instead of every partial, but merges on one core.

## Values and bounds

- `Count` counts rows. `CountValid` and `CountDistinct` ignore nulls. Distinct equality follows key
  equality, so both signed zeros compare equal and NaNs compare equal. An empty whole-frame
  group has zero counts and null sums, means and extrema.
- Integer sums keep one word per group while every subtotal stays within 2^62, and two words
  from then on, so opposite overflowing subtotals cancel. A final total outside the result type returns `SumOverflow`. A mean uses its input
  count and total. Floating-point addition can round differently if batch boundaries change.
- A partial stores one key tuple and aggregate state per group. Exact distinct counting also
  stores one representative per unique non-null group and value pair. This can grow as large
  as the input. Merging needs transient space for both states, their combined keys and hash
  tables. A frame or combined column holds up to 4,294,967,294 rows. Across batches the signed
  count limit is 9,223,372,036,854,775,807. Exceeding either limit returns `LengthMismatch`.
  These APIs work in memory.

## Several cores

```hirsel
let plan = dataframe.group_plan(65536, 64, 4)
let answer = dataframe.parallel_group_by(tasks, cores, f, keys, metrics, plan, 134217728)?
```

`group_plan(block_rows, max_partials, workers)` uses [collections.reduce.partition](https://github.com/hirsel-lang/collections/blob/e54fb236765ec9ee2469674c660d97e8414218cb/reduce.hirsel).
It groups blocks into at most `max_partials` contiguous ranges of visible rows. Each task reads
shared columns, builds its own result and returns it to the caller. The caller merges in
range order using the same `GroupFold`. Changing only the worker count preserves the tree,
including the order of floating-point additions.

The worker count includes the caller and is capped by available cores. The final argument
bounds each helper in bytes. Leave room in the caller's budget for shared data, all helpers
and the merge. `GroupFault` distinguishes `InvalidPlan`, `Refused` for capacity, `Worker` for a
failed join and `Rejected` for a dataframe error. A failed operation returns no result frame.

## Correctness and profiling

The [laws](laws/partial_laws.hirsel) compare randomized splits, filters and encodings with a
row oracle. They check sparse and dense overlap, overflow cancellation, allocation refusal,
worker cleanup and stable float bits for a fixed partition layout. The million-row mixed case
adapts [DuckDB 1.4.3's partitioned distinct test](https://github.com/duckdb/duckdb/blob/d1dc88f950d456d72493df452dabdcd13aa413dd/test/sql/aggregate/distinct/grouped/partitioned_case.test_slow)
under the [DuckDB MIT notice](JOIN.md#duckdb). Its five groups each have 20,000 distinct large
keys, 200,000 rows and 20 distinct small keys.

The [benchmark](bench/partial.hirsel) uses a Parquet file with integer `RegionID`, `AdvEngineID`,
`ResolutionWidth` and `UserID`. One example is `hits_0.parquet` from the external
[ClickBench partitioned dataset](https://github.com/ClickHouse/ClickBench/blob/6a24dbfc49a683e588ee3603e7fd02dc91509a69/README.md#L113-L134).
The file remains outside this repository.

```sh
hirsel build bench --release --frozen -o frames
./frames partial hits_0.parquet 5
./frames parallel-groups hits_0.parquet 5 1
./frames parallel-groups hits_0.parquet 5 4
```

`partial` splits out 65,536-row frames before timing. `parallel-groups` keeps the source frame
intact, assigns blocks of 65,536 rows to at most 64 ranges and budgets 128 MiB per helper.
Each `query` line reports nanoseconds for grouping, merging, finishing and sorting by descending
row count then ascending region. The width sum and valid count give an exact numerator and
denominator for the mean. Use the same command with different worker counts for scaling.

Zero repeats runs one query and emits every result row. The following check compares all groups
with a separate DuckDB 2.0.1 process on the example file.

```sh
./frames partial hits_0.parquet 0 | tail -n +4 > actual
./frames parallel-groups hits_0.parquet 0 2 | tail -n +4 > parallel
duckdb -no-agent -csv -separator '|' -noheader -c "
  SELECT RegionID, count(*), sum(AdvEngineID), sum(ResolutionWidth),
         count(ResolutionWidth), count(distinct UserID)
  FROM 'hits_0.parquet' GROUP BY RegionID
  ORDER BY count(*) DESC, RegionID ASC NULLS LAST" | sed 's/^/|/;s/$/|/' > expected
cmp expected actual
cmp expected parallel
```

Collect CPU, task and sampled allocation evidence separately from timing. Run from the
repository root to keep source lines attached to the sampled machine code.

```sh
hirsel prof run bench --release --frozen --source-root "$PWD" --set host.prof.stack_bytes=32768 --out group.hprof -- partial hits_0.parquet 40
hirsel prof top group.hprof --limit 12
hirsel prof annotate group.hprof hirsel.ai/dataframe@1/dataframe/factorize_words --code --limit 120
hirsel prof run bench --release --frozen --source-root "$PWD" --no-cpu --tasks --out tasks.hprof -- parallel-groups hits_0.parquet 15 2
hirsel prof tail tasks.hprof
hirsel prof run bench --release --frozen --source-root "$PWD" --no-cpu --mem=sampled --out memory.hprof -- parallel-groups hits_0.parquet 5 2
hirsel prof peak-mem memory.hprof
```

### Merging precomputed string groups

Use `merge-groups MODE REPEATS BATCHES GROUPS PREFIX` to separate merging from input
decoding and the first reduction. Each batch contains `GROUPS` distinct text keys.
`apart` gives each batch new keys. `half` shares the first half of each batch across
all batches. `same` shares every key and rotates their input order. Set `PREFIX` to
the number of shared ASCII bytes before the key suffix. The string minimum compares
twice that prefix length.

```sh
hirsel build bench --release --frozen -o frames
./frames merge-groups apart 5 8 8192 80
./frames merge-groups half 5 8 8192 80
./frames merge-groups same 5 8 8192 80
hirsel prof run bench --release --frozen --out merge.hprof -- merge-groups half 24 8 8192 80
hirsel prof top merge.hprof
hirsel prof annotate merge.hprof hirsel.ai/dataframe@1/dataframe/selected_strings --code
```

Each `query` line reports nanoseconds to fold the ordered partials and finish the
result. At least two batches are required. The driver checks every key, count,
integer sum and minimum of the final result against the input construction. The
whole-process profile also includes input preparation and verification.
