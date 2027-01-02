# Exact frequencies in bounded parallel lanes

Use this when retaining every group or every distinct pair would dominate memory.
Open a `FrequencyTable`, and pass each frame of visible rows to `feed_frequencies` with
one of its feeds. This example ranks regions by distinct user count and also
returns the number of events and total width in each region.

```hirsel
let config = dataframe.FrequencyConfig(
    memory_bytes: 268435456, scratch_bytes: 1073741824, lanes: 4, counts: DistinctRows,
)
let t = result.unwrap(dataframe.frequencies(tasks, scratch, config))
let mut feed = dataframe.frequency_feed(t)
for part in frames {
    result.unwrap(dataframe.feed_frequencies(
        mut feed, part, ["RegionID"], Some("UserID"), ["ResolutionWidth"], [],
    ))
}
let summary = result.unwrap(dataframe.finish_frequencies(take t, 10, MostDistinct))
```

Inside a Parquet fold, `feed_parquet_counts(mut feed, g, ["key"], Some("id"))`
counts the selected rows by key and their distinct non-null IDs. Use `None`
to count rows alone or pass several column names for a composite key. The
result is the same as feeding the selected frame with no sums or minima.

For sums, least strings or computed columns, call
`feed_parquet_frequencies(mut feed, g, keys, distinct, sums, mins, columns)`. It groups the
rows where the page holds them and copies only the strings that leave in a block. Each
computed column needs a fresh name:

- `Part(name, field, part)` is the bytes that `part` picks from each string of `field`, as a
  start and an end. The host of an address costs no copy of it.
- `Size(name, field)` is the number of bytes of each string of `field`, as `U32`.
- `Computed(column)` has one value per surviving row in scan order. Read its inputs with
  `parquet_column(g, name)`.

```hirsel
dataframe.feed_parquet_frequencies(
    mut feed, g, ["Host"], None, ["Bytes"], ["Referer"],
    [Part("Host", "Referer", host_of), Size("Bytes", "Referer")],
)?
```

To count the rows by one stored column and nothing else, read it with `parquet.each_value`:

```hirsel
parquet.each_value(mut rows, scoped fn(g, c) {
    dataframe.feed_parquet_values(mut feed, g, c) ?=> |_| Shape("cannot count")
})
```

It counts the dictionary of a row group once, from the stored ids, and no row is read. Without
a filter that also holds for several columns, each with a feed of its own. A filter on the only
column tests each entry instead of each row. Dictionary ids never reach a lane.

Other rows are folded before it travels, as [below](#memory-and-io). All paths
send the same typed values, so lanes can combine groups across encodings and row groups.

- `count_frequencies(take t)` ends the table and returns the number of groups instead,
  including one for a null key. A table opened with `counts: GroupsAlone` answers nothing
  else, and groups single numbers faster. With no key columns, any nonempty input forms one group.
  An empty stream has zero groups.
- `summary.top` holds up to the requested number of rows. `MostRows` and
  `MostDistinct` rank descending. `ByKey` and ties use the ascending typed
  key tuple, with nulls last. Tuple boundaries, zero bytes and empty values
  are significant. The keys follow frame ordering for NaN and signed zero.
- A distinct metric counts different non-null values per key across **all** frames.
  Only a table that counts `DistinctRows` takes one, and it takes no frame without one.
  With `GroupRows` the distinct count is zero. Asking for what a table does not count
  returns `NotCounted`.
- Sums accept I32, U32 and I64, skip nulls and return a signed I64 cell or
  `Missing` if the group had no valid input. A wider internal total allows cancellation
  before the final range check. Only the groups in the answer are checked. Errors include
  the name of the overflowing column.
- The last argument names string columns whose least value, by bytes, each group keeps.
  `mins` holds them, or `Missing` for a group of nulls.
- Every frame or page must have the same ordered names and types for keys, distinct metric,
  summed fields and least strings. Encodings and other columns may differ.
- Lanes group rows after `feed_frequencies` returns. Once one has failed, for example
  because frames disagree or the scratch budget is full, feeding returns `Stopped`.
  `finish_frequencies` gives the cause and never returns a partial result.
- A feed may move to another unit. Give each unit that decodes input its own, as the
  `context` of a Parquet scan can, and finish once they have all returned. Then a
  decoded frame never waits for the unit that reads the answer. A feed keeps its working
  memory from one call to the next, so use it for as much of the input as you can.

## When only the first keys are needed

For counts ordered by key with a small limit, a scan can return
`first_parquet_counts(g, keys, k)` for each selected group. Start the
reduction with `first_counts(k)`, combine parts using
`merge_first_counts(mut total, take part)`, and read `first_count_rows(total)`.
The result contains at most k ascending keys, nulls last, with exact row counts.
A key with k distinct predecessors in one part already has k predecessors
globally. Every winning key therefore appears in every local prefix where
it occurs, including ties on its leading fields.

`first_count_bound(total)` gives the leading value of the last key once all k
places are taken. Return it from the merge of `parquet.scan_files_top` ordered by
the leading key, and later row groups read only rows that can still win. Counts
stay exact: a winning key is at or below every earlier bound.

The scan retains at most k row positions per group. Only the selected keys
and their counts cross the worker boundary. Merging rejects different limits,
key names or types, and reports count overflow. This operation does not
compute cardinality. Use `count_frequencies` for the total number of groups, and
`finish_frequencies(..., ByKey)` for distinct counts, sums or minima.

## Lanes

`feed_frequencies` writes each group as one fixed-width row of 64-bit words: its keys,
its row count, its sums, then its least strings. A number is one word whose unsigned order is that of its
values. A string is two, its length and first four bytes, then its other bytes or, past
12 bytes, where they are in a buffer beside the rows. Rows are written, hashed and split
by the top hash bits a column at a time, and leave in blocks of about 1 MiB.
Rows of one number that only count leave in blocks of 256 KiB. Those that stand for a single
row travel as the number alone, as all do if the table counts `GroupsAlone`.
If at least half the rows of another block hold one value of each number, no nulls and only
empty strings, those rows travel packed: without a count or strings, and with the 8, 16, 32
or 64 bits that each column of numbers needs in that block.
`frequencies` starts `lanes` worker units that each own a range of hashes. Each lane
passes an immutable block on to the next, then folds only its own records. No key
reaches two lanes, so their groups add up and their winners merge without comparing
groups again. Two blocks may wait before each lane, and feeding waits beyond that.

A distinct metric needs two stages. The first lanes group by key and distinct value
together, which also spreads the values of one very frequent key. They then send one
record per pair to a second group of lanes that owns each key alone and counts its
pairs. The second stage takes a quarter of the memory and scratch.

Start the table before a scan that sizes itself from the remaining budget. The lanes
reserve their memory when the table opens.

## Memory and I/O

Each lane holds its groups as the same rows, with a hash index that grows
as groups arrive. Groups of one number need no index, as their rows are the slots of the
table. Its table starts with at most 32 MiB, which costs far fewer cache and
page misses than one of gigabytes. A full table that combined at least half its rows
gets four times the room, until the lane's memory is gone. Otherwise the lane splits its
range of hashes into at most 64 smaller ones, appends its rows to a block per range and
starts again. When the input ends, each range returns to the table alone. The table gets
room for all rows of the range if that much is free, and splits again if not. If only the number of groups is wanted and they are single numbers, a range goes through a
set of the numbers instead, as long as the largest fits. Nothing is
sorted. Rows that came packed wait packed
for the table. Rows keep their form in a block, so reading one back costs a copy. A table that
combined less than half its rows sends the next rows, eight times its groups, straight
to the blocks.

Once a lane has its first groups, a row whose group can't reach them is left out. Before a
range returns to the table, its rows add their scores to up to 1 MiB of small counts, found by
hash. Groups can share a count, so it is never less than the score of any of them. Only
rows whose count passes the worst group held so far are grouped, unless more than half pass
or part of the range is in the block file.

Blocks stay in memory while there is room beside the table. The rest go to one unlinked
[block file](https://github.com/hirsel-lang/collections/tree/main/spill#partition-without-sorting)
per split, so a lane uses scratch only when its memory is full. An eighth of a lane's
memory, up to 16 MiB, is for blocks under way. Half of that and of a table is for
strings past 12 bytes, if a row has any strings.
The lanes divide `memory_bytes` and `scratch_bytes` evenly. Each
also reserves 32 MiB for messages, outgoing pairs and its winners. The budgets exclude
the input frames, blocks on their way and the returned winners.
For high-cardinality streaming joins and sort, see [ordered runs](ORDERED.md).

Both feeds first fold equal tuples, including the distinct metric, 1,024 rows and one
column at a time. Keys of one or two numbers combine only with the row before them. Other
keys combine with a row that the outgoing block still holds, found by the last place of its
hash among 8,192. Only new rows are written, and only the strings of rows that leave are
copied. This removes the repeats of clustered keys and never drops a row. A user appearing in
two frames counts once per group. `summary.io.rows` counts records entering the
first lanes after this reduction. `summary.io.groups` counts the distinct tuples that they
grouped, including the distinct metric when present, without those left out early. `blocks` and the byte counters cover the files of both stages and
exclude filesystem metadata and device write amplification. `splits` is the most times
one row was split off, in memory or not.

## Tests and measurement

The [differential laws](laws/external_laws.hirsel) use the ordinary resident group-by
and stable sort as a second implementation. They also verify sums from row arithmetic,
sparse dictionary lookups, nulls, overflow, failed lanes and repeated splits.
The [DuckDB grouped-distinct tests](https://github.com/duckdb/duckdb/blob/d1dc88f950d456d72493df452dabdcd13aa413dd/test/sql/aggregate/distinct/grouped/partitioned_case.test_slow)
motivate repeating values across partitions. Keep repeated values, sparse selections
and almost-unique pairs in the same experiment.

```sh
hirsel test . --frozen --grant Fs --filter external_groups --filter external_totals --filter sparse_keys
hirsel build bench --release --frozen -o frames
./frames frequencies hits_0.parquet 5 8388608 4
./frames frequent-clustered hits_0.parquet 5 8388608 4
./frames frequent-ids hits_0.parquet 5 8388608 4
./frames frequent-mixed hits_0.parquet 5 8388608 4
./frames frequent-skew hits_0.parquet 5 8388608 4
./frames frequent-sparse hits_0.parquet 5 8388608 4
./frames frequent-values hits_0.parquet 5 8388608 4
./frames frequent-pairs hits_0.parquet 5 8388608 4
hirsel prof run bench --frozen --release --set host.prof.stack_bytes=65408 --out counts.hprof -- frequencies hits_0.parquet 40 8388608 4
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
The last argument is the number of lanes. `prepare` includes local grouping and
writing rows, `push` any wait for a full lane, and `finish` the remaining grouping,
merging and selection. `visible`, `records` and `tuples` show the input, lane and
distinct tuple counts.
Formatting and output comparison follow the timer. Repeat with a larger workspace
and compare the final output as well as the spill counters.
