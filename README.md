# Hirsel dataframe

`hirsel.ai/dataframe@1` filters, joins, groups and sorts typed columns. A frame fits in memory.
For a larger dataset, stream batches through the same column operations, merge partial results
or spill to a scratch directory on the same host. The library reads and writes
Parquet through [hirsel.ai/parquet@3](https://github.com/hirsel-lang/parquet).

```hirsel
let large = dataframe.frame_filter(sales, Le(box.new(LitI64(2)), box.new(Col("units"))))?
let placed = dataframe.frame_join(large, shops, [("shop", "id")], Inner)?
let regions = dataframe.frame_group_by(placed, ["region"], [("total", Sum("units"))])?
dataframe.frame_sort(regions, [("total", true, NullsLast)])
```

The [consumer example](examples/consumer/main.hirsel) is the whole program.

## Choosing an operation

| Need | Use | Memory that grows with the data |
| --- | --- | --- |
| Group a frame or combine batches in order | [GroupPartial and GroupFold](PARTIAL.md) | Keys, states and distinct values retained at each merge level |
| Merge batches with many groups on several cores | [finish_partials](PARTIAL.md#many-groups) | Every partial, and one share of the groups for each worker |
| Spread a resident group-by or join over cores | [parallel_group_by](PARTIAL.md) or [frame_join_parallel](JOIN.md) | Input, helper state and output frame |
| Count, sum, count distinct values or find the least string per key in parallel under a memory budget | [feed_frequencies](FREQUENCIES.md) | Input frames or decoded pages, lane workspaces and retained winners |
| Join many batches with one smaller frame | [join_index and join_with](JOIN.md) | The indexed frame and its table, and each output frame |
| Stream sorted rows or inner-join results | [Ordered runs](ORDERED.md) | Input batch, sort workspace and caller-retained output |
| Select the first K rows or compute a window | [Ranking and windows](RANK.md) | Selected rows for top K, ordered rows for windows |
| Compute a column, filter substrings, transform bytes or group by time | [Column expressions](EXPRESSIONS.md) | Visible rows or encoded entries |
| Keep columns in a Store table or another byte store | [column_bytes and column_from_bytes](#columns-and-frames) | The column and its bytes |
| Skip stored batches that a filter cannot match | [frame_bounds and could_match](#columns-and-frames) | One `Bounds` per column of a batch |

Each guide includes executable tests and a benchmark mode. The same [benchmark driver](bench/main.hirsel)
accepts a Parquet input and a repeat count so a profile can cover several identical operations.
For a scan, convert each projected row group with `from_parquet_group`. The Parquet scanner
can prepare partials on several workers and deliver them in source order.

## Columns and frames

A `Column` has a name, a type, a null mask and one of three encodings: `Plain`, `Dict` or `Rle`.
`col_i64`, `col_f64`, `col_text`, `col_dict` and `col_rle` build one, `col_encode` changes its
encoding and `col_cell` reads one value. Encodings never change an answer. Filters and
aggregates over dictionary and run-length columns work on the entries where they can.

`frame_new` makes a `Frame` from columns of one length with distinct names. `frame_select` and
`frame_filter` share the columns and copy no values, and `frame_materialize` drops the rows that
a filter hid. `frame_hide` also hides rows, by a bit per row. A frame has at most 4294967294 rows.

`frame_from_rows` builds a frame from a list of records, one column per field. `column_bytes`
writes a column's values as compact bytes and `column_from_bytes` reads them back. The reader
does not check text again, so give it only bytes that `column_bytes` returned.

`frame_bounds` takes the least and greatest value of each column and whether it holds a null.
Keep that next to a stored batch, and `could_match` tells from it whether a filter could keep a
row, without reading the batch. It answers true when it cannot tell, and when the filter could
report a fault. Text longer than 16 bytes is bounded by its first 16.

## Rules for null, zero and NaN

- `Eq`, `Lt` and `Le` with a null are unknown. `And`, `Or` and `Not` use three-valued logic, and
  a filter keeps the rows whose answer is true.
- A null join key matches nothing, not even another null.
- Null is a group of its own. `CountValid`, `Sum`, `Min`, `Max` and `Mean` skip nulls. All but
  `CountValid` are null for a group that has no other value.
- `-0.0` and `0.0` are one key. Every NaN is one key and sorts after infinity.
- Sorting is stable, and `NullOrder` places the nulls whether or not the key descends.
- `SumOverflow` refuses a filter whose integer arithmetic overflows for a row still in the frame,
  and an integer `Sum` whose total does not fit its type.

`frame_join` builds its table from the smaller frame. The result
leaves out the right frame's keys. A capacity failure during a frame transform leaves the original
frame intact. Streaming sinks may already have consumed an earlier prefix. Check the
operator-specific error before using an output.

## Parquet

`read_parquet(mut file, cols, pushdown)` reads the named columns of a whole file, or all of them.
`pushdown` is a `parquet.Pred`: it skips row groups by their statistics and drops the rows it
rejects. Dictionary columns keep their codes, and the dictionaries of the row groups merge into
one. If a row group stores the column without a dictionary, the result is plain.
`from_parquet_group` converts one row group inside a `parquet` fold.

A Parquet `DATE` arrives as `I32` days since 1970-01-01, and a `DECIMAL` stored in an integer
arrives as that integer, so 12.34 with two fraction digits is 1234. `parquet.group_fields`
gives each column's unit. Written frames do not carry units.

A Parquet `FLOAT16` column arrives as `F32`, which holds every half-precision value exactly.

`write_parquet(f, mut w)` appends row groups of at most 1048576 rows to a `parquet.Writer` that
was opened with `parquet_columns(f)`. After an error the writer may hold some of the groups.

## Authority

The dependency binding permits `[Dir, Tasks, Cores]`. Grant a directory to open Parquet inputs
and to supply scratch storage to the external operators. Callers explicitly pass `Tasks`
and `Cores` to parallel operations. In-memory serial calls take no directory or helper handles.

## Verification

```sh
hirsel fmt --check .
hirsel check . --locked
hirsel test . --frozen --grant Fs
hirsel pack . --frozen --output dataframe.hpkg
```

The laws compare the library with a second evaluator in `laws/reference.hirsel` that visits rows
one at a time, and with answers from DuckDB in `laws/fixtures`, next to the SQL that made them.
They cover masks past the last row, all encodings, join nulls and duplicates, float groups and
order, Parquet round trips with projection and pushdown, and refused memory.

## Resident-frame benchmarks

These measurements cover the six original resident operations before the streaming and parallel additions.

One thread each on one core of an i9-13900 that was also running other work, 29 December 2026. DuckDB
2.0.1 and Polars 2.2.0 ran from Python. Each engine loaded the same Snappy Parquet file into
memory and then ran the query three times in one process, in three rounds that alternated the
engines. The table has the median of the nine query times. The load times and the peak resident
memory of the process, which for DuckDB and Polars includes Python, are medians of nine alternating
rounds on 30 December 2026 on a busy machine (load average around 66), so wall times are higher than
on an idle box. The answers were the same apart from the last digits of floating-point sums.
Best query times are bold.

| Query | Rows | Engine | Query ms | Load ms | Peak MB |
| --- | --- | --- | ---: | ---: | ---: |
| `count` | 10M | Hirsel | **0.6** | 37 | 20 |
| | | DuckDB | 6.4 | 187 | 103 |
| | | Polars | 1.7 | 21 | 85 |
| `sums` | 10M | Hirsel | **3.7** | 187 | 39 |
| | | DuckDB | 6.0 | 715 | 126 |
| | | Polars | 4.2 | 120 | 105 |
| `models` | 10M | Hirsel | **3.2** | 71 | 18 |
| | | DuckDB | 37.8 | 617 | 123 |
| | | Polars | 16.4 | 239 | 220 |
| `phrases` | 10M | Hirsel | **373** | 5072 | 1167 |
| | | DuckDB | 652 | 4967 | 1249 |
| | | Polars | 412 | 4038 | 1248 |
| `inner` | 6M and 1.5M | Hirsel | **22.1** | 346 | 130 |
| | | DuckDB | 54.8 | 538 | 285 |
| | | Polars | 65.3 | 281 | 229 |
| `left` | 1.5M and 6M | Hirsel | **30.6** | 299 | 130 |
| | | DuckDB | 37.2 | 524 | 284 |
| | | Polars | 45.0 | 264 | 228 |

In those runs Hirsel had the lowest median query time on all six, from 1.1 times faster than Polars on `phrases` and `sums`
to 5.1 times on `models`, and uses less memory than either peer on all six. Its Parquet load is
3.4 times faster than Polars on `models` and 1.1 to 1.8 times slower in wall time on the other five
(using fewer user cycles than Polars on `models`, `inner` and `left`, and matching it within 2% on
`sums`); it is faster than DuckDB on all but `phrases` (within 2%).

The first four queries use the first ten files of the partitioned ClickBench dataset, 10 million
rows. `phrases` is ClickBench Q23 without its `LIKE`, which `Expr` does not have, and with every
group ordered instead of ten. `models` stands in for Q29, whose regular expression `Expr` does
not have either. The joins use TPC-H at scale factor 1. Dates are days since 1970, and 9204 is
15 March 1995.

```sql
-- count
SELECT count(*) FROM hits WHERE AdvEngineID <> 0;
-- sums
SELECT sum(AdvEngineID), count(*), avg(ResolutionWidth) FROM hits;
-- models
SELECT MobilePhoneModel, count(*) c FROM hits WHERE MobilePhoneModel <> ''
GROUP BY MobilePhoneModel ORDER BY c DESC, MobilePhoneModel;
-- phrases
SELECT SearchPhrase, min(URL), count(*) c FROM hits WHERE SearchPhrase <> ''
GROUP BY SearchPhrase ORDER BY c DESC, SearchPhrase;
-- inner
SELECT o_orderpriority, count(*), sum(l_extendedprice)
FROM lineitem JOIN orders ON l_orderkey = o_orderkey
WHERE l_shipdate > 9204 AND o_orderdate < 9204
GROUP BY o_orderpriority ORDER BY o_orderpriority;
-- left
SELECT count(*), count(l_extendedprice), sum(l_extendedprice)
FROM (SELECT * FROM orders WHERE o_orderdate < 9204)
LEFT JOIN (SELECT * FROM lineitem WHERE l_shipdate > 9204) ON l_orderkey = o_orderkey;
```

[bench/main.hirsel](bench/main.hirsel) is the Hirsel side. It takes a query, the path of
`hits.parquet` or of the directory with `lineitem.parquet` and `orders.parquet`, and a repeat
count:

```sh
hirsel build bench --release -o frames
taskset -c 6 ./frames models hits.parquet 3
```

### Group key growth

`growth DISTRIBUTION REPEATS ROWS` builds a frame in memory and times one group-by per
repeat. The `join` case uses an inner self-join on distinct keys. Each `query` line gives
nanoseconds. After timing, the driver checks every output key in first-visit order and every
group count against the input formula, then prints the row count. The profile includes input
generation and this final check, so use enough repeats for the measured operation to dominate.

```sh
hirsel build bench --release -o frames
./frames growth unique 12 524288
hirsel prof run bench --release --out groups.hprof -- growth unique 120 524288
hirsel prof top groups.hprof
hirsel prof annotate groups.hprof hirsel.ai/dataframe@1/dataframe/index_words --code
hirsel prof run bench --release --no-cpu --mem=exact --out alloc.hprof -- growth repeat 1 524288
hirsel prof peak-mem alloc.hprof
```

Use `unique` for dispersed signed keys, `dense` for consecutive keys, `repeat` for seven
keys and `sparse` for roughly one key per sixteen rows. `runs`, `stretched`, `clumps` and `twice`
keep each dispersed key for 1,024, 16, four or two adjacent rows, respectively. With `late`, the
first half shares one key. With `front`, the first eighth is distinct and the rest repeats the first key.
`null` makes every fourth key null. `pairs` combines two narrow columns into distinct pairs.
Try row counts just above powers of two to expose a final resize. For a Parquet comparison,
run [partial and parallel groups](PARTIAL.md) on the same input.

### Converting decoded Parquet groups

`bridge FILE REPEATS COLUMN MODE [FILTER_COLUMN]` times `from_parquet_group` on a
projection of one column. Use `all` as the unfiltered control, `empty` or `nonempty`
for bytes or text, and `null` or `present` for any type. The filter defaults to the
projected column. Supply a separate filter column to select fixed-width rows using a
string predicate, for example.

```sh
hirsel build bench --release -o frames
./frames bridge hits.parquet 8 Referer nonempty
./frames bridge hits.parquet 8 Referer all
./frames bridge hits.parquet 8 UserID nonempty Referer
hirsel prof run bench --release --out bridge.hprof -- bridge hits.parquet 12 Referer nonempty
hirsel prof top bridge.hprof
hirsel prof annotate bridge.hprof hirsel.ai/dataframe@1/dataframe/append_group --code
```

The driver reads the file into memory and decodes each group once. Each `query`
line sums the conversion time in nanoseconds for one repeat across the groups.
After timing, it checks the last frame against every surviving physical cell in order.
The report gives surviving and physical row counts, planned groups and how many
nonempty groups used a dictionary. Record these counts when comparing files.
The whole-process profile also includes decoding and the cell checks.
