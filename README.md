# Hirsel dataframe

`hirsel.ai/dataframe@1` holds typed columns in memory and filters, joins, groups and sorts them.
It reads and writes Parquet through `hirsel.ai/parquet@3`. Everything runs on one thread of one
host, and a frame has to fit in memory.

```hirsel
let large = dataframe.frame_filter(sales, Le(box.new(LitI64(2)), box.new(Col("units"))))?
let placed = dataframe.frame_join(large, shops, [("shop", "id")], Inner)?
let regions = dataframe.frame_group_by(placed, ["region"], [("total", Sum("units"))])?
dataframe.frame_sort(regions, [("total", true, NullsLast)])
```

The [consumer example](examples/consumer/main.hirsel) is the whole program.

## Columns and frames

A `Column` has a name, a type, a null mask and one of three encodings: `Plain`, `Dict` or `Rle`.
`col_i64`, `col_f64`, `col_text`, `col_dict` and `col_rle` build one, `col_encode` changes its
encoding and `col_cell` reads one value. Encodings never change an answer. Filters and
aggregates over dictionary and run-length columns work on the entries where they can.

`frame_new` makes a `Frame` from columns of one length with distinct names. `frame_select` and
`frame_filter` share the columns and copy no values, and `frame_materialize` drops the rows that
a filter hid. A frame has at most 4294967294 rows.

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
leaves out the right frame's keys. Every operation that allocates returns `Capacity` if the
caller's memory bound refuses it, and changes nothing.

## Parquet

`read_parquet(mut file, cols, pushdown)` reads the named columns of a whole file, or all of them.
`pushdown` is a `parquet.Pred`: it skips row groups by their statistics and drops the rows it
rejects. Dictionary columns keep their codes, and the dictionaries of the row groups merge into
one. If a row group stores the column without a dictionary, the result is plain.
`from_parquet_group` converts one row group inside a `parquet` fold.

`write_parquet(f, mut w)` appends row groups of at most 1048576 rows to a `parquet.Writer` that
was opened with `parquet_columns(f)`. After an error the writer may hold some of the groups.

## Authority

The package needs `[Dir, Tasks]`. Only `read_parquet` reaches `Dir`, for the open file it is
given. `Tasks` comes from `hirsel.ai/parquet`.

## Verification

```sh
hirsel fmt --check .
hirsel check . --locked
hirsel test . --all --frozen
hirsel pack . --frozen --output dataframe.hpkg
```

The laws compare the library with a second evaluator in `laws/reference.hirsel` that visits rows
one at a time, and with answers from DuckDB in `laws/fixtures`, next to the SQL that made them.
They cover masks past the last row, all encodings, join nulls and duplicates, float groups and
order, Parquet round trips with projection and pushdown, and refused memory.

## Benchmarks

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

Hirsel wins all six queries, from 1.1 times faster than Polars on `phrases` and `sums`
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
