# Selection and windows

For example, find the ten largest amounts after the first page, breaking ties by time.
The output retains the original columns.

```hirsel
let order: List[(String, bool, dataframe.NullOrder)] = [
    ("amount", true, NullsLast),
    ("time", false, NullsLast),
]
dataframe.frame_top_k(sales, order, 10, 10)
```

`frame_top_k(f, keys, k, offset)` uses the stable order of `frame_sort`, including when the
keys repeat, are empty or contain nulls. Offsets count visible rows in that order. A small
prefix keeps at most twice the prefix length in candidates and processes columns a block at a
time. When the prefix exceeds half the visible frame, selection uses the full sort. A string's
leading bytes can reject a candidate outright. Equal prefixes still require comparison of the
actual bytes, then all later keys, then input position.

Use `top_indices(rows, k, offset, keep, cmp)` to order by a calculated value, for example
to compare ratios without rounding. It returns zero-based indices under `rows`. The two
scoped functions take an index and a pair of indices respectively. `keep` determines which
indices reach `cmp`. The comparator must give a consistent order. Equal rows keep their input
order. `frame_take(f, indices)` reads positions in the visible frame and permits repeats.
If the callbacks use a filtered frame, pass `frame_rows(f)` and read columns through
`frame_column(f, name)` so the row positions agree. `BadRow(index, count)` reports the first
out-of-range position.

## Window results

```hirsel
dataframe.frame_window(
    sales,
    ["region"],
    [("time", false, NullsLast)],
    [
        ("ordinal", RowNumber),
        ("rank", Rank),
        ("dense", DenseRank),
        ("known", RunningCount("amount")),
        ("total", RunningSum("amount")),
        ("recent", MovingMean("amount", 6)),
    ],
)
```

The result contains the visible rows in ascending partition order with nulls last.
Within each partition it uses the given stable sort order. An empty partition list creates
a single partition. An empty order list makes all rows in a partition peers. The output
columns are appended in the supplied order.

| Output | Value within a partition |
| --- | --- |
| `RowNumber` | One-based position, also the running row count |
| `Rank` | Position of the first row with these order keys |
| `DenseRank` | One plus the number of earlier distinct order keys |
| `RunningCount(name)` | Number of non-null values through the current row |
| `RunningSum(name)` | Sum through the current row, null until the first non-null value |
| `MovingMean(name, preceding)` | Mean of non-null values in the current row and up to `preceding` previous rows |

The running aggregates advance one row at a time, including within a tie. Ranks and
counts use I64. Sum follows group-by widening rules. Any overflowing integer prefix
returns `SumOverflow`, even when a later row would bring the total back into range.

### Moving averages

`MovingMean("amount", 6)` covers at most seven physical rows in the sorted partition.
A null occupies a row but contributes nothing to the sum or count. The mean is null if
all values in the frame are null. A bound of zero selects just the current row.
`int.U64_MAX` covers the entire prefix and never wraps. No frame crosses a partition.

The result is F64. Integer inputs use the same wide exact accumulator as grouped means,
including sums beyond I64 or U64. Conversion of the total to F64 and the final division
can round. F32 and F64 input sums use ordinary F64 arithmetic, so cancellation can lose
precision and a finite sum can overflow to infinity before division. Different addition
orders can give different low bits. NaNs and infinities only affect windows containing
them or an overflowing intermediate sum.

After sorting, the mean takes linear time. Each window combines the current chunk's prefix
and the previous chunk's remaining suffix. The implementation overwrites expired slots
in place and never subtracts floats. It retains at most one window of totals, capped by
partition length. Zero and full-input bounds need no window buffer.

## Test and profile

[The laws](laws/rank_laws.hirsel) compare outcomes cell by cell against a stable sort of
row indices and a separate row evaluator. They also check that refining small ties in a
large dictionary fits a linear step budget for fixed tie widths.

[The benchmarks](bench/rank.hirsel) use a [ClickBench](https://github.com/ClickHouse/ClickBench/tree/6a24dbfc49a683e588ee3603e7fd02dc91509a69)
shard in the working directory. These are operator comparisons over the same three columns.
Both `topk` and `sorted` return the first ten rows ordered by EventTime and SearchPhrase.
The latter sorts the complete input first. `window` computes row number, rank, dense rank,
the running phrase count and the running sum of AdvEngineID. `moving` computes the
mean EventTime for each row and its 31 predecessors under the same partition and order.
Load and query times are in nanoseconds. Profiles include the initial load and every repeat.

```sh
hirsel test . --grant Fs --frozen --filter rank_
hirsel build bench --release --frozen -o /tmp/frame-rank
/tmp/frame-rank topk hits_0.parquet 7
/tmp/frame-rank sorted hits_0.parquet 7
/tmp/frame-rank window hits_0.parquet 7
/tmp/frame-rank moving hits_0.parquet 7
hirsel prof exec /tmp/frame-rank --out /tmp/topk.hprof -- topk hits_0.parquet 1024
hirsel prof top /tmp/topk.hprof --limit 12
hirsel prof annotate /tmp/topk.hprof hirsel.ai/dataframe@1/dataframe/put_rows --code --debug /tmp/frame-rank
hirsel prof exec /tmp/frame-rank --out /tmp/window.hprof -- window hits_0.parquet 24
hirsel prof top /tmp/window.hprof --limit 12
hirsel prof exec /tmp/frame-rank --out /tmp/moving.hprof -- moving hits_0.parquet 24
hirsel prof top /tmp/moving.hprof --limit 12
hirsel prof annotate /tmp/moving.hprof hirsel.ai/dataframe@1/dataframe/slide_total --code --debug /tmp/frame-rank
hirsel prof annotate /tmp/window.hprof hirsel.ai/dataframe@1/dataframe/compare_keys --code --debug /tmp/frame-rank
```

Use these DuckDB references with the same file. The physical file row number makes the
stable order explicit. Rank comparisons exclude the file row number so peers share ranks.

```sql
SELECT AdvEngineID, hex(SearchPhrase), EventTime
FROM read_parquet('hits_0.parquet', file_row_number=true)
ORDER BY EventTime, SearchPhrase, file_row_number
LIMIT 10;

SELECT AdvEngineID, hex(SearchPhrase), EventTime,
       row_number() OVER r, rank() OVER peers, dense_rank() OVER peers,
       count(SearchPhrase) OVER r, sum(AdvEngineID) OVER r
FROM read_parquet('hits_0.parquet', file_row_number=true)
WINDOW peers AS (PARTITION BY AdvEngineID ORDER BY EventTime, SearchPhrase),
       r AS (PARTITION BY AdvEngineID ORDER BY EventTime, SearchPhrase, file_row_number
             ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
ORDER BY AdvEngineID, EventTime, SearchPhrase, file_row_number;

SELECT AdvEngineID, hex(SearchPhrase), EventTime,
       avg(EventTime) OVER (
           PARTITION BY AdvEngineID
           ORDER BY EventTime, SearchPhrase, file_row_number
           ROWS BETWEEN 31 PRECEDING AND CURRENT ROW)
FROM read_parquet('hits_0.parquet', file_row_number=true)
ORDER BY AdvEngineID, EventTime, SearchPhrase, file_row_number;
```

## Sources

The laws adapt cases from DuckDB
[`test_top_n`](https://github.com/duckdb/duckdb/blob/d1dc88f950d456d72493df452dabdcd13aa413dd/test/sql/topn/test_top_n.test),
[`test_top_n_nulls_small`](https://github.com/duckdb/duckdb/blob/d1dc88f950d456d72493df452dabdcd13aa413dd/test/sql/topn/test_top_n_nulls_small.test),
[`test_rank`](https://github.com/duckdb/duckdb/blob/d1dc88f950d456d72493df452dabdcd13aa413dd/test/sql/window/test_rank.test),
[`test_basic_window`](https://github.com/duckdb/duckdb/blob/d1dc88f950d456d72493df452dabdcd13aa413dd/test/sql/window/test_basic_window.test),
[`window_rolling_summation`](https://github.com/duckdb/duckdb/blob/d1dc88f950d456d72493df452dabdcd13aa413dd/test/sql/window/window_rolling_summation.test_slow)
and [`test_dense_rank`](https://github.com/duckdb/duckdb/blob/d1dc88f950d456d72493df452dabdcd13aa413dd/test/sql/window/test_dense_rank.test).
The [DuckDB MIT notice](EXPRESSIONS.md#sources) covers the adapted test material.
