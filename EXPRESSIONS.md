# Expressions over columns

Use a normal Hirsel function to combine filters and derived columns. For example, count hits
by UTC minute for URLs containing a literal byte sequence.

```hirsel
fn by_minute(f: dataframe.Frame, keyword: Bytes) -> Result[dataframe.Frame, dataframe.Fault] {
    let pred: dataframe.Expr = Contains(box.new(Col("URL")), clone(keyword))
    let matched = dataframe.frame_filter(f, pred)?
    let seconds = dataframe.frame_column(matched, "EventTime")?
    let bucket = dataframe.col_time_bin(seconds, "minute", Minute)?
    let times = dataframe.frame_new([take bucket])?
    dataframe.frame_group_by(times, ["minute"], [("hits", Count("minute"))])
}
```

## Choosing the operation

- `Contains(value, needle)` accepts a Text or Bytes value and a literal byte sequence.
  It is case-sensitive, treats every byte literally, and matches an empty needle in every
  non-null value. A null value yields unknown, including under `Not`. The bound predicate uses
  `list.prepare_bytes` and `list.find_prepared`. Single-column filters can evaluate dictionary
  entries or runs once and spread those answers to the original rows.
- `frame_with(f, name, e)` adds the value of an expression as a column, for example
  `Mul(price, Sub(one, discount))`. Integers use checked 64-bit arithmetic, and `SumOverflow`
  names the first column of an operation that overflowed in a row still in the frame. A test
  gives Bool, and a row whose answer is unknown is null.
- `col_byte_len(c, name)` counts bytes as I64, including zero bytes and every byte of UTF-8.
- `col_map_bytes(c, name, transform)` passes each used, non-null Text or Bytes value to a
  `scoped[view] fn(Bytes) -> Bytes`. Treat the callback as a pure transformation. It can run
  once for a whole run or for all rows sharing a dictionary entry. It returns owned bytes.
  Parsing and validation belong in the callback or the library it calls.
- `frame_when_bytes(f, pred, source, otherwise, name)` selects the named source's bytes for
  true and the constant bytes for false or unknown. A null selected source stays null.
  The output is a plain Bytes column in the order of the rows left in `f`.
- `col_time_bin(c, name, unit)` returns the start of the UTC `Minute`, `Hour` or `Day`.
  I64 holds signed Unix seconds and Micros holds signed Unix microseconds. The result uses
  the input unit and type. Flooring −1 second to the minute gives −60 seconds. A boundary
  below the type's minimum returns `SumOverflow` naming the input.
- `col_minute(c, name)` extracts the UTC minute within the hour as I64, from 0 to 59.
  At −1 microsecond it returns 59.

The four `col_*` operations retain nulls and encoding. Use `frame_column` first to restrict
an operation to the rows left after a filter. This also keeps removed values out of the
callback and overflow checks.

## Test and profile

Run the [expression laws](laws/expressions_laws.hirsel) and the [independent row
evaluator](laws/filter_laws.hirsel) with the normal package toolchain.

```sh
hirsel test . --frozen --filter expressions_ --filter filters_agree_with_rows
```

The [benchmark](bench/expressions.hirsel) uses one ClickBench Parquet shard. Put
`hits_0.parquet` under the executable's working directory. Load time is reported separately.
The timed queries include aggregation and sorting where applicable.

| Query | Reads | Result |
| --- | --- | --- |
| `contains` | URL | Count rows containing literal `google` (ClickBench Q21) |
| `lengths` | URL | Total byte length and number of non-null URLs |
| `minutes` | EventTime | All UTC minute buckets and row counts, in chronological order |

```sh
hirsel build bench --release --frozen -o ./dataframe-bench
./dataframe-bench contains hits_0.parquet 9
hirsel prof exec ./dataframe-bench --out contains.hprof -- contains hits_0.parquet 460
hirsel prof summary contains.hprof
hirsel prof annotate contains.hprof std/list/find_prepared --code
```

Substitute `lengths` or `minutes` to investigate those paths. Save the exact binary and
input digest with the profile. The profile includes one load and all repetitions.
Use the separate query timings for comparisons and check every result against an independent
reference. `minutes` deliberately groups all rows. It differs from filtered ClickBench Q43.

## Sources

The substring, UTF-8 and time laws adapt examples from DuckDB
[`test_contains`](https://github.com/duckdb/duckdb/blob/d1dc88f950d456d72493df452dabdcd13aa413dd/test/sql/function/string/test_contains.test),
[`test_contains_utf8`](https://github.com/duckdb/duckdb/blob/d1dc88f950d456d72493df452dabdcd13aa413dd/test/sql/function/string/test_contains_utf8.test)
and [`test_date_trunc`](https://github.com/duckdb/duckdb/blob/d1dc88f950d456d72493df452dabdcd13aa413dd/test/sql/function/date/test_date_trunc.test).
The benchmark refers to [ClickBench](https://github.com/ClickHouse/ClickBench/tree/6a24dbfc49a683e588ee3603e7fd02dc91509a69)
by query number. Obtain the data separately from its publisher.

DuckDB's [MIT license](https://github.com/duckdb/duckdb/blob/d1dc88f950d456d72493df452dabdcd13aa413dd/LICENSE)
for the adapted test material follows.

Copyright 2018-2025 Stichting DuckDB Foundation

Permission is hereby granted, free of charge, to any person obtaining a copy of this software and associated documentation files (the "Software"), to deal in the Software without restriction, including without limitation the rights to use, copy, modify, merge, publish, distribute, sublicense, and/or sell copies of the Software, and to permit persons to whom the Software is furnished to do so, subject to the following conditions:

The above copyright notice and this permission notice shall be included in all copies or substantial portions of the Software.

THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY, FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM, OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE SOFTWARE.
