# Joining on several cores

Use `frame_join` for the serial operation. `frame_join_parallel` accepts the same frames, key pairs and join kind. The caller chooses a worker count including the caller and an output row limit.

```hirsel
let answer = dataframe.frame_join_parallel(
    tasks, cores, 4, 1000000, orders, items, [("id", "order_id")], Left,
)
```

The calling program supplies `Tasks` and `Cores`. A four-worker run needs three available helper cores. The operation takes at most the available helpers and follows the serial path for one worker or an empty input. Zero workers returns `BadWorkers`. A zero row limit accepts an empty result.

The smaller input builds one immutable lookup table per key and a table of combined ids for each extra key. A single key of whole numbers needs no hashing if they lie close together, within about 256 times their count: the table is then a bitmap of their range. Workers probe consecutive ranges of the other input. The ordered merge preserves left row order and, for each matching left row, the source order of its right matches. A heavily repeated probe key can span several workers. A null in any key never matches. Semi and anti joins return a mask over the left columns.

The output count is checked before expanding duplicate matches. A refusal returns `JoinInput(LengthMismatch(actual, limit))`, where the effective limit is the smaller of the requested limit and the frame limit. The limit covers rows. The caller's byte budget independently covers indexes, retained matches, worker allocations, and result columns. A refusal can occur before counting finishes. Allocation failures return `JoinInput(Capacity(...))`. The caller gets `JoinWorker(...)` if a helper fails to join.

## Join batches with one index

A scan delivers its rows in batches. `join_index` builds the right side once, and `join_with` joins each batch with it. A `JoinIndex` can cross to scan workers, which then share the table and the right columns without copying them.

```hirsel
let index = dataframe.join_index(orders, ["id"])?
let placed = dataframe.join_with(items, index, ["order_id"], Inner)?
```

An inner or semi join with few matches can drop the other rows while the file is read, before their remaining columns are decoded. `join_filter` turns the index into a filter for the scan, and the join still runs on what the scan returns.

```hirsel
let filter = dataframe.join_filter(index, "order_id")
```

It is `None` unless the index has one key column of whole numbers close together. Use `And` to combine it with the scan's own filter.

The index always holds the right frame, however small the batch is, so put the smaller input there. The result has the columns, order and errors of `frame_join`. Filter and select the right frame before indexing it. The index keeps its columns alive, and an inner or left join copies every one of them that is not a key.

## Reproduce

From the repository root, with the two TPC-H scale factor 1 Parquet inputs from the [inner benchmark](README.md) under `data/`:

```sh
hirsel test . --locked --filter parallel_join --grant Fs
hirsel build bench --locked --release --set build.workers=4 -o join-bench
./join-bench parallel_join data 12 1
./join-bench parallel_join data 12 4
hirsel prof run bench --release --frozen --tasks --out join.hprof -- parallel_join data 40 4
hirsel prof summary join.hprof
```

Each `query` line gives nanoseconds for a fresh build, probe, ordered merge and materialized frame. Loading and filtering happen once before the timer. The final row count, priority counts and price totals come from the last result, outside the timer. Compare all groups with the README query and round floating price totals to cents. Record warmups separately. Small inputs and workloads dominated by building the smaller table or gathering payload columns may favor one worker.

## Reference cases

The [join laws](laws/parallel_join_laws.hirsel) use the existing DuckDB answer fixture and adapt the following MIT-licensed cases.

- DuckDB 1.4.3 [test_join_duplicates](https://github.com/duckdb/duckdb/blob/d1dc88f950d456d72493df452dabdcd13aa413dd/test/sql/join/inner/test_join_duplicates.test) supplies the three-row input and 10,240 duplicates. The law also checks both payloads and refuses a much larger duplicate expansion.
- Polars py-1.36.1 [test_semi_anti_join](https://github.com/pola-rs/polars/blob/2a151c10fa76790711c2f75e6d012dd69c627ddd/py-polars/tests/unit/operations/test_join.py#L27-L70) supplies the repeated two-column keys and expected retained rows.

### DuckDB

```text
Copyright 2018-2025 Stichting DuckDB Foundation

Permission is hereby granted, free of charge, to any person obtaining a copy of this software and associated documentation files (the "Software"), to deal in the Software without restriction, including without limitation the rights to use, copy, modify, merge, publish, distribute, sublicense, and/or sell copies of the Software, and to permit persons to whom the Software is furnished to do so, subject to the following conditions:

The above copyright notice and this permission notice shall be included in all copies or substantial portions of the Software.

THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY, FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM, OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE SOFTWARE.

```

### Polars

```text
Copyright (c) 2025 Ritchie Vink
Some portions Copyright (c) 2024 NVIDIA CORPORATION & AFFILIATES. All rights reserved.

Permission is hereby granted, free of charge, to any person obtaining a copy
of this software and associated documentation files (the "Software"), to deal
in the Software without restriction, including without limitation the rights
to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
copies of the Software, and to permit persons to whom the Software is
furnished to do so, subject to the following conditions:

The above copyright notice and this permission notice shall be included in all
copies or substantial portions of the Software.

THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
SOFTWARE.

```
