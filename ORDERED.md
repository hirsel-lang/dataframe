# Streaming order and inner equijoin

Use `external_order` and `external_join` for batches that fit individually in memory.
Give the dataframe dependency `Dir` authority and pass a writable local scratch
directory. Each push borrows one frame and reads only its visible rows. Drop or
reuse that frame as soon as the push returns. Draining consumes the stream.

## Stable order

This example writes event IDs one at a time. The order keys can be omitted from
the projection. The visitor can wait, borrow its row for the call, or clone a
value to keep it.

```hirsel
let mut rows = result.unwrap(dataframe.external_order(
    scratch, 8388608, 1073741824, 16,
    [("region", false, NullsLast), ("time", true, NullsFirst)],
    ["id"],
))
for f in batches {
    result.unwrap(dataframe.push_order(mut rows, f))
}
let mut written = 0u64
let stats = result.unwrap(dataframe.drain_order(
    take rows, mut written,
    scoped fn(mut n: u64, row: List[parquet.Cell]) -> Result[(), String] waits {
        let Signed(id) = row[0] else {
            return Error("expected an event ID")
        }
        stdout.write(out, "\(id)\n") ?=> |_| "write failed"
        n += 1
        Ok(())
    },
))
```

As in `frame_sort`, key tuples give the name, descending flag and null position.
The first field is most significant. Descending order leaves the requested null
position intact. Text and binary fields compare by bytes, including embedded
zeros. Both float zeros compare equal and NaN follows infinity in ascending
order. Projecting a zero preserves its sign. Equal keys retain push order and
visible row order within each push, including across merge passes. An empty
key list preserves input order.

## Inner equijoin

```hirsel
let mut pairs = result.unwrap(dataframe.external_join(
    scratch, 8388608, 1073741824, 16, 1000000,
    [("shop", "id"), ("region", "region")],
    ["sale_id", "amount"], ["name"],
))
for f in sales {
    result.unwrap(dataframe.push_join(mut pairs, LeftInput, f))
}
for f in shops {
    result.unwrap(dataframe.push_join(mut pairs, RightInput, f))
}
let stats = result.unwrap(dataframe.drain_join(take pairs, mut state, visit_pair))
```

The two inputs may be interleaved. The callback receives the mutable state,
then the two projections as separate `List[parquet.Cell]` arguments. It returns
`Result[(), E]` and may wait. Each projection is positional. Names can repeat
and either projection can be empty. Include a key by naming it in the projection.

- Supply at least one key pair. A null in any key excludes the row. Float keys
  follow the same equality as the sort. Every duplicate on one side pairs with
  every duplicate on the other.
- Results arrive in **ascending key order**. Within each key, each left row
  visits all matching right rows in their insertion order. Left rows also keep
  insertion order. The resident `frame_join` instead preserves global left order.
- Key dtypes must agree exactly across sides. For example, an I32 key refuses an
  I64 key, even though `frame_join` accepts this pair. Convert explicitly before
  pushing. An empty side produces no output.

## Schema, refusals and memory

The first push on each input fixes the dtypes of its keys and projections,
even for an empty batch. Encodings, physical column positions and unreferenced
columns can change. A missing column or changed type returns `Input(...)`
before any row of that batch enters the stream. Correct the input and retry.
A failed spill or record admission returns `Spill(...)` and poisons the stream.

The three workspace arguments are sorter memory bytes, scratch file bytes and
merge fan-in. The [spill package](https://github.com/hirsel-lang/collections/tree/7bbcc72bd9813f2e272d3fa1f43c0859d1f2a162/spill)
owns the sort and equal-key replay. A packed key and its projections must fit
in one record. `RecordLimit(n)` reports the permitted byte count. The caller's
memory budget also covers the input batch, schema, one reusable record buffer,
one decoded row per side and any state the visitor keeps.

The join's extra `max_matches` argument caps the entire result. Before each key
the join checks its full product against the remaining allowance. A refusal
returns `Sort(MatchLimit(cap))` before the first pair for that key. Other drain
failures return `Sort(...)` or the visitor's `Visit(e)` and stop immediately.
Earlier writes and state changes remain visible. Successful drains report
the spill statistics. Join input counts exclude rows with null keys.

## Reproduce

```sh
hirsel test . --frozen --filter /ordered_ --grant Fs
hirsel build bench --release --frozen -o ordered-bench
./ordered-bench external-order hits/hits_0.parquet 3 1048576
./ordered-bench external-join hits/hits_0.parquet 3 1048576
```

The [benchmark](bench/ordered.hirsel) loads four columns and splits them into
65,536-row batches before timing. Each repetition measures construction, pushes,
drain and an order-sensitive checksum. Times are nanoseconds. Zero repetitions
runs once and prints just the result. Both workloads project EventTime and
ResolutionWidth from the [ClickBench partitioned input](https://github.com/ClickHouse/ClickBench/blob/6a24dbfc49a683e588ee3603e7fd02dc91509a69/lib/download-hits-parquet-partitioned)
([license](https://github.com/ClickHouse/ClickBench/blob/6a24dbfc49a683e588ee3603e7fd02dc91509a69/LICENSE)).
Use [DuckDB 2.0.1](https://github.com/duckdb/duckdb/tree/8d78114e90a53823803660bf821f6073ac87da8c)
([MIT](https://github.com/duckdb/duckdb/blob/8d78114e90a53823803660bf821f6073ac87da8c/LICENSE))
with `file_row_number=true` to reproduce the delivery positions.

| Workload | Relation | One-based output position |
| --- | --- | --- |
| `external-order` | Input rows | RegionID ASC, UserID DESC, file row number |
| `external-join` | Self-join on WatchID and UserID, time from left and width from right | WatchID, UserID, left file row number, right file row number |

The checksum sums `position * (EventTime * 65537 + ResolutionWidth)` modulo
2⁶⁴. The [laws](laws/ordered_laws.hirsel) compare actual rows and pairs, including
the [DuckDB join fixture](laws/fixtures/joins.txt), mixed encodings, descending
string prefixes, refused visitors, duplicate replay and bounded allocations.
