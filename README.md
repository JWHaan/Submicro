# Submicro

A Rust sessionisation pipeline for the Builders Buildathon Databricks Shopping Sessions track.

Result: #209 of 396 teams in the Shopping Sessions track.

## Problem

The track asks for a program that turns raw shopping event and click logs into per-user shopping sessions and campaign attribution. The input is roughly 20 million click events, some with long, opaque identifiers and some with malformed or out-of-order timestamps. The output is a set of Parquet tables, and the run is scored on wall-clock time inside a container with no network access. Correctness is checked against the official fixtures and a Python reference implementation (`ref.py`).

## Approach

The pipeline reads the event and click inputs through memory maps, parses and deduplicates them in parallel, joins clicks to events per person, sessionises each person's activity, and writes user-level and campaign-level Parquet outputs.

Main design decisions:

- Packed integer IDs. Short IDs are packed into 64-bit integers so that deduplication and joins use flat arrays and open-addressing hash tables instead of string keys.
- Hash-based sharding by high bits. Event and click rows are sharded by the high bits of their fx64 hash. An earlier version used the low bits, which left most slots unused and slowed probing. A sharding bug of this kind was found and fixed during the work.
- Long identifiers hashed and confirmed. IDs that do not fit the 60-bit packing are keyed by hash, and two rows are treated as equal only when their source bytes match, so a hash collision cannot merge two events.
- Dense per-person aggregation. Sessionisation uses per-person day cells and a campaign-by-day array instead of nested hash maps.
- Merge join for clicks. Events and clicks share the same person shards, so the click join is a per-shard merge rather than binary searches.
- Parallel Parquet output. Output is split across writers that run in parallel. Snappy compression is the default.
- Startup and allocator tuning. The runtime exports settings that turn off allocator purging and enable transparent huge pages (see Credits).

The full experiment log, including kept and reverted changes with their measured effects, is in `BENCH.md`.

## Benchmarks

Timings are for about 20 million events. The scorer runs on linux/amd64 with 8 vCPUs and 24 GB of memory. Local numbers were taken on an ARM Mac and are used only to rank builds. The authoritative numbers are the x86 A/B runs in CI and the track score.

| Milestone | Time | Notes |
| --- | ---: | --- |
| First submission (`62b394e`) | 16.74 s | Initial implementation |
| Performance pass (`1f6d0b4`) | 12.47 s | mimalloc, lock-free interner, flat scatter |
| Track score, post-revert lineage | 2.54 s | Previous track score was 2.77 s |
| Later practice run | about 1.9 s | Reported practice result, not verified against a commit in this repository |

Selected x86 A/B results from `BENCH.md` (20M events, 4 threads):

| Change | Base (median) | Head (median) | Outcome |
| --- | ---: | ---: | --- |
| Dense aggregation and group-sort output | 17.9 to 19.4 s | 5.10 to 5.36 s | Kept |
| Parallel Parquet writers | about 4.35 s | about 3.7 to 3.9 s | Kept |
| Merge-join sessionize | about 4.37 s | about 4.03 s | Kept |
| Packable-charset lookup table | about 3.62 s | about 3.38 s | Kept |
| Snappy compression | about 3.97 s | about 3.92 s | Kept |
| Zstd level 1 compression | about 3.47 s | about 3.61 s | Reverted (slower) |
| Balanced sessionize chunks | about 2.96 s | about 3.08 s | Reverted (slower) |
| In-container profile-guided optimisation | about 3.02 s | about 3.01 s | Reverted (no gain; build failed under emulation) |

## Reproduction

Build the container image from the repository root. The Dockerfile builds the Rust binary and the synthetic data generator:

```sh
docker build --platform linux/amd64 -t submicro .
```

Run the pipeline with `run.sh`, which sets the allocator environment variables described below:

```sh
./run.sh
```

Benchmark harness and A/B comparisons run through `bench.yml` in CI, which builds both the base and head images and compares their decoded outputs. Outputs must match the fixtures before a timing result is accepted.

## Credits

Some of the runtime tuning draws on public ideas from other entries:

- Purge-free allocator behaviour (`MIMALLOC_PURGE_DELAY=-1` in `run.sh`) is a musl and mimalloc port of the GLIBC_TUNABLES approach from arnabxero.
- Transparent huge pages (`MIMALLOC_THP=1` in `run.sh`) is a musl and mimalloc port of the hugetlb approach from kaedeng.

No code was copied from these entries. The measured effect of each change is recorded in `BENCH.md`.

## Licence

Submicro is released under the MIT licence (`LICENSE`).
