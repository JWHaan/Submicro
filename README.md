# Submicro

A Rust submission for the Builders Buildathon. Performance benchmarks and the experiment log are in `BENCH.md`.

## Credits

Some of the runtime tuning draws on public ideas from other entries:

- Purge-free allocator tuning (the `MIMALLOC_PURGE_DELAY=-1` setting in `run.sh`) follows the GLIBC_TUNABLES approach from arnabxero.
- Huge-page allocation (the `MIMALLOC_THP=1` setting in `run.sh`) follows the hugetlb approach from kaedeng.

These are musl and mimalloc ports of those ideas. See `BENCH.md` for the measured effect of each change.
