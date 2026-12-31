# Local changes to parquet 58.4.1

This package is modified by Contrast Flow. It is not an unmodified Apache
release. The original Apache LICENSE, NOTICE, source headers and crate archive
are retained.

- Original archive: https://static.crates.io/crates/parquet/parquet-58.4.1.crate
- Archive SHA-256: `b967e8aa77dbc32719087ff91f0f100948a0a7e4c88609bd91b0ccf47e594d7e`
- Upstream commit: `627f0c270195a5b5fea44387ad609d987ecc1683`
- Upstream tree: `parquet`

Parquet 58.4.1 requires `thrift ^0.23`, which Cargo resolves as `>=0.23.0, <0.24.0`.
That excludes thrift 0.24.0, the first release that fixes CVE-2026-58389
(unbounded allocation on the non-strict binary protocol message-name path).
The crate dependency is raised to `thrift 0.24` so the lockfile can select
0.24.0. No Parquet source files are changed. Remove this vendor copy when
Flow can move to a Parquet release that either depends on thrift 0.24 or
drops the thrift crate.

Changed files: `Cargo.toml`, `Cargo.toml.orig`.
