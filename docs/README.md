# `rusty_dedup` & `rusty_clean` Documentation Index

Welcome to the deep-dive engineering documentation for `rusty_dedup`, `rusty_clean`, and `scripts/rusty_dedup_metrics_harness.py`.

---

## Documentation Guides

1. **[01 — Multi-Threaded Architecture](01_multithreaded_architecture.md)**
   - Sequential platter discipline (`BTreeMap<(dev_id, inode)>`), lock-free read-only per-volume SQLite handles (`SQLITE_OPEN_READ_ONLY | SQLITE_OPEN_NO_MUTEX`), 3-tier self-healing cache lookups, 3-thread GPU/CPU `DecodePipeline` (`sync_channel(16)`), `pair-evaluator-pass1`/`pass2`, Opt-3 SQLite3 WAL `PRAGMA` tuning (`1 GiB` `mmap_size`, `128 MiB` cache, `PRAGMA optimize;`), and complete architecture + sequence diagrams.
2. **[02 — Duplicate Detection & Resolution Algorithm](02_duplicate_detection_algorithm.md)**
   - Exact-integer `72×72 → 9×8` perceptual `dHash`, CamelCase/tag normalization, 3-source progressive `creator_directory.json` + sequel protection, cost-escalating Pass 1 / Pass 2 funnel (pure-RAM Union-Find → Stage A `BLAKE3` → Stage B `5×5` sparse matrix → SQLite `pair_scores` recovery → Stage C `-t 60` early-exit → Stage D `1-fps` decode → Stage E `[-10s..+10s]` alignment), and `rusty_clean` 9.0-point `2:1` bitrate quality scoring + `deleted_files_table` cache synchronization.
3. **[03 — Metrics Collection, Python Harness & Complete Metrics Reference](03_metrics_and_observability.md)**
   - Zero-dependency 3-layer observability design (Layer 1 Rust lock-free 24-bucket histograms + USE/RED counters, Layer 2 OS-kernel thread/child syscalls, Layer 3 Host CPU/RAM/GPU syscalls), catalog of all 44 Prometheus metric families, Bottleneck Advisor heuristics, and Grafana PromQL recipes.
4. **[Multi-Domain Technical Glossary](glossary.md)**
   - Single-source-of-truth reference across `rusty_dedup`, `rusty_clean`, `rusty_scanner`, and `rusty_triage` covering NLP/Information Retrieval, Multimedia & Video Engineering, Algorithms & Storage Systems, Concurrency, and every SQLite WAL, Terminal APM, Prometheus, and Web UI summary field.
5. **[Release Notes (`v1.0.2`)](../release_1.0.2.md)**
   - Benchmark comparisons (`v1.0.1` vs `v1.0.2`), SQLite3 storage-engine optimizations (`Opt-1` through `Opt-4`), and unified YAML `states_dir` defaults.

---

## Repository Layout

```text
rusty_dedup/
├── Cargo.toml                         # Crate manifest (rusty_dedup & rusty_clean binaries)
├── dedup_config.yaml                  # Default states_dir, FFmpeg, 11-backend GPU hwaccel (72x72), & Prometheus config
├── decision_config.yaml               # Default states_dir & 9.0-point quality rubric (2.0x video_bitrate weight)
├── release_1.0.2.md                   # v1.0.2 optimization & benchmark release notes
├── src/
│   ├── main.rs                        # rusty_dedup CLI, 3-tier self-healing Pass 1a, CreatorDir, Pass 1c/Pass 2 funnel
│   ├── rusty_clean.rs                 # rusty_clean CLI, 9.0-point scorer, symlinks / --target consolidation, DB sync
│   ├── config.rs                      # Zero-dep YAML parser for dedup_config.yaml, tilde expansion, HW backend enum
│   ├── db.rs                          # Unified rusty_video_cache.db (WAL), Opt-3 PRAGMAs, deleted_files_table, LRU BLOBs
│   ├── ffmpeg.rs                      # --config-test verification, GPU/CPU FFmpeg arg builders, exact 8x9 -> 9x8 dHash
│   ├── pipeline.rs                    # 3-thread DecodePipeline (gpu-decode, cpu-decode, cpu-dhash) + sync_channel(16)
│   ├── telemetry.rs                   # Lock-free AtomicU64 USE+RED counters, 24-bucket histograms, Bottleneck Advisor
│   └── prometheus.rs                  # Built-in HTTP /metrics server, Pushgateway client, 500ms atomic JSON snapshots
├── scripts/
│   ├── build_binaries.sh              # Native + cargo-zigbuild cross-compiler for macOS/Linux/Windows -> dist/
│   └── rusty_dedup_metrics_harness.py # Zero-pip-dependency Layer 2 (OS threads) + Layer 3 (Host CPU/RAM/GPU) exporter
└── docs/
    ├── README.md                      # This documentation index & repository map
    ├── 01_multithreaded_architecture.md
    ├── 02_duplicate_detection_algorithm.md
    ├── 03_metrics_and_observability.md
    └── glossary.md
```

---

## Unified SQLite3 Schema (`<states_dir>/rusty_video_cache.db`)

| Table | Primary Key & Secondary Indexes | Purpose |
| :--- | :--- | :--- |
| `file_records` | PK: `file_key` (`path\|size\|mtime`)<br>Indexes: `idx_file_records_path`, `idx_file_records_inode` `(dev_id, inode, size_in_bytes, mtime_secs)`, `idx_file_records_blake3` `(size_in_bytes, blake3_sample_hash)` | Probed media attributes, bitrates, `192 KiB` `BLAKE3` sample hash, and compact little-endian `u64` BLOBs (`sparse_hashes`, `prefix_1fps_hashes`, `dense_1fps_hashes`). |
| `deleted_files_table` | PK: `file_key`<br>Index: `idx_deleted_files_path` `(path)` | Identical 25-column forensic archive populated automatically before `rusty_clean` or `--record-moves` deletes duplicate rows from `file_records`. |
| `pair_scores` | PK: `pair_key` (`min_key\|\|max_key`)<br>Indexes: `idx_pair_scores_file1` `(file1)`, `idx_pair_scores_file2` `(file2)` | Persists expensive Pass-1 / Stage-C / Stage-D/E pair verdicts (pure-RAM `15 ns` Stage-B rejections bypass SQLite completely). |
| `session_meta` | PK: `key` | Tracks last session ID, canonical input directories, and `last_updated_epoch_secs`. |
