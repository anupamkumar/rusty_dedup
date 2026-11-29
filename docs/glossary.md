# Multi-Domain Technical Glossary (`rusty_dedup` • `rusty_clean` • `rusty_scanner` • `rusty_triage`)

This document serves as the **single source of truth** for the domain concepts, mathematical models, multimedia standards, linguistic heuristics, data structures, and systems-architecture patterns used across the entire video management suite:

- **`rusty_dedup`** — GPU-accelerated perceptual duplicate video detector (`9×8 dHash` + SQLite3 WAL cache)
- **`rusty_clean`** — Multi-criteria video quality scorer, duplicate resolver, and directory consolidator
- **`rusty_scanner`** — Two-channel + NLP library classifier, batch consolidation orchestrator, and HTTP audit server
- **`rusty_triage`** — Interactive terminal UI (`ratatui`) with smart suggestions and live alias learning
- **`rusty_dedup_metrics_harness.py`** — Zero-dependency 3-layer Prometheus/Grafana telemetry companion

---

## Table of Contents

1. [Suite Ecosystem & Domain Vocabulary](#1-suite-ecosystem--domain-vocabulary)
2. [Natural Language Processing (NLP), Information Retrieval & String Similarity](#2-natural-language-processing-nlp-information-retrieval--string-similarity)
3. [Multimedia, Video Engineering & Perceptual Hashing](#3-multimedia-video-engineering--perceptual-hashing)
4. [Algorithms, Data Structures & Storage Systems](#4-algorithms-data-structures--storage-systems)
5. [Software Architecture, Concurrency & Observability](#5-software-architecture-concurrency--observability)
6. [Tracked Metrics, Log Fields & Summary Dashboards Reference](#6-tracked-metrics-log-fields--summary-dashboards-reference)

```mermaid
flowchart LR
    subgraph NLP["NLP & Information Retrieval"]
        N1["Clause & CamelCase Tokenization"]
        N2["6-Class POS Salience Weighting"]
        N3["Jaro-Winkler + Levenshtein + Guards"]
        N4["Two-Channel Fusion & TF-IDF"]
    end

    subgraph Media["Multimedia & Signal Processing"]
        M1["FFprobe 4-Tier Bitrate Probing"]
        M2["GPU Decode + 72x72 HW Scaling"]
        M3["Exact Integer 9x8 dHash (64-bit)"]
        M4["Hamming POPCNT + Sliding Window"]
    end

    subgraph Storage["Algorithms & Storage"]
        S1["(dev_id, inode) Platter Sweep"]
        S2["6-Stage Cost-Escalating Funnel"]
        S3["SQLite3 WAL + 3-Tier Self-Healing"]
        S4["Union-Find + 9.0-Point Quality Rubric"]
    end

    subgraph Arch["Systems & Observability"]
        A1["Bounded sync_channel Backpressure"]
        A2["Crash-Safe Temp-Hold & Atomic Rename"]
        A3["Lock-Free 24-Bucket Histograms"]
        A4["3-Layer Prometheus + Live Web Hub"]
    end

    NLP --> Storage
    Media --> Storage
    Storage --> Arch
```

---

## 1. Suite Ecosystem & Domain Vocabulary

### Anchor (`Anchor Directory`)
A permanent, canonical destination folder in an organized video library (for example, `/Volumes/DriveA/Series/DragonBall_Z_h265` or `/Volumes/DriveB/Studios/StudioAlpha`). An anchor plays two roles simultaneously:
1. **Classification Target**: Incoming unsorted ("misc") videos whose folder hierarchy or filename matches the anchor's name or configured aliases gravitate toward it (`rusty_scanner` / `rusty_triage`).
2. **Deduplication Baseline**: Existing videos already stored inside `<anchor_root>` are compared visually against incoming files by `rusty_dedup` so redundant copies are caught before consolidation.

### `anchors.yaml` (`aliases` & Custom `destination`)
The YAML registry mapping absolute anchor paths to optional metadata:
- **`aliases`**: Alternate names, abbreviations, or transliterations that resolve to the anchor (e.g., `["DBZ", "Dragon Ball Z"]`). Each anchor's folder basename—both raw and stripped of technical tags like `_h265`—is indexed automatically.
- **`destination`**: An optional relative subfolder (e.g., `incoming/2026`) or external path where newly consolidated winners/moves are placed while still deduplicating against the full `<anchor_root>`.

### Consolidation Outcomes (`ANCHOR_UPGRADED`, `EXISTING_ANCHOR_KEPT`, `MISC_BATCH_DEDUPED`, `INTRA_ANCHOR_CLEANUP`)
Four mutually exclusive classifications recorded in `run_manifest.json` and the HTML audit dashboard whenever `rusty_clean` resolves a duplicate group:
- **`★ ANCHOR UPGRADED`**: An incoming miscellaneous video outscored the existing copy inside the anchor across the 8-metric quality rubric; the incoming copy replaced the older copy.
- **`✓ EXISTING ANCHOR KEPT`**: The copy already inside the anchor outscored the incoming duplicate; the inferior incoming copy was deleted.
- **`⇄ MISC BATCH DEDUPED`**: Two or more incoming miscellaneous files were duplicates of each other; the highest-scoring copy was kept and moved into the anchor.
- **`⚙ INTRA-ANCHOR CLEANUP`**: Pre-existing duplicate files already residing inside the anchor directory were consolidated down to the best copy.

### Creator Directory (`creator_directory.json`) & Progressive Alias Learning
A persistent cross-session JSON knowledge base inside `<states_dir>/creator_directory.json` (defaulting to `states_dir` in `dedup_config.yaml`) maintained by `rusty_dedup`. It discovers studio/creator/artist names from ancestor folder names and corpus TF-IDF frequencies (`>= 15%`), uses them in Pass 1 to reject false filename matches across *different* creators, and **automatically links aliases** in Pass 2 whenever two videos with different prefix clauses are proven visually identical (`>= 90%` 1-fps frame match).

### Miscellaneous ("Misc") Input & Unmatched List (`un.txt` / `misc_files.txt`)
"Misc" refers to unsorted directories or loose video files fed into `rusty_scanner`. Videos that fall below `min_effective_score` remain untouched on disk and are written to `un.txt` / `misc_files.txt` for interactive sorting in `rusty_triage`.

### Multi-Anchor Ranking (`PRIMARY_MOVE`, `SYMLINK`, `RANK_EXCEEDED_NO_OP`)
When a collaboration or crossover video matches multiple anchors (e.g., `"StudioAlpha & StudioBeta & StudioGamma - LiveSpecial.mp4"`), `rusty_scanner` ranks all matching anchors deterministically:
1. **Rank #1 (`PRIMARY_MOVE`)**: Runs visual deduplication against Rank #1's anchor and stores the physical winning file in Rank #1's destination.
2. **Ranks #2–#4 (`SYMLINK`)**: Creates collision-safe symbolic links inside secondary anchors pointing to Rank #1's surviving physical file (saving multi-gigabyte duplicate copies).
3. **Rank #5+ (`RANK_EXCEEDED_NO_OP`)**: Logged in dry-run CSV previews for transparency without cluttering disk with excessive links (controlled by `max_secondary_symlinks`).

**4-Way Deterministic Tie-Breaking**: Matches are ordered by (1) highest fused `confidence_score` (within `1e-6`), (2) earliest left-to-right `clause_position`, (3) longest matched alias alphanumeric length, and (4) declaration order in `anchors.yaml`.

### Temp-Hold Crash-Safe Parking (`.rusty_scanner_hold_*` & `hold_manifest.json`)
Because `rusty_clean -t <dest>` walks parent directories of duplicate members during Phase-2 consolidation, unrelated bystander videos sitting in the same incoming folder (or in `<anchor_root>` when a custom `destination` is configured) must be isolated. Before `rusty_clean` runs, `TempHoldSession` atomically renames bystander videos into a sibling same-volume `.rusty_scanner_hold_<pid>_<seq>_<hash>` directory outside all scanned roots, `fsync`s `hold_manifest.json`, and restores every file immediately afterward (including via `Drop` unwind or next-run dead-PID startup recovery).

### Unified Video Cache (`rusty_video_cache.db`) & `deleted_files_table`
The shared SQLite3 WAL database in `<states_dir>/rusty_video_cache.db` (configured via `states_dir` in `dedup_config.yaml` / `decision_config.yaml`, overridden by `--states-dir`) storing probed video attributes, `192 KiB` `BLAKE3` sample hashes, sparse/prefix/dense `dHash` `BLOB`s, and Stage-C/D/E evaluated `pair_scores` (indexed on `pair_key`, `file1`, and `file2`) across all runs and anchors. Whenever `rusty_clean` or `rusty_dedup --record-moves` deletes an inferior duplicate, its complete 25-column record (including all `dHash` `BLOB`s) is first archived into **`deleted_files_table`** (which shares the exact schema of `file_records`) before sub-millisecond indexed removal from `file_records` and `pair_scores`.

---

## 2. Natural Language Processing (NLP), Information Retrieval & String Similarity

### CamelCase & PascalCase Tokenization
**Domain Concept**: Splitting concatenated identifiers where word boundaries are indicated by letter-case transitions rather than whitespace or punctuation.  
**How We Use It**: `normalize_text_camel_aware` detects both `lower -> Upper` transitions (`studioAlpha` $\rightarrow$ `studio alpha`) and `UPPER -> Upper + lower` transitions (`HTMLParser` $\rightarrow$ `html parser`, `TVShow` $\rightarrow$ `tv show`) before lowercasing and stripping non-alphanumeric punctuation, allowing `StudioAlpha_LiveClip.mp4` to match `Studio Alpha`.

### Clause Segmentation (Structural vs. Collaboration Delimiters)
**Domain Concept**: Partitioning semi-structured media titles into ordered semantic phrases prior to token matching.  
**How We Use It**: `extract_clauses_with_nlp` (`rusty_scanner`) and `split_into_clauses` (`rusty_dedup`) split titles first on structural delimiters (` - `, `_-_`, `--`, `[...]`, `(...)`—while preserving hyphenated sequel markers like `Part-2` or `Ep-04`) and then on collaboration delimiters (`&`, `+`, `,`, `feat.`, `ft.`, `vs.`), recording each clause's left-to-right `position` for primary vs. co-star ranking.

### Compact Affix & Spaceless Collapse (+ Letter-Spaced Acronym Guard)
**Domain Concept**: Joining tokens without spaces (`"Dragon Ball"` $\rightarrow$ `"dragonball"`) to catch compound spellings and prefix/suffix affixes (`DragonBallEpisode01`).  
**How We Use It**: Tier-1 compact clause checks and Tier-3 `COMPACT_AFFIX` match spaceless stems when alphanumeric length $\ge$ `compact_min_chars` (`5`). Crucially, `CompiledAlias` sets `allow_compact_collapse = false` whenever an anchor consists entirely of single-character tokens (e.g., stylized `S T A R_h265`), ensuring `S.T.A.R.` matches `[S.T.A.R.]` without collapsing into the ordinary English noun `"star"`.

### Jaro-Winkler Similarity
**Domain Concept**: A string metric measuring character transpositions and matching characters within a bounded window, adding a prefix bonus (`Winkler` boost) when strings share leading characters. Produces values in $[0.0, 1.0]$.  
**How We Use It**: Combined with normalized Levenshtein similarity in `rusty_scanner` Tier-4 `FUZZY_CLAUSE` matching and `rusty_dedup` subject-title comparison (`strsim::jaro_winkler`) to catch human typos (`"Professor Allexander"` $\leftrightarrow$ `"Professor Alexander"`) while favoring matching word starts.

### Levenshtein Edit Distance (Normalized)
**Domain Concept**: The minimum number of single-character insertions, deletions, or substitutions required to transform string $A$ into string $B$, normalized by $1 - \frac{d(A, B)}{\max(|A|, |B|)} \in [0.0, 1.0]$.  
**How We Use It**: Used alongside Jaro-Winkler in `rusty_scanner` (`fuzzy_min_similarity: 0.88`) and `rusty_triage`'s `SuggestionEngine` (`>= 0.84` on core tokens, `>= 0.58–0.65` on relaxed triage suggestions) so single-character transpositions cannot over-score when string lengths diverge.

### Multi-Word Initialism / Acronym Expansion
**Domain Concept**: Deriving abbreviated initialisms from multi-token proper names, both inclusive of and excluding closed-class function words (`"The English Mansion"` $\rightarrow$ `TEM`; `"House of Cards"` $\rightarrow$ `HOC` and `HC`).  
**How We Use It**: `SuggestionEngine` in `rusty_triage` precomputes both all-word and content-word initialisms for every anchor so cryptic scene codes like `0101_TEM-Episode1.mp4` surface the right anchor under `[1]`–`[5]` Smart Suggestions.

### Noise-Token / Technical-Tag Normalization
**Domain Concept**: Domain-specific stopword removal targeting encoding, resolution, frame-rate, and rip-source metadata tokens that carry zero semantic identity about the creator or series.  
**How We Use It**: Strips tokens such as `2160p`, `1080p`, `720p`, `4k`, `h265`, `x265`, `hevc`, `h264`, `x264`, `av1`, `aac`, `opus`, `webrip`, `bluray`, `60fps` during normalization while keeping an unstripped fallback variant so an anchor literally named after a codec/format still matches cleanly.

### Part-of-Speech (POS) Tagging & Salience Weighting
**Domain Concept**: Assigning lexical categories (Proper Noun, Common Noun, Verb, Adjective, Honorific, Function Word) to tokens so open-class identity-bearing words dominate over closed-class or descriptive modifiers.  
**How We Use It**: `NlpAnalyzer` (`rusty_scanner/src/nlp.rs`) combines lexicon lookup, morphological suffix heuristics (`-ing`, `-ed`, `-tion`, `-ness`, `-ous`, `-ful`), capitalization cues, and anchor-vocabulary priors to tag every token and assign configurable salience weights:

| POS Category | Default Weight | Examples | Purpose in Matching |
| :--- | :---: | :--- | :--- |
| **`ProperNoun`** | `1.00` | `Kendra`, `StudioAlpha`, `Goku` | Full weight — primary creator, studio, or character identity |
| **`Noun`** | `0.85` | `Mansion`, `Concert`, `Academy` | High weight — concrete topical/series nouns |
| **`Verb`** | `0.50` | `Running`, `Singing`, `Playing` | Discounted — action descriptions rarely identify an archive folder |
| **`Adjective`** | `0.45` | `Candid`, `Live`, `New`, `Vintage` | Discounted — prevents `"Candid Interview"` from false-matching `candid_h265` |
| **`Honorific`** | `0.35` | `Doctor`, `Lady`, `Miss`, `Queen` | Heavily discounted — prevents `"Doctor Grant"` from fuzzy-matching `"Doctor Green"` |
| **`FunctionWord`** | `0.15` | `the`, `of`, `and`, `in`, `with` | Minimal weight — grammatical glue tokens |

The effective match score scales raw string similarity by POS salience controlled by `nlp_influence` (`0.35` default) and rejects candidates below `min_effective_score` (`0.84`).

### Possessive & Date/Pack-Code Normalization
**Domain Concept**: Stripping leading release-date stamps, numeric scene/pack prefixes (`2026-04-10 - `, `1704_`, `0101-1-`), and trailing English possessive `-s` inflections (`Grants` $\rightarrow$ `grant` without mangling `-ss` names like `Ross`).  
**How We Use It**: `strip_leading_date_or_pack_code` and `strip_possessive` in `rusty_triage` expose clean creator stems for `[1]`–`[5]` suggestions and pre-fill the `a` (Add Alias) and `n` (New Anchor) modals automatically.

### Sequel & Episode Number Guard
**Domain Concept**: Numeric entity extraction and compatibility checking across sequel/installment markers (`2`, `02`, `ep2`, `episode 2`, `part 2`, `pt2`, `vol 2`, `scene 2`).  
**How We Use It**: Enforced in **both** `rusty_scanner` (`sequel_numbers_compatible`) and `rusty_dedup` (`extract_sequel_markers`):
- In `rusty_scanner`, `"Episode 2"` is hard-blocked from fuzzy-matching `"Episode 1"`.
- In `rusty_dedup` Pass 1, two videos with conflicting sequel markers (`Part 1` vs `Part 2`) are downgraded out of `Strong` into `PotentiallyDistinct` so similar title strings + runtimes never bypass visual verification.

### Short-Acronym Word-Boundary Guard
**Domain Concept**: Requiring strict token or delimiter boundaries for short abbreviations ($\le 3$–$4$ characters) where character-level substring collisions are statistically rampant.  
**How We Use It**: A 2-letter alias like `SX` matches `[SX] Clip.mp4` or `SX - Clip.mp4` (`EXACT_CLAUSE` / `WHOLE_TOKEN_PHRASE`) but is strictly forbidden from matching inside `sxsw_festival.mp4` or fuzzy-matching unrelated 2-letter codes.

### TF-IDF / Corpus Document-Frequency Creator Discovery
**Domain Concept**: Inspired by Term Frequency–Inverse Document Frequency in Information Retrieval, measuring what fraction of documents (filenames) in a scanned batch share a repeating prefix, suffix, or token $n$-gram.  
**How We Use It**: `discover_corpus_creators_tfidf` in `rusty_dedup` scans all discovered video stems in Pass 1; any valid creator $n$-gram appearing in $\ge 15\%$ of the corpus (`--tfidf-creator-threshold 0.15`, filtered against media stopwords and keyboard-mash heuristics) is automatically registered in `creator_directory.json`.

### Two-Channel Non-Short-Circuiting Evidence Fusion & Corroboration Boost
**Domain Concept**: Multi-modal classifier fusion where independent evidence streams are always evaluated in full rather than short-circuiting on the first hit, rewarding cross-channel agreement.  
**How We Use It**: For every candidate video and every anchor, `AnchorMatcher` evaluates both the **Enclosing Directory Channel** ($S_{\text{dir}}$, weighted by `dir_weight = 0.97`) and the **Filename/Title NLP Channel** ($S_{\text{title}}$, weighted by `title_weight = 0.95`). When both channels independently match the same anchor (`MatchTier::DirAndTitle`), a `corroboration_boost` ($b_{\text{corr}} = 0.08$) elevates confidence:

$$\text{Score}_{\text{fused}} = \min\!\Big(1.0,\ \max(w_{\text{dir}} S_{\text{dir}},\ w_{\text{title}} S_{\text{title}}) + b_{\text{corr}} \min(S_{\text{dir}}, S_{\text{title}})\Big)$$

Non-short-circuiting also ensures that a video inside `StudioAlpha_Pack/StudioBeta_GuestClip.mp4` discovers **both** `StudioAlpha` (Rank #1 `PRIMARY_MOVE`) and `StudioBeta` (Rank #2 `SYMLINK`).

---

## 3. Multimedia, Video Engineering & Perceptual Hashing

### Bitrate (`video_bitrate_bps`, `audio_bitrate_bps`) & 4-Tier Container Fallback
**Domain Concept**: The number of bits encoded per second of media (`bps`). Video bitrate directly governs visual detail retention for a given codec and resolution, but different container muxers store (or omit) per-stream bitrate headers differently.  
**How We Use It**:
- **`rusty_dedup` 4-Tier Extraction (`parse_ffprobe_json`)**: Extracts stream bitrates in a single `ffprobe` pass across all containers:
  1. **`stream`**: Explicit `stream.bit_rate` (standard in MP4/MOV).
  2. **`tag_bps`**: Matroska/WebM `stream.tags.BPS` / `BPS-eng` metadata tags (since MKV elementary streams omit `stream.bit_rate`).
  3. **`container_fallback`**: `format.bit_rate - audio_bitrate_bps` when only container-level bitrate is recorded.
  4. **`size_fallback`**: $\lfloor \frac{\text{size\_in\_bytes} \times 8}{\text{duration\_secs}} \rfloor - \text{audio\_bitrate\_bps}$ when all header bitrates are absent.
- **`rusty_clean` 2:1 Quality Weighting**: Weights normalized `video_bitrate` at **`2.0×`** versus `audio_bitrate` at **`1.0×`**, ensuring crisp high-bitrate video masters beat bloated-audio/starved-video encodes.

### Codec vs. Container Format (& `attached_pic` Filtering)
**Domain Concept**:
- A **container** (`.mp4`, `.mkv`, `.mov`, `.avi`, `.wmv`, `.webm`) is the outer file wrapper multiplexing streams, timestamps, and tags.
- A **codec** (`AV1`, `H.265/HEVC`, `VP9`, `H.264/AVC`, `MPEG-4`, `WMV`, `AAC`, `Opus`, `FLAC`, `MP3`) is the mathematical compression standard encoding the video or audio bitstream inside the container.  
**How We Use It**: `rusty_dedup` normalizes FFmpeg codec names (`hevc` $\rightarrow$ `H265`, `h264` $\rightarrow$ `H264`) and skips embedded cover-art thumbnails (`disposition.attached_pic == 1`, e.g., MJPEG/PNG poster frames in MP4/MKV) so resolution and codec always reflect the true motion-video track. `rusty_clean` scores codecs via `decision_config.yaml` (e.g., preferring modern higher-efficiency `AV1`/`H265` over legacy `WMV`/`MPEG4` at equal or smaller file sizes).

### Difference Hash (`dHash` — 64-bit `9×8` Horizontal Luminance Gradient)
**Domain Concept**: A locality-sensitive **perceptual hash** that fingerprints visual structure rather than raw file bytes. A video frame is converted to grayscale and downscaled to `9` columns $\times$ `8` rows (`72` pixels). Across each of the `8` rows, adjacent horizontal pixel pairs $(x, x+1)$ for $x \in \{0..7\}$ are compared:

$$\text{bit}_{8y + x} = \begin{cases} 1 & \text{if } P(x, y) < P(x+1, y) \\ 0 & \text{otherwise} \end{cases}$$

This yields $8 \times 8 = 64$ gradient bits packed into a single `u64`.  
**How We Use It**: Because relative left-to-right brightness gradients remain stable across re-encoding (`H.264` $\rightarrow$ `H.265` $\rightarrow$ `AV1`), resolution scaling (`4K` vs `720p`), bitrate changes, and minor color/gamma shifts, `compute_dhash_from_9x8` turns every second of video into an **8-byte** `u64` fingerprint.

### Exact Integer Box-Filter Downscaling (`72×72` $\rightarrow$ `9×8`)
**Domain Concept**: Area-averaging (box filtering) integrates all source pixels falling inside each target cell, preventing aliasing artifacts that point-sampling (`nearest-neighbor`) would introduce.  
**How We Use It**: `dedup_config.yaml` sets the default GPU/CPU decode output size to **`72×72`** (`5,184` bytes/frame—**400×–600× smaller** than transferring a `1920×1080` RGB/YUV frame across PCIe/pipes). Why `72×72` specifically? Because $72 = 9 \times 8$:
- Every target cell in the `9×8` dHash grid maps to an **exact `8×9` integer block** (`72` source luma pixels) with **zero floating-point math and zero fractional boundary interpolation** (`downscale_luma_frame_to_9x8`).
- `72` is even and widely accepted by hardware video scalers (with `144×144` recommended if a strict GPU driver requires 16-pixel macroblock alignment).

### FFmpeg & FFprobe Stream Demuxing (`-an -sn -dn`)
**Domain Concept**: Separating container demuxing (`ffprobe` reading stream headers/packet tables in milliseconds) from full frame decoding (`ffmpeg` reconstructing raw pixel planes).  
**How We Use It**: Pass 1a uses `ffprobe -v quiet -print_format json -show_format -show_streams` for fast header-only metadata extraction. When decoding video frames in Pass 1b/Pass 2, `rusty_dedup` passes `-an -sn -dn` to strip audio, subtitle, and data streams at the demuxer level before decoding, outputting raw 8-bit grayscale (`-f rawvideo -pix_fmt gray`) directly to stdout pipes.

### Frame-Rate Sampling Tiers (`Sparse5`, `Prefix1Fps`, `Dense1Fps`)
**Domain Concept**: Progressive multi-resolution temporal sampling—probing a handful of keyframes first, then a short prefix window, and finally a 1-frame-per-second dense timeline only when earlier gates match.  
**How We Use It**: `DecodeKind` defines three extraction modes:
1. **`Sparse5`**: Seeks (`-ss` before `-i` for fast container keyframe seek) to **10%, 30%, 50%, 70%, and 90%** of video duration (`5` frames total).
2. **`Prefix1Fps` (`-t 60`)**: Decodes only the **first 60 seconds** at `fps=1` for videos longer than `90s` (Stage C Early-Exit). If `< 50%` of the first minute aligns, the remaining multi-minute decode is aborted!
3. **`Dense1Fps`**: Decodes the full video at `fps=1` (`1` `u64` per second, e.g., `600` `u64`s = `4.8 KB` for a 10-minute video).

### GPU Hardware Acceleration (`hwaccel`) & `--config-test` Fast-Fail Verification
**Domain Concept**: Offloading compressed bitstream decoding (ASIC blocks like Apple Media Engine, NVIDIA NVDEC, Intel QuickSync, AMD VCN) and frame scaling off general-purpose CPU cores onto dedicated GPU silicon.  
**How We Use It**: `rusty_dedup` supports **11 hardware backends** in priority order (`videotoolbox`, `cuda`, `d3d12va`, `d3d11va`, `qsv`, `vaapi`, `dxva2`, `vulkan`, `v4l2m2m`, `rkmpp`, `mediacodec`) paired with native GPU scalers (`scale_vt`, NVDEC `-resize` / `scale_cuda`, `scale_qsv`, `scale_vaapi`, `scale_vulkan`, `scale_rkrga`) before `hwdownload`. On startup, `run_config_test` decodes an embedded 2-frame H.264 MP4 (`CONFIG_TEST_H264_MP4`) end-to-end and **fast-fails loudly** if GPU acceleration is enabled in `dedup_config.yaml` yet no hardware decoder works—never silently degrading a 50 TB scan onto slow CPU decoding. Legacy CPU-only codecs (`WMV1/2/3`, `FLV1`) and `AV1` software fallback (`libdav1d` SIMD) route cleanly to the dedicated CPU decode worker.

### Hamming Distance (`POPCNT` Bitwise XOR)
**Domain Concept**: The count of bit positions at which two equal-length binary words differ: $d_H(a, b) = \text{popcount}(a \oplus b)$.  
**How We Use It**: Comparing two 64-bit `dHash` frames executes in **two CPU instructions** (`XOR` + hardware `POPCNT` via `(h1 ^ h2).count_ones()`). With `--max-hamming-distance 6` (default), two frames match when at least $58 / 64 = \mathbf{90.6\%}$ of their horizontal luminance gradients agree, allowing millions of frame comparisons per millisecond.

### Luma Plane (`Y` in `Y'CbCr` / `gray` 8-bit)
**Domain Concept**: Digital video codecs (`H.264`, `HEVC`, `AV1`, `VP9`) store brightness (**Luma**, $Y'$) separately from color difference channels (**Chroma**, $C_b, C_r$, typically subsampled `4:2:0`). Human vision and structural edges are overwhelmingly carried by the $Y'$ plane.  
**How We Use It**: FFmpeg outputs 8-bit `gray` (`Y` luma bytes, 1 byte/pixel), avoiding pointless `YUV -> RGB -> Grayscale` color-matrix conversions and cutting memory bandwidth by $3\times$ vs. RGB24.

### Sliding-Window Temporal Alignment (`[-10s .. +10s]`)
**Domain Concept**: Cross-correlating two discrete time series across integer time shifts $\Delta t \in [-S, +S]$ to find maximum overlap despite leading/trailing trims or studio intro bumpers.  
**How We Use It**: `compare_dense_1fps_hashes` shifts sequence $B$ relative to $A$ across every offset $\Delta t \in [-10\text{s}, +10\text{s}]$, computing matched frames divided by overlapping runtime (`compared_runtime_secs`). If the best offset achieves $\ge \mathbf{90\%}$ (`--min-confidence 0.90`), the pair is confirmed as a visual duplicate even if one copy has a 7-second intro trimmed off.

---

## 4. Algorithms, Data Structures & Storage Systems

### 3-Tier Self-Healing Cache Lookup
**Domain Concept**: Multi-key content-addressed & filesystem-identity cache resolution so moving or renaming gigabytes of media never invalidates expensive precomputed hashes.  
**How We Use It**: During Pass 1a (`rusty_dedup`), every file checks `rusty_video_cache.db` across three tiers before spawning `ffprobe` or `ffmpeg`:
1. **Tier 1 — Exact `file_key` (`path|size|mtime`)**: Sub-50µs primary-key hit when a file has not moved.
2. **Tier 2 — Same-Volume Inode Identity (`(dev_id, inode, size_in_bytes, mtime_secs)`)**: Instant `0`-byte-read cache hit when a file was renamed or moved on the same filesystem (`fs::rename` preserves `dev_id` + `inode`), automatically relocating the cached record and `BLOB`s in SQLite.
3. **Tier 3 — Cross-Volume Content Fingerprint (`(size_in_bytes, blake3_sample_hash)`)**: Reads only `192 KiB` (`3 × 64 KiB`) when a file moved across different drives (where `dev_id` and `inode` change), copying metadata + all `sparse`/`prefix`/`dense` `dHash` `BLOB`s to the new path inside SQLite with **zero `ffprobe` or `ffmpeg` decoding**.

Additionally, `rusty_scanner` (`rusty_dedup --record-moves`) and `rusty_clean` (`--states-dir`) proactively relocate moved paths in `rusty_video_cache.db` immediately after moving files (preserving `mtime` across volumes) so subsequent runs hit **Tier 1** directly.

### `ARG_MAX` & File-Backed Batching (`--inputs-from`)
**Domain Concept**: Operating systems enforce a hard kernel ceiling (`ARG_MAX` in `execve`, `262,144` bytes on macOS, `32,767` chars on Windows `CreateProcess`) on total command-line argument + environment bytes; exceeding it fails with `E2BIG`.  
**How We Use It**: Large creator packs can match `2,500–50,000+` video paths (`300 KB–6 MB` of path strings). Rather than splitting an anchor into multiple sub-batches (which would re-walk the anchor folder multiple times and fragment sequence numbering), `rusty_scanner` writes `<anchor_root>` + all matched file paths into a UTF-8 newline-delimited list file and invokes `rusty_dedup --inputs-from <LIST_FILE>` in **one unified pass**.

### Atomic File Replacement (`write_temp` + `fsync` + `rename`)
**Domain Concept**: POSIX `rename(2)` within the same directory is atomic with respect to crashes and concurrent readers: observers see either the complete old file or the complete new file, never a half-written JSON/HTML/YAML file.  
**How We Use It**: Used everywhere persistent state or live-polled files are written—`run_manifest.json`, `execution_report.html`, `latest_report.html`, `creator_directory.json`, live 500ms telemetry snapshots, and Prometheus `.prom` textfiles—writing to `.<name>.tmp_<pid>`, calling `File::sync_all()`, and atomically renaming into place.

### `BLAKE3` Cryptographic Partial-File Sampling (`3 × 64 KiB = 192 KiB`)
**Domain Concept**: `BLAKE3` is a SIMD/Merkle-tree cryptographic hash function capable of multi-GB/s throughput. Hashing three `64 KiB` slices at the **beginning (`0`)**, **midpoint (`size / 2`)**, and **end (`size - 64 KiB`)** fingerprints a multi-gigabyte video in `< 1 ms` without reading the entire file off spinning platters.  
**How We Use It**: `compute_blake3_sample` powers both **Stage A exact byte-identical duplicate confirmation** (when two files share identical `size_in_bytes` + `blake3_sample_hash`, skipping video decode completely) and **Tier-3 cross-volume cache self-healing**.

### Cost-Escalating Funnel Architecture (6-Stage Filter Cascade)
**Domain Concept**: Ordering candidate pair filters strictly by ascending I/O and compute cost ($\mu\text{s} \rightarrow \text{ms} \rightarrow \text{seconds}$) so $> 95\%$ of non-duplicate pairs are eliminated before touching expensive full-video decoding.  
**How We Use It**:
1. **Runtime Window (`±10s` or `±10%`)**: $O(N \log N + K)$ RAM check ($\sim\text{ns}$).
2. **Pass 1 Metadata + Creator/Sequel Categorization + Strong Keyframe Fast-Path**: Confirms obvious duplicates and rejects conflicting-creator mismatches using 5 sparse keyframes.
3. **SQLite `pair_scores` Recovery & Union-Find Transitive Skip**: Skips already-evaluated or already-clustered pairs in $\mu\text{s}$.
4. **Stage A — Exact Size + `192 KiB` `BLAKE3`**: Confirms byte-identical copies without FFmpeg.
5. **Stage B — `5×5` Sparse Keyframe Gate**: Rejects visually unrelated videos if no keyframe pair is within Hamming distance $\le 6$.
6. **Stage C (`-t 60` Early-Exit) $\rightarrow$ Stage D/E (Full `1-fps` Sliding-Window Alignment)**: Decodes only the first 60s for long videos (`> 90s`), proceeding to full 1-fps decode and `[-10s..+10s]` alignment only when the first minute matches $\ge 50\%$.

### Inode & Device ID (`(dev_id, inode)`) Monotonic Platter Sweep
**Domain Concept**: On Unix/POSIX filesystems (`st_dev`, `st_ino`) and Windows file indices, files with ascending inode numbers generally reside in rough allocation/locality order on disk, whereas alphabetical directory traversal causes severe actuator head thrashing (`~10–15 ms` per random seek) on spinning mechanical HDDs.  
**How We Use It**: `rusty_dedup` deduplicates overlapping mounts/hardlinks via `HashSet<(dev_id, inode)>`, partitions files into a `BTreeMap<dev_id, Vec<...>>` per physical drive, and sorts each drive's queue by `(dev_id, inode, path)`—probing sequentially (`--hdd-concurrency 1` default) on both Pass 1a (`ffprobe`) and Pass 1b (sparse keyframes).

### LRU Cache (`BoundedHashCache`) + SQLite `BLOB` Spill
**Domain Concept**: A Least-Recently-Used bounded associative cache evicts the oldest entry once capacity is reached, bounding heap memory while exploiting temporal locality across sliding-window pair evaluations.  
**How We Use It**: `VideoRecord` strips `prefix_1fps_hashes` and `dense_1fps_hashes` from RAM after probing (`strip_heavy_hashes`), storing them on disk as compact little-endian `8-byte/u64` binary `BLOB`s (`encode_u64_blob`). During Pass 2, `BoundedHashCache` keeps at most `2,000` active 1-fps vectors in RAM (`~50–100 MB` ceiling even on `300,000` videos), transparently reloading evicted `BLOB`s from SQLite on demand.

### Normalized Multi-Criteria Rank Scoring (`rusty_clean` `9.0`-Point Rubric)
**Domain Concept**: Multi-attribute decision analysis (MADA) combining ordinal rank normalization across continuous metrics with domain utility lookup tables across categorical metrics.  
**How We Use It**: Within an $N$-file duplicate group, `rusty_clean` assigns rank points $1..N$ (with ties sharing the top rank of their tie group, normalized to $pts / N \in (0, 1]$) across 6 numeric attributes plus normalized lookup scores in $[0, 1]$ for video and audio codecs (`decision_config.yaml`), totaling **`9.0000` maximum points**:
- `size_in_bytes` (`lower_is_better`, `1.0×`) • `runtime_in_seconds` (`higher_is_better`, `1.0×`) • `video_height` (`1.0×`) • `video_width` (`1.0×`)
- `video_bitrate` (`higher_is_better`, **`2.0×`**) • `audio_bitrate` (`higher_is_better`, **`1.0×`**)
- `video_codec` (`max_score` lookup, `1.0×`) • `audio_codec` (`max_score` lookup, `1.0×`)
- **Tie-breaker**: Shortest file path length, then lexicographical path order.

### Sliding-Window Runtime Bucketing ($O(N \log N + K)$)
**Domain Concept**: Brute-force all-pairs comparison over $N = 300,000$ videos requires $\frac{N(N-1)}{2} \approx \mathbf{4.5 \times 10^{10}}$ pair checks. Sorting by runtime first reduces candidate generation to $O(N \log N + K)$, where $K$ is only the pairs within the tolerance window.  
**How We Use It**: Both `mark_videos_needing_sparse_keyframes` and `run_pass1_pair_evaluator` sort records ascending by `runtime_exact_secs` and advance the inner loop only while `is_within_runtime_window` holds ($\Delta t \le \max(10\text{s},\ 0.10 \times \max(t_1, t_2))$), breaking immediately once `v2.runtime` exceeds the upper bound. Videos with zero runtime neighbors skip Pass 1b keyframe extraction altogether.

### SQLite3 Write-Ahead Logging (`WAL`) & Batched Async Commits
**Domain Concept**: In SQLite `PRAGMA journal_mode = WAL`, mutations append sequentially to a `-wal` file without locking out concurrent read transactions, and periodic checkpoints fold committed frames back into the main `.db` file.  
**How We Use It**: Per-volume `ffprobe` reader handles open lock-free `SQLITE_OPEN_READ_ONLY | SQLITE_OPEN_NO_MUTEX` handles (`128 MiB` lazy page cache, `1 GiB` shared `mmap_size`, `temp_store = MEMORY`, `query_only = ON`) in Pass 1a while a single dedicated `AsyncDbWriter` (`sqlite-wal-writer`, configured with `synchronous = NORMAL`, `128 MiB` cache, `1 GiB` `mmap_size`, `wal_autocheckpoint = 4000` [`16 MiB`], and `journal_size_limit = 64 MiB`) drains an `mpsc` channel and commits up to `500` operations (or every `2,000 ms`) inside one atomic SQLite transaction (`< 2 ms`/batch), executing `PRAGMA optimize;` + `PRAGMA wal_checkpoint(TRUNCATE);` on clean shutdown. In Pass 2, `15 ns` in-RAM Stage-B (`5×5` sparse dHash) rejections bypass SQLite completely so `pair_scores` (indexed on `pair_key`, `file1`, and `file2`) remains compact and stores only expensive Stage-C/D/E `1-fps` evaluations.

### Symbolic Links (Softlinks) vs. Cross-Volume Streaming Moves
**Domain Concept**:
- **Symbolic Link (`symlink`)**: A lightweight directory entry pointing to a target path (`0` media bytes duplicated; works across separate mount points/volumes unlike hardlinks).
- **Same-Volume Move (`rename`)** vs. **Cross-Volume Move (`EXDEV`)**: `rename(2)` updates directory metadata instantaneously on one filesystem, whereas moving across separate disks returns `EXDEV` and requires streaming bytes + durability barrier + unlink.  
**How We Use It**: Both `rusty_scanner` (`move_file_never_copy`) and `rusty_clean` (`move_file_with_progress`) attempt `fs::rename` first; on `EXDEV`, they stream in `4 MiB` chunks, preserve the source file's modification timestamp (`set_modified`) so SQLite cache keys stay consistent, call `File::sync_all()`, and delete the source—rolling back the partial destination copy if unlinking the source fails so the **move-never-copy** invariant is never violated. Before creating secondary Rank #2–#4 symlinks, `dir_already_references_inode` checks `fs::metadata` (following symlinks) to avoid duplicate links to the same winning inode.

### Union-Find (Disjoint-Set Data Structure)
**Domain Concept**: A forest-backed partition structure supporting near-constant $O(\alpha(N))$ amortized `find` (with path compression) and `union` (by rank) to maintain connected equivalence components.  
**How We Use It**: `UnionFind` tracks confirmed duplicate clusters across Pass 1 and Pass 2. Before decoding a candidate pair `(i, j)` in Pass 2, `rusty_dedup` checks `if uf.find(i) == uf.find(j)`: if `i` and `j` are already connected transitively (`A == B` and `B == C`), decoding `(A, C)` is skipped completely (`pass2_transitive_skip`), and final duplicate groups are emitted directly from connected components.

---

## 5. Software Architecture, Concurrency & Observability

### Bounded-Channel Producer–Consumer Pipeline & Backpressure (`sync_channel(16)`)
**Domain Concept**: Connecting asynchronous worker threads via fixed-capacity rendezvous/bounded queues (`std::sync::mpsc::sync_channel`). When a downstream stage is slower than an upstream producer, `send()` blocks naturally (**backpressure**), preventing unbounded queue growth and out-of-memory crashes.  
**How We Use It**: `DecodePipeline` runs three dedicated threads—`gpu-decode-worker`, `cpu-decode-worker`, and `cpu-dhash-worker`—connected via `sync_channel(16)` (`FRAME_CHANNEL_CAPACITY = 16`), while Pass 2 dispatches hash pairs over another bounded `sync_channel(16)` to `pair-evaluator-pass2`. Even across 300,000 videos, at most 16 decoded raw luma frame batches exist in flight at any instant.

### Fast-Fail vs. Per-File Codec Fallback
**Domain Concept**: Separating **systemic environment failures** (broken GPU drivers, missing `libcuda`/`libvulkan`, bad `hw_scale` surface dimensions) from **data-specific unsupported inputs** (a single legacy `WMV2` or 10-bit `Hi10P` clip that hardware silicon never supported).  
**How We Use It**: `is_fatal_driver_error` and `hwaccel_init_failed_in_stderr` inspect FFmpeg diagnostics: fatal device/driver failures abort immediately with actionable troubleshooting links (`RawDecodeOutcome::FatalDriverError`), whereas per-file codec/profile rejections (`RawDecodeOutcome::CodecRejected`) transparently re-dispatch that single video to `cpu-decode-worker` without halting the batch.

### Lock-Free Atomic Telemetry & 24-Bucket Prometheus Histograms
**Domain Concept**: Recording high-frequency latency and counter metrics across threads using CPU atomic instructions (`AtomicU64` with `Ordering::Relaxed`, `~3 ns`/op, zero mutex contention, zero heap allocation) into fixed upper-bound (`le`) buckets compatible with Prometheus `histogram_quantile()`.  
**How We Use It**: `AtomicPromHistogram` (`rusty_dedup/src/telemetry.rs`) spans **24 logarithmic-style buckets from `10 µs` to `1,800 s` (`30 min`)**, accurately resolving both `20 µs` SQLite cache hits and multi-minute `4K` full-video decodes without clamping `p50` or collapsing `p95` into `max`.

### 3-Layer Observability, USE/RED Methodologies & Bottleneck Advisor
**Domain Concept**:
- **USE Method** (Brendan Gregg): *Utilization*, *Saturation* (backpressure/queue depth), and *Errors* for every hardware/thread resource.
- **RED Method**: *Rate*, *Errors*, and *Duration* distributions for request/job pipelines.  
**How We Use It**:
1. **Layer 1 — Rust Application Domain**: Every worker role (`ffprobe_workers`, `gpu_decode_worker`, `cpu_decode_worker`, `cpu_dhash_worker`, `pair_evaluator_pass1`, `pair_evaluator_pass2`, `sqlite_wal_writer`) tracks `busy_ns`, `starved_ns` (waiting on upstream input), `backpressured_ns` (blocked pushing downstream), job histograms, LRU hit rates, and funnel video-hours saved. An automated **Bottleneck Advisor** analyzes thread saturation to recommend concrete tuning (e.g., `--hdd-concurrency`).
2. **Layer 2 — OS-Kernel Thread & Child Introspection (`rusty_dedup_metrics_harness.py`)**: Uses unprivileged native C syscalls (`libSystem` `proc_pidinfo` / `RUSAGE_INFO_V4` on macOS, `/proc/<pid>/task` on Linux, `kernel32` Toolhelp32 on Windows) to monitor kernel thread run states and spawned `ffmpeg` child processes.
3. **Layer 3 — Host Hardware Syscalls**: Samples host CPU user/sys/idle ratios, load averages, VM memory pressure, and Apple Silicon `IOAccelerator` / NVIDIA `NVML` GPU utilization onto a unified Prometheus `/metrics` endpoint (with `--linger-secs` holding final scrape state open after fast anchor runs).

### PID Liveness Reconciliation (`kill(pid, 0)`) & Signal-Safe Shutdown
**Domain Concept**: Under POSIX, sending signal `0` via `kill(pid, 0)` performs kernel process-existence and permission checks without delivering a signal (`0` or `EPERM` = process alive; `ESRCH` = process dead), requiring zero external subprocesses (`/bin/ps`).  
**How We Use It**:
- **Graceful Signals**: `orchestrator.rs` registers `SIGINT`, `SIGTERM`, and `SIGHUP` handlers that set an `AtomicBool`, allowing any active `TempHoldSession` to restore parked files before marking `run_manifest.json` as `"INTERRUPTED"` (**`STOPPED`**).
- **Self-Healing Web UI**: Whenever the report server (`GET /`, `/api/runs`, `/<run_id>/`) or `--build-report` encounters a historical `"IN_PROGRESS"` manifest whose PID is no longer alive (`!is_pid_alive_fast(pid)`), it atomically heals the run on disk to `"INTERRUPTED"` (`STOPPED`) so killed or crashed runs never remain stuck showing `LIVE`.

### State-Preserving Live Web UI Polling (`Cache-Control: no-store`)
**Domain Concept**: Decoupling periodic data refresh (`fetch('/api/runs')` and `fetch('run_manifest.json')` with `Cache-Control: no-store, max-age=0`) from DOM view state (`openSeqs`, active tab per anchor, search query, KPI filter, Dark/Light theme).  
**How We Use It**: While a run's status is `"IN_PROGRESS"` (`LIVE`), both the `/` Multi-Run Hub (`report_server.rs`) and `execution_report.html` (`html_report.rs`) poll every `live_refresh_secs` (`5s` default) and re-render KPI cards and anchor rows in place without collapsing open duplicate tables or resetting user filters—automatically stopping periodic refresh as soon as the run reaches `COMPLETED` or `STOPPED`.

---

## 6. Tracked Metrics, Log Fields & Summary Dashboards Reference

Across terminal heartbeats, end-of-run summaries, JSON audit logs, Prometheus `/metrics`, and the Web UI dashboard, the suite tracks and surfaces structured telemetry at every stage. Below is the dictionary of every metric and summary field.

### 6.1 `rusty_dedup` Live Heartbeat & APM Terminal Summary (`RUSTY_DEDUP APM TELEMETRY SUMMARY`)

#### A. Process, Memory & CPU Header
| Summary Field | Source / Formula | Meaning & How to Read It |
| :--- | :--- | :--- |
| **`Wall Time`** | `started_at.elapsed()` | Total end-to-end wall-clock duration of the `rusty_dedup` run. |
| **`Peak RSS`** | `getrusage(RUSAGE_SELF).ru_maxrss` | High-water mark physical RAM (Resident Set Size in MB) of the `rusty_dedup` process itself (stays flat at ~75–150 MB even across 300K files). |
| **`Rust CPU`** | `ru_utime + ru_stime` (`RUSAGE_SELF`) | Cumulative user + kernel CPU seconds consumed by the Rust binary (coordinator, pure-Rust `9×8 dHash`, sliding-window alignment, SQLite writer). Typically `< 1%` of total media CPU. |
| **`FFmpeg/Probe CPU`** | `ru_utime + ru_stime` (`RUSAGE_CHILDREN`) | Cumulative user + kernel CPU seconds consumed by all reaped child `ffmpeg` and `ffprobe` processes. |
| **`phase=...`** *(Heartbeat)* | `config_test` \| `walk` \| `pass1_ffprobe` \| `pass1_keyframes` \| `pass1_eval` \| `pass2_eval` \| `output` \| `done` | Current execution stage printed in periodic `[Telemetry +Ns | phase=...]` stderr heartbeats. |

#### B. SQLite3 WAL Summary Metrics (`SQLite3 WAL: ...`)
| Summary Field | Source / Formula | Meaning & How to Read It |
| :--- | :--- | :--- |
| **`DB MB`** (`db_bytes`) | Size of `rusty_video_cache.db` | On-disk size of the main unified SQLite3 database file storing `file_records`, `deleted_files_table`, and `pair_scores`. |
| **`WAL MB`** (`wal_bytes`) | Size of `rusty_video_cache.db-wal` | Live size of the Write-Ahead Log journal file during execution. Checkpoint-truncated back to `0.00 MB` (`PRAGMA wal_checkpoint(TRUNCATE)`) on clean shutdown. |
| **`commits`** (`sqlite_commits`) | `AsyncDbWriter` transaction count | Total batched SQLite `BEGIN ... COMMIT` transactions flushed to disk. |
| **`mutations`** (`sqlite_mutations`) | Total `DbWriteOp` items drained | Total individual row inserts/updates (`UpsertFileRecord`, `CloneOrRelocateFromKey`, `UpdateSparseHashes`, `UpdatePrefixHashes`, `UpdateDenseHashes`, `UpsertPairScore`) persisted across all commits. |
| **`avg batch`** (`avg_batch_size`) | `mutations / commits` | Write-coalescing efficiency (up to `500` ops per transaction or every `2,000 ms`), amortizing `fsync`/WAL overhead. |
| **`commit p50 / p95 / p99 / max`** | `sqlite_commit_duration` histogram | Latency distribution of SQLite WAL batch commits (`< 2 ms` typical on SSD; `p99 > 200 ms` warns `--states-dir` is on slow storage). |
| **`sqlite pending peak`** | `sqlite_pending_peak` | Highest backlog of uncommitted `DbWriteOp` messages queued for `sqlite-wal-writer` at any instant during the run. |

#### C. Thread Utilization & Latency Table (`[Thread Utilization & Latency]`)
Tracked across all **7 worker roles**: `ffprobe_workers`, `gpu_decode_worker`, `cpu_decode_worker`, `cpu_dhash_worker`, `pair_evaluator_pass1`, `pair_evaluator_pass2`, and `sqlite_wal_writer`.

| Column | Formula / Definition | Operational Insight |
| :--- | :--- | :--- |
| **`BusyTime` / `Busy%`** | `busy_ns / (busy_ns + starved_ns + backpressured_ns)` | Share of time the worker was actively executing jobs. A stage near `Busy% ≈ 100%` with `Backp% ≈ 0%` is the active pipeline throughput ceiling. |
| **`Starv%`** | `starved_ns / total_ns` | Share of time blocked on upstream `recv()` waiting for work (`<0.1%` shown whenever non-zero `< 0.05%`). High `Starv%` is healthy—it means this stage is faster than upstream producers. |
| **`Backp%`** | `backpressured_ns / total_ns` | Share of time blocked on bounded `sync_channel::send()` because the downstream stage's 16-slot queue was full. `Backp% > 10%` pinpoints a downstream bottleneck. |
| **`Jobs` & `Errors`** | `jobs_completed`, `errors` | Discrete work units completed (e.g., files probed, videos decoded, frame batches hashed, pairs aligned, WAL batches committed) and recoverable errors handled. |
| **`WallRate`** | `jobs / (busy_s + starved_s + backp_s)` | Effective throughput over elapsed wall time (auto-scaled to `/s`, `/m`, or `/h`). |
| **`ActiveRate`** | `jobs / busy_s` | **True instantaneous processing capacity** while the thread actually has work (e.g., `pair_evaluator_pass2` may show `WallRate = 22.5/h` while waiting on decodes, yet `ActiveRate = 5,000/s`). |
| **`p50` / `p95` / `max`** | 24-bucket `AtomicPromHistogram` (`10µs..30m`) | Median, 95th-percentile tail, and worst-case single-job duration (`µs`, `ms`, or `s`). |

#### D. Queues, Bounded Caches & Decode Realtime Breakdown
| Summary Field | Meaning & How to Read It |
| :--- | :--- |
| **`sync_channel(16) stage queue` (`stage_q`)** | Live and peak slot occupancy (`0..16`) of decoded raw `72×72` luma frame batches flowing from GPU/CPU decoders into `cpu_dhash_worker`. |
| **`peak in-flight luma`** | Maximum RAM (in MB) simultaneously occupied by raw grayscale frame buffers in `stage_channel(16)`. |
| **`eval_channel(16) pair queue`** | Peak occupancy (`0..16`) of decoded 1-fps hash pairs queued for `pair_evaluator_pass2`. |
| **`Prefix 1-fps LRU` & `Dense 1-fps LRU`** | Performance of the two 2,000-entry `BoundedHashCache` stores: **`hit rate %`** (in-RAM hits / total lookups), **`hits`** (RAM hits), **`sqlite_reload`** (evicted `BLOB`s reloaded from `rusty_video_cache.db` without re-decoding!), **`decode_miss`** (cold first-time FFmpeg decode), and **`evict`** (LRU capacity evictions). |
| **`GPU Overall` / `CPU Overall: Nx realtime`** | $\frac{\text{decoded video duration}}{\text{wall-clock decode time}}$. For example, `27.3x realtime` means 27.3 seconds of video footage were decoded and scaled per 1 second of wall time. |
| **`dHash frames: integer / fractional`** | Frames processed via the zero-float exact integer `8×9` block-average fast path (`72×72 -> 9×8`) vs. general fractional area-averaging. |
| **`hw_scale_fallbacks`** | Count of GPU-decoded videos where hardware scaling (`scale_vt`, `scale_cuda`, etc.) rejected a pixel format and fell back to CPU `scale=72:72`. |
| **`GPU->CPU Codec Routes`** | Breakdown by `CODEC[legacy_codec]` (CPU-only formats like `WMV` routed directly to `cpu_decode_worker`) and `CODEC[codec_rejected]` (per-file GPU profile rejections like `Hi10P` retried on CPU). |

#### E. Per-Volume HDD Probing & Duplicate Funnel Summary
| Summary Field | Meaning & How to Read It |
| :--- | :--- |
| **`dev_id=<id>: probed / sqlite_hits / errors`** | Per-physical-filesystem breakdown of fresh `ffprobe` header reads vs. unified SQLite cache hits (Tier 1 exact, Tier 2 same-volume inode heal, Tier 3 cross-volume `BLAKE3` heal), plus `bitrate_reprobes` and `ffprobe p50/p95/max` vs. `lookup p50/p95`. Prints `ffprobe: N/A (100% SQLite cache hit)` when every file on a drive hit cache. |
| **`FFprobe Bitrate Sources`** | Counts per `(video|audio):(stream|tag_bps|container_fallback|size_fallback|missing)` showing which of the 4 container fallback tiers supplied bitrates. |
| **`strong_fastpath_confirmed` / `conflict_rejected`** | Pass-1 pairs confirmed immediately via metadata + 5 sparse keyframes (skipping Pass 2) vs. pairs rejected early due to conflicting creators with `< 40%` keyframe similarity. |
| **`sqlite_recovered` / `transitive_skip` / `blake3`** | Pass-2 pairs skipped in RAM via `UnionFind` transitivity (`~2 ns`), confirmed byte-identical in RAM via `size + 192KB BLAKE3` (`~5 ns`), or replayed from `pair_scores` (`sqlite_recovered`, queried only for Stage-B survivors). |
| **`stage_b_rej` / `stage_c_60s_rej`** | Pairs rejected cheaply by the `5×5` sparse keyframe gate (Stage B) or the `-t 60` first-minute 1-fps early-exit gate (Stage C). |
| **`stage_e_confirmed` / `stage_e_distinct`** | Pairs reaching full `1-fps` sliding-window alignment (`[-10s..+10s]`) and resolved as duplicates (`>= 90%`) or distinct (`< 90%`). |
| **`Estimated full-video decode hours avoided`** | Total hours of video footage spared from full `1-fps` FFmpeg decoding across isolated runtime pruning, Pass-1 fast-path, Stage-B sparse rejection, and Stage-C 60s early-exit. |
| **`[Bottleneck Advisor]`** | Automated end-of-run diagnostics checking 4 rules: (1) `gpu_decode_worker` `Backp% > 10%`, (2) Dense LRU `hit_rate < 80%` with evictions, (3) SQLite WAL `commit p99 > 200 ms`, and (4) `> 15%` GPU$\rightarrow$CPU codec routing. |

---

### 6.2 3-Layer Prometheus Metric Families (`GET :9185/metrics`)

For PromQL recipes and per-label breakdowns, see [docs/03_metrics_and_observability.md](03_metrics_and_observability.md).

| Layer | Metric Prefix / Families | What Is Exported |
| :--- | :--- | :--- |
| **Layer 1 — Rust Application (`src/prometheus.rs`)** | `rusty_dedup_info`, `rusty_dedup_phase`, `rusty_dedup_uptime_seconds`, `rusty_dedup_thread_{time_seconds_total,jobs_total,errors_total,job_duration_seconds}`, `rusty_dedup_volume_{files_total,blake3_bytes_total,ffprobe_duration_seconds,sqlite_lookup_duration_seconds}`, `rusty_dedup_ffprobe_bitrate_source_total`, `rusty_dedup_decode_{video_seconds_total,wall_seconds_total,frames_total}`, `rusty_dedup_gpu_{hw_scale_fallbacks_total,to_cpu_routes_total}`, `rusty_dedup_dhash_{frames_total,frame_duration_seconds}`, `rusty_dedup_channel_depth{_peak}`, `rusty_dedup_inflight_luma_bytes{_peak}`, `rusty_dedup_lru_cache_ops_total`, `rusty_dedup_funnel_pairs_total`, `rusty_dedup_video_seconds_avoided_total`, `rusty_dedup_sqlite_{commits_total,mutations_total,commit_duration_seconds,file_bytes}`, `rusty_dedup_process_{max_rss_bytes,cpu_seconds_total}` | All in-process pipeline stages, USE/RED thread counters & 24-bucket histograms, decode realtime counters, LRU caches, funnel savings, and SQLite3 WAL size/commit metrics. |
| **Layer 2 — OS Kernel & Child Tree (`rusty_dedup_metrics_harness.py`)** | `rusty_dedup_harness_target_alive`, `rusty_dedup_os_thread_{cpu_seconds_total,cpu_usage_ratio,state}`, `rusty_dedup_os_process_{rss_bytes,disk_io_bytes_total}`, `rusty_dedup_os_child_processes_active` | Kernel-measured per-thread CPU & scheduler state (`running`, `waiting`, and `disk_io` uninterruptible sleep!), live child `ffmpeg`/`ffprobe` RSS + physical disk read/write bytes, and active child process counts. |
| **Layer 3 — Host Hardware (`rusty_dedup_metrics_harness.py`)** | `rusty_dedup_host_cpu_utilization_ratio`, `rusty_dedup_host_load_average`, `rusty_dedup_host_memory_gb` (`used`, `free`, `total`, `wired`, `compressed`), `rusty_dedup_host_gpu_utilization_ratio` (`core`, `decoder`, `renderer`, `tiler`), `rusty_dedup_host_gpu_memory_mb` | Whole-machine CPU, Unix load averages, macOS/Linux/Windows VM memory pools, and Apple Silicon `IOAccelerator` / NVIDIA `NVML` hardware decoder utilization. |

---

### 6.3 `rusty_clean` Summary & Structured Audit Fields (`*_clean.json`)

| Metric / JSON Field | Where It Appears | Meaning |
| :--- | :--- | :--- |
| **`Duplicate Groups Processed`** | Terminal Summary | Number of confirmed duplicate clusters (`N >= 2` valid files) scored and resolved. |
| **`Files Retained (Winners)`** & **`Duplicates Deleted`** | Terminal Summary | Count of highest-scoring winning files preserved vs. inferior duplicate copies removed from disk (and archived to `deleted_files_table`). |
| **`Winners Moved to Target`** *(+ skipped already in target)* | Terminal Summary (`-t`) | Winning files relocated into `--target` vs. winners already residing inside `--target`. |
| **`Non-Dups Moved to Target`** *(Phase-2 Consolidation)* | Terminal Summary (`-t`) | Unique non-duplicate videos discovered in `input_directories` and consolidated into `--target`. |
| **`Total Volume Moved`** & **`Disk Space Reclaimed`** | Terminal Summary | Total bytes (`MB`/`GB`) physically moved into `--target` and total disk bytes freed by deleting duplicate losers. |
| **`Cross-Dir Symlinks Created`** | Terminal Summary (no `-t`) | Symbolic links placed in loser directories pointing back to the retained winner when `--target` is not used. |
| **`<attr>_raw` / `<attr>_points` / `<attr>_normalized`** | `*_clean.json` & HTML Level 3 | Raw media value, ordinal rank points (`1..N` or codec lookup score), and weighted normalized contribution toward `total_normalized_score` (`max 9.0000`, with `video_bitrate` weighted `2.0×`). |
| **`tie_broken_by_shortest_path`** | `*_clean.json` & HTML Level 3 | `true` when the top two files scored within `1e-9` across all 8 attributes and the deterministic shortest-path tie-breaker selected the winner. |

---

### 6.4 `rusty_scanner` Live Summary, `run_manifest.json` (`RunTotals`) & Web UI KPIs

| Metric / Manifest Field | Surface | Meaning |
| :--- | :--- | :--- |
| **`status`** (`LIVE` / `STOPPED` / `COMPLETED`) | Hub (`/`), Report Header & `run_manifest.json` | `"IN_PROGRESS"` renders **`LIVE`** (amber, auto-refreshing every `live_refresh_secs` while `pid` is alive); `"INTERRUPTED"` renders **`STOPPED`** (red, auto-refresh off, set on `SIGINT`/`SIGTERM` or dead-PID reconciliation); `"COMPLETED"` renders **`COMPLETED`** (green). |
| **`passes_executed`** (*Convergence Passes Run*) | Terminal & Report Subtitle | Number of outer discovery $\rightarrow$ consolidation passes executed before zero actionable matched files remained. |
| **`anchor_batches`** / **`dedup_runs`** / **`clean_runs`** | Terminal & KPI Card #1 | Total Rank #1 anchor batches executed (one single `--inputs-from` pass per anchor), `rusty_dedup` runs, and `rusty_clean` invocations (triggered only when `duplicates.len() > 0`). |
| **`misc_files_evaluated`** | Hub & KPI Card #1 | Total matched incoming miscellaneous video files processed across all anchor batches. |
| **`direct_moves`** (`DIRECT_NO_DUP`) & **`phase2_nondup_moves`** (`CLEAN_PHASE2_NON_DUP`) | Terminal, KPI Card #2 & Moves Tab | Unique incoming files moved directly via `rusty_scanner`'s fast path (`0` duplicates in batch) vs. unique incoming files moved during `rusty_clean` Phase 2 alongside a duplicate group. |
| **`duplicate_groups`** & **`duplicates_deleted`** | Hub & KPI Card #3 | Confirmed duplicate clusters and total deleted loser copies across the entire run. |
| **`anchor_upgrades`** (`★`), **`existing_anchor_kept`**, **`misc_batch_deduped`**, **`intra_anchor_cleanup`** | Hub, KPI Card #4 & Group Badges | Roll-up counts of the four duplicate consolidation outcomes (highlighting how many times incoming media upgraded your existing library quality). |
| **`bytes_moved`** & **`bytes_reclaimed`** | Hub, Terminal & KPI Cards #2 / #5 | Total bytes consolidated into anchor destinations and total disk space freed by deleting inferior duplicates. |
| **`symlinks_created`** & **`symlinks_skipped_existing`** | Terminal, KPI Card #6 & Symlinks Tab | Secondary **Rank #2–#4** co-anchor symlinks created vs. skipped because the secondary anchor already referenced the winning inode. |
| **`unmatched_count`** & **`quarantined_error_count`** | Terminal & Bottom Drawers | Unmatched files written to `un.txt` (`misc_files.txt`) for `rusty_triage`, and any files quarantined from retry due to missing anchor folders or I/O errors. |
| **Pair Telemetry (`*_pairs.json`)**: `initial_category`, `final_outcome`, `confidence`, `matched_frames`, `compared_runtime_secs`, `best_offset_secs`, `detection_method` | `dedup/*_pairs.json` & HTML Group Footer | Per-pair Pass 1/Pass 2 audit trail recording bucket (`Strong` / `Weak` / `PotentiallyDistinct`), frame match ratio (`matched_frames / compared_runtime_secs`), optimal temporal shift (`best_offset_secs`), and exact funnel gate or GPU/CPU decoder that produced the verdict. |

