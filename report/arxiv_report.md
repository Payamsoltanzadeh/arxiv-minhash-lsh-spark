# Detecting Near-Duplicate arXiv Abstracts at Scale
### MinHash + Locality-Sensitive Hashing in Apache Spark — full-corpus run

**Course:** Algorithms for Massive Data — MSc Data Science for Economics, Università degli Studi di Milano
**Pipeline:** `raw JSON → preprocess → shingle → MinHash → LSH bands → exact verify`

---

## 1. Summary

We ran the complete MinHash + LSH pipeline over the **entire arXiv metadata snapshot — all 3,058,383 records** (no sampling, `DATA_FRACTION = 1.0`) — and identified **14,306 near-duplicate abstract pairs** at Jaccard similarity ≥ 0.5. The pipeline examined the equivalent of **4.64 trillion** possible pairs but only had to *exactly* compare **20,176 LSH candidates** — a **≈ 230 million-fold** reduction over brute force — finishing the three heavy stages in **≈ 25 minutes** on a single 48-core machine, with no out-of-memory failures.

![Key metrics](figures/dash_A_key_metrics.png)
*Headline metrics and per-phase wall-clock time for the full 3.05 M-document run.*

---

## 2. Dataset

| | |
|---|---|
| Source | Kaggle `Cornell-University/arxiv` (OAI metadata snapshot) |
| Raw file | `arxiv-metadata-oai-snapshot.json`, 5.3 GB, one JSON object per line |
| **Records (all used)** | **3,058,383** |
| After cleaning (non-empty abstract, ≥ 20 words) | **3,045,410** (dropped 12,973) |
| Fields used | `id`, `title`, `abstract`, `categories` |

**Full-corpus confirmation:** `wc -l` on the raw file returns **3,058,383**, exactly matching the count Spark loaded with `DATA_FRACTION = 1.0` — every record in the snapshot entered the pipeline.

---

## 3. Method & parameters

The pipeline is implemented end-to-end in Spark (DataFrames + RDDs); nothing is collected to the driver except the final small result set.

1. **Preprocess** — lowercase, strip punctuation, split to words (Spark SQL only, no UDFs).
2. **Shingle** — `k = 3` word-shingles via `NGram`, deduplicated to a set (avg **148** shingles/abstract).
3. **MinHash** — `NUM_HASHES = 100` hash functions `h(x) = (a·x + b) mod (2³¹−1)`; signature = per-hash minimum over shingles (NumPy-vectorised inside an RDD map, params broadcast to workers).
4. **LSH banding** — `BANDS = 20 × ROWS = 5`; documents colliding in any band become candidate pairs (`groupByKey` shuffle, degenerate buckets > 300 skipped).
5. **Exact verification** — true Jaccard `|A∩B| / |A∪B|` computed in Spark via `array_intersect` / `array_union`; only pairs ≥ `SIM_THRESHOLD = 0.5` are kept.

| Parameter | Value | Rationale |
|---|---|---|
| `SHINGLE_K` | 3 | captures short overlapping phrases |
| `NUM_HASHES` | 100 | MinHash std-error σ = √(J(1−J)/100) ≤ 0.05 |
| `BANDS, ROWS` | 20, 5 | S-curve inflection ≈ 0.55, just above the threshold |
| `SIM_THRESHOLD` | 0.5 | minimum Jaccard reported |

---

## 4. Results

### 4.1 The LSH funnel

![LSH funnel](figures/dash_B_funnel.png)
*From 4.64 trillion possible pairs, LSH proposes only 20,176 candidates; exact verification confirms 14,306. The reduction is ≈ 2.3 × 10⁸×.*

LSH precision is high: **71 %** of the 20,176 candidates (14,306) survived exact verification, so the cheap approximate filter wasted very little exact-comparison work.

### 4.2 Similarity distribution

![Similarity histogram](figures/dash_C_similarity_hist.png)
*Exact-Jaccard distribution of all 14,306 pairs (log y-axis). A sharp spike of **1,823 identical (Jaccard = 1.0)** pairs sits on top of a smooth body that thickens toward the threshold — the signature of a correctly-tuned near-duplicate detector.*

| Jaccard band | Pairs | Share |
|---|---:|---:|
| = 1.00 (identical) | 1,823 | 12.7 % |
| 0.90 – 0.99 | 1,136 | 7.9 % |
| 0.80 – 0.89 | 1,883 | 13.2 % |
| 0.70 – 0.79 | 2,397 | 16.8 % |
| 0.60 – 0.69 | 3,327 | 23.3 % |
| 0.50 – 0.59 | 3,740 | 26.1 % |
| **Total** | **14,306** | **100 %** |

Median Jaccard **0.70**, mean **0.73**. Filtering to **Jaccard ≥ 0.7** yields **7,239 high-confidence pairs**; ≥ 0.9 yields **2,959**.

![Cumulative](figures/dash_F_cumulative.png)
*Number of verified pairs at or above each Jaccard threshold — useful for choosing an operating point.*

### 4.3 Are they real? — spot-checks

The top-scoring pairs are genuine duplicates, and **90.8 %** have *different titles* (whitespace/case-normalised comparison), so the method matches duplicate **abstracts**, not just identical titles:

| Jaccard | Paper A | Paper B | Why |
|---:|---|---|---|
| 1.000 | `0710.4022` *Some series and integrals involving the Riemann…* | `0710.4023` *Some series and integrals involving the Riemann…* | consecutive IDs, same author series |
| 1.000 | `0704.0489` *Relativistic treatment in D-dimensions…* | `0704.0573` ***E**lativistic treatment in D-dimensions…* | same paper re-submitted (note typo) |
| 1.000 | `0709.4034` *Search for Proton Medium Modifications…* | `0807.2252` *Medium Modifications from 4He(e,e'p)3H* | companion papers, identical abstract |
| 1.000 | `0712.1311` *Model-Independent… Search…* | `0712.2534` *Model-Independent Global Search for New Higgs…* | companion methodology papers |
| 1.000 | `0710.5072` *A Tribute to Bill Kruskal* | `0710.5074` *William H. Kruskal and the Development…* | same tribute article |

Near the 0.5 threshold the pairs are merely topical (e.g. *"Upper large deviations for the maximal flow"* ↔ *"Law of large numbers for the maximal flow"*) — correctly scored low.

### 4.4 Where duplicates concentrate

![Top categories](figures/dash_D_top_categories.png)
*Counting each pair by the primary category of its first paper: high-energy physics phenomenology (`hep-ph`, 2,130 pairs) dominates, followed by `astro-ph` and `hep-th` — fields with heavy cross-listing and companion-paper culture.*

### 4.5 Duplicate structure

Treating papers as nodes and verified pairs as edges, **24,997 papers** participate in duplicates, forming **12,032 connected clusters**. Most are simple two-paper duplicates, but **632 clusters contain ≥ 3 papers** and the **largest cluster links 20** mutually near-identical abstracts (a series of companion submissions).

![Degree distribution](figures/dash_E_degree_dist.png)
*Most papers have exactly one near-duplicate partner; a small tail is reused many times (≥ 11 partners: 69 papers).*

---

## 5. Performance & scalability

| Stage | Wall time |
|---|---:|
| MinHash (3.05 M × 100 signatures) | 379 s |
| LSH banding shuffle | 586 s |
| Exact verification | 542 s |
| **Heavy-stage total** | **≈ 25 min** |

Every stage is distributed (RDD/DataFrame) and verification uses Spark joins rather than a driver-side collect, so the *same code* runs on a 1 % sample and on the full corpus. **Completing on 3.05 M documents in ~25 minutes is itself the strongest evidence of near-linear scalability**; the accompanying notebook makes this explicit with a log-log wall-time-vs-`n` plot on 2k–50k subsamples (slope ≈ 0.44 there — overhead-dominated at small n, rising toward 1) against an O(n²) brute-force baseline that diverges after a few hundred documents.

Hardware note: the run is **CPU- and RAM-bound** (the dominant cost is the LSH shuffle and the verification joins). It used 48 cores and a 32 GB Spark heap. A GPU does **not** accelerate this workload — shuffles/joins are data-movement, and the MinHash is Python-RDD code that no Spark-GPU plugin can offload — so none was used.

---

## 6. Honest limitations

- **14,306 is a high-confidence lower bound, not a complete census.** With the S-curve inflection at ≈ 0.55, a pair sitting *exactly* at Jaccard 0.5 is caught only **~47 %** of the time, so some borderline 0.5–0.6 pairs were missed. This is the intended precision-over-recall trade-off: pairs at Jaccard ≥ 0.65 are caught ~92 % of the time and **true duplicates near 1.0 are caught with ~100 % probability** — which is exactly what matters for near-duplicate detection.
- Near-threshold (0.5–0.6) pairs include topically-related but non-verbatim abstracts; raise `SIM_THRESHOLD` to 0.7 for a cleaner "true duplicate" set.

---

## 7. Reproducibility

| Artifact | Path |
|---|---|
| Main notebook (input, runs end-to-end) | `arxiv_similar_items_final.ipynb` |
| Executed notebook (this 2 % demo run) | `arxiv_similar_items_final_out.ipynb` |
| Executed full-corpus run (3.05 M docs) | `arxiv_full_run.out.ipynb` |
| Verified pairs (14,306) | `results/pairs.csv` |
| Pairs + primary categories (dashboard source) | `results/full_corpus_pairs.csv` |
| Dashboard figures | `figures/dash_*.png` |

Full-corpus settings: `DATA_FRACTION=1.0`, `spark.driver.memory=32g`, `spark.sql.shuffle.partitions=192`, on-disk spill. A reproducible variant at `DATA_FRACTION=0.02` runs every section — including the §10 Spark-ML cross-check and the §11 scalability sweep — in a couple of minutes.

---

## 8. Conclusion

MinHash + LSH detects near-duplicate arXiv abstracts across the **entire 3-million-document corpus** in minutes, replacing a 4.6-trillion-pair brute-force comparison with 20 k exact checks. The recovered **14,306 pairs** are dominated by genuine duplicates — cross-listings, revisions, and companion papers — concentrated in high-energy physics, and the result is reproducible end-to-end in Spark.
