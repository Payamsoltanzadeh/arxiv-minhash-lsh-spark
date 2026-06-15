# Project 1: Finding Similar Items — arXiv Near-Duplicate Detection (MinHash + LSH + PySpark)
Algorithms for Massive Data — MSc Data Science for Economics, Università degli Studi di Milano

## What's here
- `arxiv_similar_items_final.ipynb` — the notebook (runs end-to-end). Sections 0–9 = pipeline,
  10 = Spark-ML cross-check, 11 = scalability sweep, 12 = S-curve, 13 = similarity histogram,
  14 = results dashboard, 15 = conclusions.
- `arxiv_similar_items_final_out.ipynb` — the same notebook already executed at `DATA_FRACTION=0.02`
  (all outputs/figures embedded).
- `arxiv_full_run.out.ipynb` — the executed **full-corpus** run (`DATA_FRACTION=1.0`, 3,045,410 docs,
  ≈ 25 min on 48 cores) — the end-to-end scalability proof.
- `report/arxiv_report.pdf` (LaTeX) and `report/arxiv_report.md` — written report.
- `results/full_corpus_pairs.csv` — **full-corpus result (14,306 pairs + primary categories);
  the §14 dashboard reads this.**
- `results/pairs.csv` — the same 14,306 verified pairs (id_a, title_a, id_b, title_b, jaccard).
- `figures/` — dashboard + scalability figures.

## How to run
1. Needs Java 8/11/17 + `pip install pyspark==3.5.5 pandas matplotlib`.
2. Get the dataset: Kaggle `Cornell-University/arxiv` → `data/arxiv-metadata-oai-snapshot.json`
   (the notebook downloads it via the Kaggle API — fill in your own credentials in §2).
3. Open the notebook and Run All. `DATA_FRACTION=0.02` runs in minutes; set `1.0` for the full corpus
   (needs plenty of RAM; ~25 min on 48 cores). At `1.0`, §9 regenerates `results/full_corpus_pairs.csv`.
   The §14 dashboard shows the full corpus whenever that file is present (shipped here); otherwise it
   transparently falls back to the current run's own results, with titles/labels updating to match.

## Headline result (full corpus)
3,058,383 records → 3,045,410 cleaned → 20,176 LSH candidates → **14,306 verified near-duplicate pairs**
(Jaccard ≥ 0.5) — a ≈ 229,840,000× reduction vs the 4.64 × 10¹² brute-force comparisons.
CPU/Spark workload (no GPU needed).
