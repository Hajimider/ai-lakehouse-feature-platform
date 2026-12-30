# Feature Ops Weekly Report & Engineering Cost Trade-Offs (Offline Batch Sample)

> **Scope Notice (Offline Batch Sample):** All metrics in this report are computed locally from the immutable offline Parquet warehouse snapshot (`snap_6374c42f1107492b`, mode=`full`) using DuckDB + PyArrow. This deliverable is an **offline batch analytics sample**; it does **not** represent a production SLA, cloud billing invoice, or deployed Airflow/Prefect scheduler.

## Executive Summary

- **Conservation Verified:** Bronze `9,554,778` = Silver `9,415,352` + Quarantine `139,426` (`1.459%` quarantine rate); PIT Feature Keys = `578,760`.
- **Weekly Consumer Readiness Breakdown:** `9` `READY`, `4` `DEGRADED`, `1` `BLOCKED` (including out-of-quarter OOB conservation row).
- **Artifacts Generated:** `artifacts/cost_strategy_tradeoffs.csv`, `artifacts/weekly_feature_availability_report.csv`, `reports/feature_ops_weekly_report.md`.

---

## 1. Resource, Storage & PIT Engineering Trade-Offs

### 1.1 Storage Layout & Skew Reality (Silver Layer, 7-Day Point-Window Query)

| Strategy | Files | Disk (MB) | File-Size Gini | Zone Demand Gini | Rows Scanned | Point-Window Scan (ms) | Scan Ratio | Scan-Volume Cost Proxy Savings | Notes |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| `single_file_parquet` | 1 | 890.51 | 0.0000 | 0.8577 | 9,415,352 | 37.93 | 1.0000x | 0.00% | Current repo layout (1 file); file_size_gini=0.0 is a single-file layout artifact, whereas true 265-zone demand skew Gini=0.8577. |
| `month_partitioned_parquet` | 4 | 891.77 | 0.2825 | 0.8577 | 3,562,580 | 41.69 | 1.0991x | 62.16% | Hive month partitions (4 files); reduces scanned rows by 62.16% on 7d window query (local DuckDB latency ratio=1.10x vs single-file). |
| `date_partitioned_parquet` | 92 | 898.15 | 0.0882 | 0.8577 | 793,127 | 200.65 | 5.2900x | 91.58% | Hive daily partitions (92 files, file Gini=0.0882); reduces scanned rows by 91.58% for catalog/object-store pruning, while local glob metadata overhead makes DuckDB latency 5.29x vs single-file. |

### 1.2 Recompute Granularity Trade-Off (Full Quarter vs Incremental Slices)

| Strategy | Rows Scanned | Output Feature Keys | Compute Runtime (ms) | Runtime Ratio | Scan-Volume Cost Proxy Savings | Notes |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| `full_quarter_recompute` | 9,554,778 | 578,760 | 13569.30 | 1.0000x | 0.00% | Full batch recompute across entire window (Silver + Quarantine -> PIT features); baseline for incremental cost-proxy comparison. |
| `incremental_7d_slice` | 1,586,921 | 44,520 | 2745.40 | 0.2023x | 83.39% | Reads target 168h slice + 168h lookback (1,586,921/9,554,778 rows); scan-volume cost proxy savings=83.39%, compute-time savings=79.77%. |
| `incremental_1d_slice` | 886,106 | 6,360 | 2120.22 | 0.1563x | 90.73% | Reads target 24h slice + 168h lookback (886,106/9,554,778 rows); scan-volume cost proxy savings=90.73%, compute-time savings=84.37%. |

### 1.3 Point-in-Time (PIT) Strictness & Late-Data Boundary Trade-Off

| Policy / Scenario | Leaked / OOB Rows | Drifted Feature Keys | Drift Rate (%) | Notes |
| --- | ---: | ---: | ---: | --- |
| `strict_pit_available_lt_event` | 0 | 0 | 0.0000% | Current contract (available_ts < event_ts + 168h pre-quarter lookback): 0 leakage, 0 parity diffs; handles 21 OOB rows (19 pre-quarter, 2 post-quarter; 10 NYE 168h-window locatable anomalies preserved). |
| `relaxed_pit_ignore_available_ts` | 2,398,965 | 177,897 | 30.7400% | Failure scenario (pickup_ts < event_ts only): leaks 2,398,965 cross-hour in-flight trips (120,688 >1h duration), causing demand_1h offline-online drift on 177,897/578,760 keys (30.74%; mean err=13.49, max err=393). |
| `naive_quarter_start_truncation` | 19 | 1,673 | 0.2891% | Boundary scenario (clipping pre-quarter rows at quarter start): drops 19 pre-quarter records (10 in NYE 168h lookback), silently drifting Week 1 anomaly_ratio_7d on 1,673 keys (0.2891%). |

---

## 2. Offline Weekly Feature Availability & Batch Quality Report (Q1 2024)

**Readiness Policy (Offline Batch Sample):**
- `BLOCKED`: `pit_feature_completeness_pct < 100%`, parity failure, `quarantine_rate_pct > 5.0%` (DQ02 hard gate), or out-of-quarter OOB records.
- `DEGRADED`: `partial_window_7d_keys > 0` (Week 1 cold-start 7-day lookback) or `quarantine_rate_pct >= 1.60%` (late-quarter negative-fare watch band).
- `READY`: `100%` key completeness, `0` partial 7d windows, parity pass, and quarantine rate `< 1.60%`.

| Week | Start (UTC) | End (UTC) | Bronze Rows | Silver Rows | Quarantine Rows | Quar. Rate (%) | Top Quarantine Rule | PIT Keys | Completeness (%) | Partial 7d Keys | Parity Status | Readiness | `oncall_owner` | `incident_ticket_id` | `consumer_signoff` |
| --- | --- | --- | ---: | ---: | ---: | ---: | --- | ---: | ---: | ---: | --- | --- | --- | --- | --- |
| `2024-W01` | 2024-01-01 | 2024-01-08 | 609,698 | 601,088 | 8,610 | 1.412% | `negative_fare` | 44,520 | 100.00% | 44,520 | PASS (0 diffs) | **DEGRADED** |  |  |  |
| `2024-W02` | 2024-01-08 | 2024-01-15 | 676,839 | 668,373 | 8,466 | 1.251% | `negative_fare` | 44,520 | 100.00% | 0 | PASS (0 diffs) | **READY** |  |  |  |
| `2024-W03` | 2024-01-15 | 2024-01-22 | 680,034 | 671,506 | 8,528 | 1.254% | `negative_fare` | 44,520 | 100.00% | 0 | PASS (0 diffs) | **READY** |  |  |  |
| `2024-W04` | 2024-01-22 | 2024-01-29 | 710,135 | 700,879 | 9,256 | 1.303% | `negative_fare` | 44,520 | 100.00% | 0 | PASS (0 diffs) | **READY** |  |  |  |
| `2024-W05` | 2024-01-29 | 2024-02-05 | 702,072 | 693,296 | 8,776 | 1.250% | `negative_fare` | 44,520 | 100.00% | 0 | PASS (0 diffs) | **READY** |  |  |  |
| `2024-W06` | 2024-02-05 | 2024-02-12 | 726,330 | 716,876 | 9,454 | 1.302% | `negative_fare` | 44,520 | 100.00% | 0 | PASS (0 diffs) | **READY** |  |  |  |
| `2024-W07` | 2024-02-12 | 2024-02-19 | 711,324 | 700,746 | 10,578 | 1.487% | `negative_fare` | 44,520 | 100.00% | 0 | PASS (0 diffs) | **READY** |  |  |  |
| `2024-W08` | 2024-02-19 | 2024-02-26 | 708,411 | 698,638 | 9,773 | 1.380% | `negative_fare` | 44,520 | 100.00% | 0 | PASS (0 diffs) | **READY** |  |  |  |
| `2024-W09` | 2024-02-26 | 2024-03-04 | 784,410 | 772,645 | 11,765 | 1.500% | `negative_fare` | 44,520 | 100.00% | 0 | PASS (0 diffs) | **READY** |  |  |  |
| `2024-W10` | 2024-03-04 | 2024-03-11 | 827,753 | 815,113 | 12,640 | 1.527% | `negative_fare` | 44,520 | 100.00% | 0 | PASS (0 diffs) | **READY** |  |  |  |
| `2024-W11` | 2024-03-11 | 2024-03-18 | 830,830 | 817,263 | 13,567 | 1.633% | `negative_fare` | 44,520 | 100.00% | 0 | PASS (0 diffs) | **DEGRADED** |  |  |  |
| `2024-W12` | 2024-03-18 | 2024-03-25 | 797,292 | 783,789 | 13,503 | 1.694% | `negative_fare` | 44,520 | 100.00% | 0 | PASS (0 diffs) | **DEGRADED** |  |  |  |
| `2024-W13` | 2024-03-25 | 2024-04-01 | 789,629 | 775,140 | 14,489 | 1.835% | `negative_fare` | 44,520 | 100.00% | 0 | PASS (0 diffs) | **DEGRADED** |  |  |  |
| `OUT_OF_QUARTER_OOB` | outside_window | outside_window | 21 | 0 | 21 | 100.000% | `pickup_out_of_quarter` | 0 | 0.00% | 0 | PASS (0 diffs) | **BLOCKED** |  |  |  |

---

## 3. Reproducibility Command

```bash
python scripts/run_business_tradeoffs.py --mode full
```
