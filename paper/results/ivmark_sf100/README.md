# IVMark Paper Result Tables (Minimal Set)

Minimal, anonymized tables containing only the values displayed in the VLDB manuscript (no extra metadata, account IDs, query IDs, or raw logs).

| File | Paper Location | Contents |
| :--- | :--- | :--- |
| `exp_benchmark_contrast_summary.csv` | Fig. 7 / Sec. 5.2 | SF100 overall compute speedup (`S_cost`) across TPC-DS, TPC-DI, and IVMark |
| `exp_cross_system_summary.csv` | Fig. 9 / Sec. 5.3 | 72-view SF100 coverage, `S_cost`, and critical-path latency speedup (`S_L_CP`) |
| `exp_anatomy_io_system_x.csv` | Fig. 10(a) / Sec. 5.4 | System X storage scan/write I/O ratios (`INC/FULL`) |
| `exp_anatomy_stage_io.csv` | Fig. 10(b) / Sec. 5.4 | MaxCompute stage scanned rows, output delta rows, and delete share (%) |
| `exp_anatomy_operator_speedup.csv` | Fig. 10(c) / Sec. 5.4 | Operator-level compute speedup (`FULL/INC`) across all three systems |
| `exp_hybrid_boundary_system_x.csv` | Fig. 11(b) / Sec. 5.5 | System X inter-view hybrid boundary cutoffs (72-view graph) |
| `exp_critical_path.csv` | Fig. 11(c) / Sec. 5.5 | Measured four-view critical-path latency (`L_CP`) and `S_L_CP` |
| `ch3_time_r1.csv` | Fig. 5(a), 5(c) / Sec. 3.5 | R1 lookback age and lookback–rewrite overlap percentages |
