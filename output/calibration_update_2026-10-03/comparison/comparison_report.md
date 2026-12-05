# UV-to-J(NO₂) calibration comparison

Archived linear calibration versus Callum's October 1, 2026 quadratic update. Identical retained hours were paired by unique local-standard timestamps. All noncalibration columns, source provenance, row accounting, coverage, and uncertainty assumptions were verified unchanged. Configuration differs only in the upper provisional SZA QC bound (49.8° → 70°).

Old: `J = UV × (1.538e−4 + 1.951e−6 × SZA)`. New: `J = UV × (1.94990958e−4 − 6.56019924e−7 × SZA + 3.74142627e−8 × SZA²)`.

UV is W/m², SZA is degrees, and J is s⁻¹. With chemistry held fixed, the paired LR change equals the change in the J conversion coefficient.

## Overall and seasonal changes

| Year | Analysis | Group | Hours | Old median LR | New median LR | Median LR shift (%) | Paired change median (%) | Paired p10–p90 (%) |
|---|---|---|---:|---:|---:|---:|---:|---:|
| 2024 | unfiltered | all retained | 758 | 0.547 | 0.578 | 5.643 | 0.079 | -1.811 to 6.069 |
| 2024 | unfiltered | SZA <= 49.8 deg | 508 | 0.512 | 0.507 | -0.978 | -1.069 | -1.868 to 1.015 |
| 2024 | unfiltered | 49.8 < SZA <= 70 deg | 250 | 0.560 | 0.595 | 6.348 | 4.429 | 2.114 to 9.142 |
| 2024 | unfiltered | SZA > 70 deg | 0 | — | — | — | — | — to — |
| 2024 | unfiltered | May–September | 328 | 1.045 | 1.039 | -0.615 | -1.033 | -1.827 to 2.119 |
| 2024 | unfiltered | autumn/winter (Sep–Feb) | 252 | 0.684 | 0.703 | 2.827 | 3.722 | -0.317 to 9.131 |
| 2024 | unfiltered | March–April | 241 | 0.356 | 0.357 | 0.313 | -0.523 | -1.878 to 3.678 |
| 2024 | sr_ci | all retained | 87 | 0.887 | 0.889 | 0.211 | -0.600 | -1.804 to 0.807 |
| 2024 | sr_ci | SZA <= 49.8 deg | 87 | 0.887 | 0.889 | 0.211 | -0.600 | -1.804 to 0.807 |
| 2024 | sr_ci | 49.8 < SZA <= 70 deg | 0 | — | — | — | — | — to — |
| 2024 | sr_ci | SZA > 70 deg | 0 | — | — | — | — | — to — |
| 2024 | sr_ci | May–September | 74 | 0.971 | 0.960 | -1.101 | -1.088 | -1.819 to 0.816 |
| 2024 | sr_ci | autumn/winter (Sep–Feb) | 11 | 1.045 | 1.031 | -1.375 | -0.605 | -1.441 to -0.012 |
| 2024 | sr_ci | March–April | 13 | 0.567 | 0.568 | 0.137 | 0.137 | -0.893 to 0.746 |
| 2025 | unfiltered | all retained | 403 | 1.086 | 1.082 | -0.412 | -0.480 | -1.871 to 4.415 |
| 2025 | unfiltered | SZA <= 49.8 deg | 306 | 1.213 | 1.230 | 1.372 | -1.018 | -1.880 to 1.285 |
| 2025 | unfiltered | 49.8 < SZA <= 70 deg | 97 | 0.730 | 0.755 | 3.366 | 3.915 | 2.013 to 8.160 |
| 2025 | unfiltered | SZA > 70 deg | 0 | — | — | — | — | — to — |
| 2025 | unfiltered | May–September | 239 | 1.291 | 1.301 | 0.726 | -1.011 | -1.881 to 1.982 |
| 2025 | unfiltered | autumn/winter (Sep–Feb) | 130 | 0.952 | 0.943 | -1.001 | 1.478 | -1.771 to 7.968 |
| 2025 | unfiltered | March–April | 114 | 0.969 | 0.987 | 1.881 | 0.379 | -1.795 to 4.223 |
| 2025 | sr_ci | all retained | 44 | 1.480 | 1.459 | -1.441 | -1.395 | -1.884 to 1.512 |
| 2025 | sr_ci | SZA <= 49.8 deg | 44 | 1.480 | 1.459 | -1.441 | -1.395 | -1.884 to 1.512 |
| 2025 | sr_ci | 49.8 < SZA <= 70 deg | 0 | — | — | — | — | — to — |
| 2025 | sr_ci | SZA > 70 deg | 0 | — | — | — | — | — to — |
| 2025 | sr_ci | May–September | 44 | 1.480 | 1.459 | -1.441 | -1.395 | -1.884 to 1.512 |
| 2025 | sr_ci | autumn/winter (Sep–Feb) | 8 | 1.693 | 1.673 | -1.191 | -1.587 | -1.908 to -1.127 |
| 2025 | sr_ci | March–April | 0 | — | — | — | — | — to — |

The shift in a group's median LR differs from the median of individual paired percent changes. Means, monthly values, paired extrema, and all retained-hour pairs are in the accompanying CSVs. The May–September and autumn/winter (September–February) summaries overlap in September; these descriptive groupings are not an independent seasonal test.

## Flag changes

| Year | Analysis | Flag | Old true | New true | False → true | True → false |
|---|---|---|---:|---:|---:|---:|
| 2024 | unfiltered | tuv_sza_extrapolated | 264 | 14 | 0 | 250 |
| 2024 | unfiltered | LR_gt_1p5 | 96 | 96 | 2 | 2 |
| 2024 | unfiltered | LR_gt_2 | 33 | 32 | 0 | 1 |
| 2024 | unfiltered | LR_robustly_gt_1 | 150 | 152 | 4 | 2 |
| 2024 | sr_ci | tuv_sza_extrapolated | 4 | 4 | 0 | 0 |
| 2024 | sr_ci | LR_gt_1p5 | 22 | 22 | 1 | 1 |
| 2024 | sr_ci | LR_gt_2 | 9 | 9 | 0 | 0 |
| 2024 | sr_ci | LR_robustly_gt_1 | 27 | 27 | 0 | 0 |
| 2025 | unfiltered | tuv_sza_extrapolated | 113 | 16 | 0 | 97 |
| 2025 | unfiltered | LR_gt_1p5 | 96 | 93 | 2 | 5 |
| 2025 | unfiltered | LR_gt_2 | 31 | 31 | 1 | 1 |
| 2025 | unfiltered | LR_robustly_gt_1 | 174 | 173 | 1 | 2 |
| 2025 | sr_ci | tuv_sza_extrapolated | 5 | 5 | 0 | 0 |
| 2025 | sr_ci | LR_gt_1p5 | 22 | 20 | 0 | 2 |
| 2025 | sr_ci | LR_gt_2 | 7 | 7 | 1 | 1 |
| 2025 | sr_ci | LR_robustly_gt_1 | 31 | 31 | 0 | 0 |

Extrapolation is a QC annotation and does not remove hours. It includes SZA below 21° as well as above the upper support bound. SZA ≤49.8° therefore includes some observations below the lower support bound.

## Oxidative regime reclassification

| Year | Analysis | Old regime | New regime | Hours |
|---|---|---|---|---:|
| 2024 | unfiltered | 1 <= LR < 1.5 | 1.5 <= LR < 2 | 2 |
| 2024 | unfiltered | 1 <= LR < 1.5 | LR < 1 | 1 |
| 2024 | unfiltered | 1.5 <= LR < 2 | 1 <= LR < 1.5 | 2 |
| 2024 | unfiltered | LR < 1 | 1 <= LR < 1.5 | 4 |
| 2024 | unfiltered | LR >= 2 | 1.5 <= LR < 2 | 1 |
| 2024 | sr_ci | 1 <= LR < 1.5 | 1.5 <= LR < 2 | 1 |
| 2024 | sr_ci | 1.5 <= LR < 2 | 1 <= LR < 1.5 | 1 |
| 2025 | unfiltered | 1 <= LR < 1.5 | 1.5 <= LR < 2 | 2 |
| 2025 | unfiltered | 1 <= LR < 1.5 | LR < 1 | 5 |
| 2025 | unfiltered | 1.5 <= LR < 2 | 1 <= LR < 1.5 | 5 |
| 2025 | unfiltered | 1.5 <= LR < 2 | LR >= 2 | 1 |
| 2025 | unfiltered | LR < 1 | 1 <= LR < 1.5 | 5 |
| 2025 | unfiltered | LR >= 2 | 1.5 <= LR < 2 | 1 |
| 2025 | sr_ci | 1 <= LR < 1.5 | LR < 1 | 1 |
| 2025 | sr_ci | 1.5 <= LR < 2 | 1 <= LR < 1.5 | 2 |
| 2025 | sr_ci | 1.5 <= LR < 2 | LR >= 2 | 1 |
| 2025 | sr_ci | LR >= 2 | 1.5 <= LR < 2 | 1 |

Only changed classifications appear above; the complete transition matrix is in `regime_transitions.csv`. These intervals are descriptive LR classifications, not independent evidence of an atmospheric mechanism.

## Coverage and interpretation limits

- 2024 unfiltered: 758 retained hours; 2024-01-06 12:00:00 through 2024-11-25 12:00:00; no retained observations in months [12].
- 2024 sr_ci: 87 retained hours; 2024-03-08 12:00:00 through 2024-09-27 11:00:00; no retained observations in months [1, 2, 4, 10, 11, 12].
- 2025 unfiltered: 403 retained hours; 2025-01-18 12:00:00 through 2025-09-29 11:00:00; no retained observations in months [10, 11, 12].
- 2025 sr_ci: 44 retained hours; 2025-05-21 10:00:00 through 2025-09-25 12:00:00; no retained observations in months [1, 2, 3, 4, 10, 11, 12].

Annual labels refer to available retained observations, not complete calendar-year coverage. Missing autumn/winter months prevent a complete seasonal assessment. SR/CI is a sensitivity analysis of a restricted subset and should not be pooled with the primary analysis.

The calibration remains provisional. The existing 14.9% total relative LR uncertainty is a partial budget using independence assumptions; monitor-specific AQS QA remains unverified. That budget was preserved and does not quantify the uncertainty of the new polynomial fit. The old/new difference is a deterministic calibration sensitivity, not a confidence interval or statistical significance test. ROx-equivalent and inferred HO2 diagnostics inherit this change and remain conditional diagnostics.

![Monthly LR calibration comparison](monthly_lr_calibration_comparison.png)
