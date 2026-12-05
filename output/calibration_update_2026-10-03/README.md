# Callum calibration update — October 3, 2026

This directory records the October calibration comparison and its original
14.9% uncertainty. To reproduce that comparison, run the commands below
from the quadratic-calibration commit (`5d4472d`). The current annual outputs use the
November manuscript's 31.6% uncertainty.

Applied the exact quadratic in Callum's October 1 email. Source data, filtering,
UV alignment, kinetics, and provisional 14.9% relative LR uncertainty are unchanged.
SZA support is now inclusive 21–70 degrees; extrapolated rows remain retained.

Each annual ZIP contains that year's complete primary and SR/CI outputs,
SHA-256 manifest, the comparison report/CSVs/PNG/PDF, input provenance, and
updated source files. ZIP entry paths and manifest paths are repository-relative.
The previous outputs remain locally archived with hashes under `archive/`.

Validation: all 64 unit tests passed; independent review found no issues;
exact retained timestamps, noncalibration columns, accounting, coverage,
source provenance and uncertainty assumptions match the archived outputs.
The paired LR ratio equals the ratio of the new and old conversion coefficients.

See `comparison/comparison_report.md` for monthly and SZA/season effects.
Annual outputs are available-observation analyses with incomplete retained-month
coverage. The 14.9% uncertainty is partial/provisional; monitor-specific QA remains
unverified. No new chemistry interpretation or corrected-LR definition is asserted.
Final journal figure formatting awaits Callum's figure/journal selection.

October rerun commands (snapshot repository root):

```sh
python leighton_relationship_analysis.py --year 2024 --full-year --output-dir output/leighton_analysis_2024_unfiltered
python leighton_relationship_analysis.py --year 2024 --full-year --apply-sr-ci --ci-history output/leighton_audit_followup_2026-07-28/full_available_ci_history_air_shed_5.parquet --output-dir output/leighton_analysis_2024_sr_ci
python leighton_relationship_analysis.py --year 2025 --full-year --output-dir output/leighton_analysis_2025_unfiltered
python leighton_relationship_analysis.py --year 2025 --full-year --apply-sr-ci --ci-history output/leighton_audit_followup_2026-07-28/full_available_ci_history_air_shed_5.parquet --output-dir output/leighton_analysis_2025_sr_ci
python scripts/compare_calibration_outputs.py
```
