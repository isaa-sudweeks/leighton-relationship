#!/usr/bin/env python3
"""Compare archived linear and regenerated quadratic annual calibration outputs.

Run from the repository root after regenerating all four output directories:
    python scripts/compare_calibration_outputs.py

Source snapshots and analysis directories are read only. Results go to the
calibration update's comparison directory, configurable with command-line flags.
"""
from __future__ import annotations

import argparse
import json
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd

TIMESTAMP = "datetime_local_standard"
CALIBRATION_COLUMNS = {
    "J", "j_conversion_coefficient_m2_w_s", "j_calibration_method",
    "tuv_sza_within_provisional_qc_range",
    "tuv_sza_outside_provisional_qc_range", "tuv_sza_extrapolated",
    "tuv_sza_range_basis", "LR", "log10_LR", "P_total_molecules_cm3_s",
    "P_excess_molecules_cm3_s", "fractional_excess_oxidation",
    "ROx_equiv_molecules_cm3", "HO2_inferred_signed_molecules_cm3",
    "HO2_inferred_molecules_cm3", "LR_gt_1p5", "LR_gt_2",
    "LR_quantified_absolute_uncertainty", "LR_robustly_gt_1",
    "oxidative_regime",
}
FLAGS = [
    "tuv_sza_extrapolated", "LR_gt_1p5", "LR_gt_2", "LR_robustly_gt_1",
]


def read_table(directory: Path, pattern: str) -> pd.DataFrame:
    """Load one table with unique, sorted local-standard observation keys."""
    paths = list(directory.glob(pattern))
    if len(paths) != 1:
        raise ValueError(f"Expected one {pattern} in {directory}; found {len(paths)}")
    data = pd.read_parquet(paths[0])
    data[TIMESTAMP] = pd.to_datetime(data[TIMESTAMP], errors="raise")
    if data[TIMESTAMP].isna().any() or data[TIMESTAMP].duplicated().any():
        raise AssertionError(f"Missing or duplicate retained timestamps in {paths[0]}")
    return data.set_index(TIMESTAMP).sort_index()


def validate_pair(old: pd.DataFrame, new: pd.DataFrame, label: str) -> int:
    """Require identical keys/schema and exact noncalibration values."""
    pd.testing.assert_index_equal(old.index, new.index, obj=f"{label} retained hours")
    if set(old.columns) != set(new.columns):
        raise AssertionError(f"{label} schema changed: {set(old) ^ set(new)}")
    invariant = sorted(set(old.columns) - CALIBRATION_COLUMNS)
    pd.testing.assert_frame_equal(
        old[invariant], new[invariant], check_exact=True,
        obj=f"{label} noncalibration columns",
    )
    return len(invariant)


def relative_shift(new_value: float, old_value: float) -> float:
    return 100.0 * (new_value / old_value - 1.0) if old_value != 0 else np.nan


def statistics(old: pd.Series, new: pd.Series) -> dict:
    old_values = old.to_numpy(dtype=float, na_value=np.nan)
    new_values = new.to_numpy(dtype=float, na_value=np.nan)
    valid = np.isfinite(old_values) & np.isfinite(new_values)
    old_values, new_values = old_values[valid], new_values[valid]
    paired = 100.0 * (new_values / old_values - 1.0)
    if not len(paired):
        return {"count": 0, **{key: np.nan for key in (
            "old_mean_lr", "new_mean_lr", "mean_lr_shift_percent",
            "old_median_lr", "new_median_lr", "median_lr_shift_percent",
            "paired_percent_mean", "paired_percent_median", "paired_percent_p10",
            "paired_percent_p90", "paired_percent_min", "paired_percent_max",
        )}}
    old_mean, new_mean = float(old_values.mean()), float(new_values.mean())
    old_median, new_median = float(np.median(old_values)), float(np.median(new_values))
    return {
        "count": len(paired), "old_mean_lr": old_mean, "new_mean_lr": new_mean,
        "mean_lr_shift_percent": relative_shift(new_mean, old_mean),
        "old_median_lr": old_median, "new_median_lr": new_median,
        "median_lr_shift_percent": relative_shift(new_median, old_median),
        "paired_percent_mean": float(paired.mean()),
        "paired_percent_median": float(np.median(paired)),
        "paired_percent_p10": float(np.quantile(paired, .1)),
        "paired_percent_p90": float(np.quantile(paired, .9)),
        "paired_percent_min": float(paired.min()),
        "paired_percent_max": float(paired.max()),
    }


def plot_monthly(monthly: pd.DataFrame, path: Path) -> None:
    """Export old and new monthly medians for each year and analysis mode."""
    plt.rcParams.update({"font.size": 9, "axes.spines.top": False,
                         "axes.spines.right": False, "pdf.fonttype": 42})
    fig, axes = plt.subplots(2, 2, figsize=(10, 6.5), sharex=True)
    for ax, (year, mode) in zip(axes.flat,
                              [(2024, "unfiltered"), (2024, "sr_ci"),
                               (2025, "unfiltered"), (2025, "sr_ci")]):
        frame = monthly.loc[(monthly.year == year) & (monthly.mode_name == mode)]
        ax.plot(frame.month, frame.old_median_lr, "o--", color="#777777",
                label="Linear calibration", markersize=3)
        ax.plot(frame.month, frame.new_median_lr, "o-", color="#17648c",
                label="Quadratic calibration", markersize=3)
        ax.axhline(1, color="#bbbbbb", lw=.8)
        ax.set_title(f"{year}: {'primary unfiltered' if mode == 'unfiltered' else 'SR/CI sensitivity'}")
        ax.set_ylabel("Monthly median LR")
        ax.set_xticks(range(1, 13), list("JFMAMJJASOND"))
        ax.grid(axis="y", alpha=.2)
    axes[0, 0].legend(frameon=False, fontsize=8)
    for ax in axes[1]:
        ax.set_xlabel("Month (missing medians mean no retained observations)")
    fig.suptitle("Effect of the revised UV-to-J(NO₂) calibration", fontsize=12)
    fig.tight_layout(rect=(0, 0, 1, .96))
    fig.savefig(path.with_suffix(".png"), dpi=300)
    fig.savefig(path.with_suffix(".pdf"))
    plt.close(fig)


def display(value: float) -> str:
    return "—" if pd.isna(value) else f"{value:.3f}"


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--archive-root", type=Path,
                        default=Path("output/calibration_update_2026-10-03/archive"))
    parser.add_argument("--new-root", type=Path, default=Path("output"))
    parser.add_argument("--output-dir", type=Path,
                        default=Path("output/calibration_update_2026-10-03/comparison"))
    args = parser.parse_args()
    monthly_rows, grouped_rows, flag_rows, transitions, checks = [], [], [], [], []
    paired_tables = []
    coverage = []
    for year in (2024, 2025):
        for mode in ("unfiltered", "sr_ci"):
            name = f"leighton_analysis_{year}_{mode}"
            old_dir, new_dir = args.archive_root / name, args.new_root / name
            old_summary = json.loads((old_dir / "summary.json").read_text())
            new_summary = json.loads((new_dir / "summary.json").read_text())
            old_config, new_config = old_summary["configuration"].copy(), new_summary["configuration"].copy()
            old_bound, new_bound = old_config.pop("tuv_qc_sza_max_deg"), new_config.pop("tuv_qc_sza_max_deg")
            if old_config != new_config or old_bound != 49.8 or new_bound != 70.0:
                raise AssertionError(f"{name}: unexpected configuration changes")
            for key in ("row_accounting", "coverage", "source_provenance", "uncertainty"):
                if old_summary[key] != new_summary[key]:
                    raise AssertionError(f"{name}: {key} changed")
            old = read_table(old_dir, "leighton_ratio_*.parquet")
            new = read_table(new_dir, "leighton_ratio_*.parquet")
            old_diag = read_table(old_dir, "hourly_diagnostics_*.parquet")
            new_diag = read_table(new_dir, "hourly_diagnostics_*.parquet")
            unchanged = validate_pair(old, new, name)
            unchanged_diag = validate_pair(old_diag, new_diag, name + " diagnostics")
            pd.testing.assert_index_equal(new.index, new_diag.index)
            if not old.j_calibration_method.eq("provisional_tuv_sza_linear").all():
                raise AssertionError(f"{name}: archive does not use linear calibration")
            if not new.j_calibration_method.eq("provisional_tuv_sza_quadratic").all():
                raise AssertionError(f"{name}: regenerated results do not use quadratic calibration")
            old_coeff = 1.538e-4 + 1.951e-6 * old.solar_zenith_angle_deg
            new_coeff = (1.94990958e-4 - 6.56019924e-7 * new.solar_zenith_angle_deg
                         + 3.74142627e-8 * new.solar_zenith_angle_deg ** 2)
            for frame, coefficient in ((old, old_coeff), (new, new_coeff)):
                np.testing.assert_allclose(frame.J, frame.UV * coefficient, rtol=1e-12)
            np.testing.assert_allclose(new.LR.to_numpy(dtype=float) / old.LR.to_numpy(dtype=float),
                                       new_coeff / old_coeff, rtol=1e-12)
            checks.append({"year": year, "mode_name": mode, "retained_rows": len(new),
                           "unchanged_analysis_columns": unchanged,
                           "unchanged_diagnostics_columns": unchanged_diag,
                           "identical_retained_timestamps": True,
                           "identical_configuration_except_sza_max": True,
                           "identical_row_accounting_coverage_provenance_uncertainty": True,
                           "lr_change_matches_calibration_coefficient_ratio": True})
            for month in range(1, 13):
                mask = old.index.month == month
                monthly_rows.append({"year": year, "mode_name": mode, "month": month,
                                     **statistics(old.loc[mask, "LR"], new.loc[mask, "LR"])})
            sza = old.solar_zenith_angle_deg
            groups = {"all retained": np.ones(len(old), dtype=bool),
                      "SZA <= 49.8 deg": sza.le(49.8),
                      "49.8 < SZA <= 70 deg": sza.gt(49.8) & sza.le(70),
                      "SZA > 70 deg": sza.gt(70),
                      "May–September": old.index.month.isin([5, 6, 7, 8, 9]),
                      "autumn/winter (Sep–Feb)": old.index.month.isin([9, 10, 11, 12, 1, 2]),
                      "March–April": old.index.month.isin([3, 4])}
            for group, mask in groups.items():
                grouped_rows.append({"year": year, "mode_name": mode, "group": group,
                                     **statistics(old.loc[mask, "LR"], new.loc[mask, "LR"])})
            for flag in FLAGS:
                before, after = old[flag].astype(bool), new[flag].astype(bool)
                flag_rows.append({"year": year, "mode_name": mode, "flag": flag,
                                  "old_true": int(before.sum()), "new_true": int(after.sum()),
                                  "false_to_true": int((~before & after).sum()),
                                  "true_to_false": int((before & ~after).sum())})
            before_regime = old_diag.oxidative_regime.astype("string").fillna("unclassified")
            after_regime = new_diag.oxidative_regime.astype("string").fillna("unclassified")
            cross = pd.crosstab(before_regime, after_regime)
            for before in cross.index:
                for after in cross.columns:
                    transitions.append({"year": year, "mode_name": mode,
                                        "old_regime": before, "new_regime": after,
                                        "count": int(cross.loc[before, after])})
            paired = pd.DataFrame({"year": year, "mode_name": mode,
                                   "solar_zenith_angle_deg": sza,
                                   "old_lr": old.LR, "new_lr": new.LR,
                                   "paired_lr_change_percent": 100 * (new.LR / old.LR - 1),
                                   "old_extrapolated": old.tuv_sza_extrapolated,
                                   "new_extrapolated": new.tuv_sza_extrapolated,
                                   "old_regime": before_regime, "new_regime": after_regime})
            paired_tables.append(paired.reset_index())
            coverage.append(f"- {year} {mode}: {len(new):,} retained hours; "
                            f"{new_summary['coverage']['analysis_min_timestamp']} through "
                            f"{new_summary['coverage']['analysis_max_timestamp']}; no retained observations in months "
                            f"{new_summary['coverage']['months_without_retained_observations']}.")
    args.output_dir.mkdir(parents=True, exist_ok=True)
    monthly = pd.DataFrame(monthly_rows)
    groups = pd.DataFrame(grouped_rows)
    flags = pd.DataFrame(flag_rows)
    for filename, data in [("monthly_lr_comparison.csv", monthly),
                           ("grouped_lr_comparison.csv", groups),
                           ("flag_changes.csv", flags),
                           ("regime_transitions.csv", pd.DataFrame(transitions)),
                           ("paired_hourly_changes.csv", pd.concat(paired_tables, ignore_index=True))]:
        data.to_csv(args.output_dir / filename, index=False)
    (args.output_dir / "validation.json").write_text(json.dumps(checks, indent=2) + "\n")
    plot_monthly(monthly, args.output_dir / "monthly_lr_calibration_comparison")
    report = ["# UV-to-J(NO₂) calibration comparison", "",
              "Archived linear calibration versus Callum's October 1, 2026 quadratic update. "
              "Identical retained hours were paired by unique local-standard timestamps. "
              "All noncalibration columns, source provenance, row accounting, coverage, and uncertainty assumptions "
              "were verified unchanged. Configuration differs only in the upper provisional SZA QC bound (49.8° → 70°).",
              "", "Old: `J = UV × (1.538e−4 + 1.951e−6 × SZA)`. "
              "New: `J = UV × (1.94990958e−4 − 6.56019924e−7 × SZA + 3.74142627e−8 × SZA²)`.",
              "", "UV is W/m², SZA is degrees, and J is s⁻¹. With chemistry held fixed, "
              "the paired LR change equals the change in the J conversion coefficient.",
                            "", "## Overall and seasonal changes", "",
              "| Year | Analysis | Group | Hours | Old median LR | New median LR | Median LR shift (%) | Paired change median (%) | Paired p10–p90 (%) |",
              "|---|---|---|---:|---:|---:|---:|---:|---:|"]
    for row in groups.itertuples():
        report.append(f"| {row.year} | {row.mode_name} | {row.group} | {row.count} | "
                      f"{display(row.old_median_lr)} | {display(row.new_median_lr)} | "
                      f"{display(row.median_lr_shift_percent)} | {display(row.paired_percent_median)} | "
                      f"{display(row.paired_percent_p10)} to {display(row.paired_percent_p90)} |")
    report.extend(["", "The shift in a group's median LR differs from the median of individual paired percent changes. "
                   "Means, monthly values, paired extrema, and all retained-hour pairs are in the accompanying CSVs. "
                   "The May–September and autumn/winter (September–February) summaries overlap in September; "
                   "these descriptive groupings are not an independent seasonal test.",
                   "", "## Flag changes", "",
                   "| Year | Analysis | Flag | Old true | New true | False → true | True → false |",
                   "|---|---|---|---:|---:|---:|---:|"])
    for row in flags.itertuples():
        report.append(f"| {row.year} | {row.mode_name} | {row.flag} | {row.old_true} | "
                      f"{row.new_true} | {row.false_to_true} | {row.true_to_false} |")
    report.extend(["", "Extrapolation is a QC annotation and does not remove hours. "
                   "It includes SZA below 21° as well as above the upper support bound. "
                   "SZA ≤49.8° therefore includes some observations below the lower support bound.",
                   "", "## Oxidative regime reclassification", "",
                   "| Year | Analysis | Old regime | New regime | Hours |",
                   "|---|---|---|---|---:|"])
    for row in transitions:
        if row["count"] and row["old_regime"] != row["new_regime"]:
            report.append(f"| {row['year']} | {row['mode_name']} | {row['old_regime']} | "
                          f"{row['new_regime']} | {row['count']} |")
    report.extend(["", "Only changed classifications appear above; the complete transition matrix is in "
                   "`regime_transitions.csv`. These intervals are descriptive LR classifications, "
                   "not independent evidence of an atmospheric mechanism.",
                   "", "## Coverage and interpretation limits", "", *coverage, "",
                   "Annual labels refer to available retained observations, not complete calendar-year coverage. "
                   "Missing autumn/winter months prevent a complete seasonal assessment. "
                   "SR/CI is a sensitivity analysis of a restricted subset and should not be pooled with the primary analysis.",
                   "", "The calibration remains provisional. The existing 14.9% total relative LR uncertainty "
                   "is a partial budget using independence assumptions; monitor-specific AQS QA remains unverified. "
                   "That budget was preserved and does not quantify the uncertainty of the new polynomial fit. "
                   "The old/new difference is a deterministic calibration sensitivity, not a confidence interval "
                   "or statistical significance test. ROx-equivalent and inferred HO2 diagnostics inherit this change "
                   "and remain conditional diagnostics.",
                   "", "![Monthly LR calibration comparison](monthly_lr_calibration_comparison.png)", ""])
    (args.output_dir / "comparison_report.md").write_text("\n".join(report))
    print(f"Validated all four pairs; comparison artifacts written to {args.output_dir}")


if __name__ == "__main__":
    main()
