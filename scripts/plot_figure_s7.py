"""Plot the primary annual positive-excess equivalent RO2 diagnostics."""

from __future__ import annotations

import argparse
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.dates as mdates
import matplotlib.pyplot as plt
from matplotlib.colors import Normalize
import pandas as pd


def plot_figure_s7(analysis_root: Path, output_dir: Path) -> None:
    """Write the two-panel figure using one LR color scale for both years."""
    timestamp = "datetime_local_standard"
    equivalent_ro2 = "ROx_equiv_molecules_cm3"
    annual_data = {}
    for year in (2024, 2025):
        path = (
            analysis_root / f"leighton_analysis_{year}_unfiltered"
            / f"hourly_diagnostics_{year}_available_observations.parquet"
        )
        data = pd.read_parquet(path, columns=[timestamp, equivalent_ro2, "LR"])
        annual_data[year] = data.loc[data[equivalent_ro2].gt(0)]

    maximum_lr = max(data["LR"].max() for data in annual_data.values())
    scale = Normalize(vmin=1, vmax=maximum_lr)
    fig, axes = plt.subplots(2, 1, figsize=(8.5, 6.5), layout="constrained")
    for axis, (year, data), panel in zip(axes, annual_data.items(), ("A", "B")):
        points = axis.scatter(
            data[timestamp], data[equivalent_ro2] / 1e9,
            c=data["LR"], norm=scale, cmap="viridis", s=11, linewidths=0,
        )
        axis.set_title(f"({panel}) {year}", loc="left", fontweight="bold")
        axis.set_xlabel("Month (local standard time)")
        axis.set_ylabel(r"Equivalent RO$_2$ ($10^9$ molecules cm$^{-3}$)")
        axis.set_ylim(bottom=0)
        first_month = data[timestamp].min().to_period("M")
        last_month = data[timestamp].max().to_period("M")
        axis.set_xlim(first_month.start_time, last_month.end_time)
        axis.xaxis.set_major_locator(mdates.MonthLocator())
        axis.xaxis.set_major_formatter(mdates.DateFormatter("%b"))
        axis.spines[["top", "right"]].set_visible(False)
    fig.colorbar(points, ax=axes, pad=0.02, label="Leighton ratio")
    output_dir.mkdir(parents=True, exist_ok=True)
    fig.savefig(output_dir / "figure_s7_equivalent_ro2.pdf")
    fig.savefig(output_dir / "figure_s7_equivalent_ro2.png", dpi=300)
    plt.close(fig)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--analysis-root", type=Path, default=Path("output"))
    parser.add_argument(
        "--output-dir", type=Path, default=Path("output/manuscript_figures")
    )
    args = parser.parse_args()
    plot_figure_s7(args.analysis_root, args.output_dir)


if __name__ == "__main__":
    main()
