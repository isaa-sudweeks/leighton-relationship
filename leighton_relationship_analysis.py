"""Reproducible Hawthorne Leighton-ratio analysis.

This script replaces the archived calculation notebook. It loads the typed,
POC-resolved AQS analysis table, joins the Hawthorne UV series, performs the
same kinetic and concentration calculations, and exports reviewed figures and
processed data.

The J(NO2) calculation uses Callum Flowerday's provisional NCAR TUV transfer
function from the August 14 and August 18, 2026 implementation emails. The
fixed pressure remains an independently unvalidated scientific assumption.
"""

from __future__ import annotations

import argparse
from dataclasses import dataclass, replace
import json
from pathlib import Path
from typing import Literal

import matplotlib

matplotlib.use("Agg")
import matplotlib.dates as mdates
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd

from condition_statistics import generate_condition_report
from lr_uncertainty import (
    LR_UNCERTAINTY_SOURCE,
    PROVISIONAL_LR_RELATIVE_UNCERTAINTIES,
    PROVISIONAL_TOTAL_LR_RELATIVE_UNCERTAINTY,
    add_quantified_lr_uncertainty,
    combine_independent_relative_uncertainties,
)
from oxidative_regimes import (
    OXIDATIVE_REGIME_LABELS,
    OXIDATIVE_REGIME_VARIABLE_UNITS,
    classify_oxidative_regime,
    summarize_oxidative_regimes,
)
from sr_ci_filter import apply_sr_ci_filters


DEFAULT_AQS_PATH = Path(
    "data/downloads/Hawthorne/20240101_20260728_20260729T004631Z/"
    "aqs_analysis_ready.parquet"
)
DEFAULT_UV_PATH = Path("data/UV Data/UV Data All Time HW LP RB.csv")
DEFAULT_OUTPUT_DIR = Path("output/leighton_analysis")
PM25_AQS_PARAMETER_CODES = ("88101", "88502")

# JPL Evaluation 20 expressions confirmed by Callum Flowerday's September 16,
# 2026 email (cm3 molecule-1 s-1, with temperature in kelvin).
JPL_NO_O3_PREFACTOR = 3.0e-12
JPL_NO_O3_ACTIVATION_OVER_R_K = 1500.0
JPL_NO_O3_SOURCE = (
    "JPL Evaluation 20, confirmed by Callum Flowerday 2026-09-16 email"
)
JPL_HO2_NO_PREFACTOR = 3.44e-12
JPL_HO2_NO_ACTIVATION_OVER_R_K = 260.0
GENERIC_RO2_NO_PREFACTOR = 2.7e-12
GENERIC_RO2_NO_ACTIVATION_OVER_R_K = 360.0
PRESSURE_PA = 87_000.0
BOLTZMANN_J_PER_K = 1.380649e-23
F298 = 1.07
G_TEMPERATURE = 130.0
LANGLEY_PER_MINUTE_TO_W_M2 = 41_840.0 / 60.0

# Provisional state-UV transfer function from Callum Flowerday's October 1,
# 2026 email. This quadratic replaces the previous complete linear transfer
# function. UV is in W m^-2, solar zenith angle is in degrees, and J(NO2) is
# in s^-1. The reported approximately 0.5% fit agreement is not an uncertainty
# budget and does not replace the provisional total LR uncertainty.
TUV_SZA_INTERCEPT_M2_W_S = 1.94990958e-4
TUV_SZA_SLOPE_M2_W_S_DEG = -6.56019924e-7
TUV_SZA_QUADRATIC_M2_W_S_DEG2 = 3.74142627e-8
J_CALIBRATION_SOURCE = (
    "Callum Flowerday 2026-10-01 email, RE: Leighton Relationship Update"
)
# The six original May 21, 2025 NCAR TUV calculations were extended with five
# points at 50, 55, 60, 65, and 70 degrees. These support bounds do not make
# the function a universal instrument calibration.
DEFAULT_TUV_QC_SZA_MIN_DEG = 21.0
DEFAULT_TUV_QC_SZA_MAX_DEG = 70.0

# Hawthorne AQS site 49-035-3006 coordinates from the source AQS snapshot.
HAWTHORNE_LATITUDE_DEG = 40.736389
HAWTHORNE_LONGITUDE_DEG = -111.872222

REQUIRED_MEASUREMENTS = ["UV", "NO", "NO2", "O3", "Temp"]
EXPECTED_POCS = {"NO": 2, "NO2": 3, "O3": 1, "SR": 1, "Temp": 1}
NO_SENSITIVITY_THRESHOLDS_PPB = (0.0, 0.05, 0.10, 0.20, 0.50, 1.0)
DIAGNOSTIC_COLUMNS = [
    "datetime_local_standard",
    "datetime_utc",
    "NO",
    "NO2",
    "O3",
    "NOx",
    "UV",
    "SR_W_m2",
    "J",
    "solar_zenith_angle_deg",
    "Temp",
    "clearing_index",
    "LR",
    "oxidative_regime",
    "log10_LR",
    "k_no_o3_cm3_molecule_s",
    "P_o3_molecules_cm3_s",
    "P_total_molecules_cm3_s",
    "P_excess_molecules_cm3_s",
    "fractional_excess_oxidation",
    "k_ro2_no_cm3_molecule_s",
    "ROx_equiv_molecules_cm3",
    "k_ho2_no_cm3_molecule_s",
    "HO2_inferred_signed_molecules_cm3",
    "HO2_inferred_molecules_cm3",
    "LR_gt_1p5",
    "LR_gt_2",
    "LR_robustly_gt_1",
]


def summarize_aqs_source_provenance(aqs_path: Path) -> dict[str, object]:
    """Summarize source coverage without inferring unavailable measurements."""

    manifest_path = aqs_path.parent / "manifest.json"
    provenance: dict[str, object] = {
        "analysis_source_path": str(aqs_path),
        "manifest_path": str(manifest_path),
        "manifest_status": "unavailable",
        "monitor_specific_aqs_qa": {
            "status": "not_retrieved_unverified",
            "note": (
                "Monitor-specific AQS QA and uncertainty records were not "
                "retrieved for this analysis."
            ),
        },
    }
    if not manifest_path.is_file():
        provenance["smoke_indicator"] = {
            "status": "not_assessed_source_manifest_unavailable",
            "added_to_diagnostics": False,
        }
        return provenance

    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    requested_codes = sorted(
        str(code) for code in manifest.get("parameter_codes", [])
    )
    returned_codes = sorted(
        str(code) for code in manifest.get("returned_parameter_codes", [])
    )
    requested_pm25_codes = sorted(
        set(requested_codes).intersection(PM25_AQS_PARAMETER_CODES)
    )
    available_pm25_codes = sorted(
        set(returned_codes).intersection(PM25_AQS_PARAMETER_CODES)
    )
    if available_pm25_codes:
        smoke_status = "pm25_available"
        smoke_note = "PM2.5 is present in the source but is not incorporated."
    elif requested_pm25_codes:
        smoke_status = "pm25_requested_but_not_returned"
        smoke_note = (
            "PM2.5 was requested but is absent from the returned source "
            "snapshot; site-level availability was not otherwise assessed."
        )
    else:
        smoke_status = "pm25_not_requested_not_assessed"
        smoke_note = (
            "PM2.5 was not requested for this source snapshot, so its "
            "site-level availability has not been assessed. No returned "
            "variable is designated as another defensible smoke indicator."
        )
    provenance.update(
        {
            "manifest_status": "available",
            "download_id": manifest.get("download_id"),
            "requested_parameter_codes": requested_codes,
            "returned_parameter_codes": returned_codes,
            "missing_parameter_codes": [
                str(code) for code in manifest.get("missing_parameter_codes", [])
            ],
            "smoke_indicator": {
                "status": smoke_status,
                "added_to_diagnostics": False,
                "pm25_parameter_codes": list(PM25_AQS_PARAMETER_CODES),
                "requested_pm25_parameter_codes": requested_pm25_codes,
                "available_pm25_parameter_codes": available_pm25_codes,
                "note": smoke_note,
            },
        }
    )
    return provenance


@dataclass(frozen=True)
class AnalysisConfig:
    year: int = 2025
    month: int | None = 5
    minimum_uv: float = 10.0
    daytime_start: str = "10:00"
    daytime_end: str = "16:00"
    minimum_no_ppb: float = 0.20
    minimum_no_operator: Literal[">", ">="] = ">"
    site_latitude_deg: float = HAWTHORNE_LATITUDE_DEG
    site_longitude_deg: float = HAWTHORNE_LONGITUDE_DEG
    apply_sr_ci: bool = False
    sr_threshold_w_m2: float = 710.0
    clearing_index_threshold: int = 1000
    target_airshed: str = "Northern Wasatch Front"
    uv_hour_shift: int | None = None
    uv_alignment_max_shift: int = 3
    tuv_qc_sza_min_deg: float = DEFAULT_TUV_QC_SZA_MIN_DEG
    tuv_qc_sza_max_deg: float = DEFAULT_TUV_QC_SZA_MAX_DEG
    ci_history_path: Path | None = None

    def __post_init__(self) -> None:
        if self.tuv_qc_sza_min_deg > self.tuv_qc_sza_max_deg:
            raise ValueError("TUV SZA QC minimum must not exceed maximum")


def period_label(config: AnalysisConfig) -> str:
    """Return a stable label for a monthly or full-year run."""

    return (
        f"{config.year}-{config.month:02d}"
        if config.month is not None
        else f"{config.year} available observations"
    )


def calculate_solar_zenith_angle(
    datetime_utc: pd.Series,
    latitude_deg: float,
    longitude_deg: float,
) -> pd.Series:
    """Calculate solar zenith angle with the NOAA solar equations."""
    timestamps = pd.to_datetime(datetime_utc, utc=True, errors="coerce")
    if timestamps.isna().any():
        raise ValueError("SZA calculation requires valid UTC timestamps")

    day_of_year = timestamps.dt.dayofyear.to_numpy(dtype=float)
    fractional_hour = (
        timestamps.dt.hour.to_numpy(dtype=float)
        + timestamps.dt.minute.to_numpy(dtype=float) / 60.0
        + timestamps.dt.second.to_numpy(dtype=float) / 3600.0
    )
    fractional_year = (
        2.0
        * np.pi
        / 365.0
        * (day_of_year - 1.0 + (fractional_hour - 12.0) / 24.0)
    )
    equation_of_time_minutes = 229.18 * (
        0.000075
        + 0.001868 * np.cos(fractional_year)
        - 0.032077 * np.sin(fractional_year)
        - 0.014615 * np.cos(2.0 * fractional_year)
        - 0.040849 * np.sin(2.0 * fractional_year)
    )
    declination_rad = (
        0.006918
        - 0.399912 * np.cos(fractional_year)
        + 0.070257 * np.sin(fractional_year)
        - 0.006758 * np.cos(2.0 * fractional_year)
        + 0.000907 * np.sin(2.0 * fractional_year)
        - 0.002697 * np.cos(3.0 * fractional_year)
        + 0.00148 * np.sin(3.0 * fractional_year)
    )
    true_solar_time_minutes = np.mod(
        fractional_hour * 60.0
        + equation_of_time_minutes
        + 4.0 * longitude_deg,
        1440.0,
    )
    hour_angle_rad = np.deg2rad(true_solar_time_minutes / 4.0 - 180.0)
    latitude_rad = np.deg2rad(latitude_deg)
    cosine_zenith = (
        np.sin(latitude_rad) * np.sin(declination_rad)
        + np.cos(latitude_rad)
        * np.cos(declination_rad)
        * np.cos(hour_angle_rad)
    )
    zenith_deg = np.rad2deg(np.arccos(np.clip(cosine_zenith, -1.0, 1.0)))
    return pd.Series(zenith_deg, index=datetime_utc.index, dtype=float)


def calculate_tuv_j_no2(
    uv_w_m2: pd.Series,
    solar_zenith_angle_deg: pd.Series,
) -> tuple[pd.Series, pd.Series]:
    """Apply Callum's provisional quadratic SZA-dependent TUV transfer function."""
    coefficient = (
        TUV_SZA_INTERCEPT_M2_W_S
        + TUV_SZA_SLOPE_M2_W_S_DEG * solar_zenith_angle_deg
        + TUV_SZA_QUADRATIC_M2_W_S_DEG2 * solar_zenith_angle_deg**2
    )
    return coefficient * uv_w_m2, coefficient


def evaluate_uv_alignment(
    aqs: pd.DataFrame,
    uv: pd.DataFrame,
    config: AnalysisConfig,
) -> tuple[int, list[dict[str, float | int]]]:
    """Select the UV clock shift that best agrees with collocated AQS SR.

    A shift is applied to the UV timestamp before matching it to AQS local
    standard time. For example, -1 maps a UV value stamped 13:00 to the AQS
    row stamped 12:00. The automatic choice maximizes the Pearson correlation
    between UV and collocated solar radiation for the requested month.
    """
    period_mask = aqs["datetime_local_standard"].dt.year == config.year
    if config.month is not None:
        period_mask &= aqs["datetime_local_standard"].dt.month == config.month
    period = aqs.loc[period_mask]
    diagnostics: list[dict[str, float | int]] = []
    shifts = (
        [config.uv_hour_shift]
        if config.uv_hour_shift is not None
        else range(-config.uv_alignment_max_shift, config.uv_alignment_max_shift + 1)
    )
    for shift in shifts:
        shifted = uv.copy()
        shifted["datetime_local_standard"] = (
            shifted["uv_datetime"] + pd.to_timedelta(int(shift), unit="h")
        )
        paired = period.merge(
            shifted[["datetime_local_standard", "UV"]],
            on="datetime_local_standard",
            how="inner",
        ).dropna(subset=["UV", "SR"])
        correlation = paired["UV"].corr(paired["SR"])
        diagnostics.append(
            {
                "shift_hours": int(shift),
                "paired_rows": int(len(paired)),
                "uv_sr_pearson_r": (
                    float(correlation) if pd.notna(correlation) else float("nan")
                ),
            }
        )

    usable = [
        row
        for row in diagnostics
        if row["paired_rows"] >= 24 and np.isfinite(row["uv_sr_pearson_r"])
    ]
    if not usable:
        raise ValueError(
            "Insufficient paired UV and AQS solar-radiation data to align timestamps"
        )
    selected = max(usable, key=lambda row: row["uv_sr_pearson_r"])
    return int(selected["shift_hours"]), diagnostics


def load_selected_measurements(
    aqs_path: Path,
    uv_path: Path,
    config: AnalysisConfig,
    apply_primary_no_filter: bool = True,
) -> tuple[pd.DataFrame, dict[str, object]]:
    """Load selected POCs, join UV, and apply declared analysis filters."""
    aqs = pd.read_parquet(aqs_path)
    if aqs["datetime_utc"].duplicated().any():
        raise ValueError("AQS analysis table contains duplicate UTC timestamps")

    for parameter, expected_poc in EXPECTED_POCS.items():
        column = f"{parameter}_poc"
        observed = set(aqs[column].dropna().astype(int).unique())
        if observed != {expected_poc}:
            raise ValueError(
                f"{parameter} expected POC {expected_poc}, observed {sorted(observed)}"
            )

    aqs["datetime_utc"] = pd.to_datetime(aqs["datetime_utc"], utc=True)
    aqs["datetime_local_standard"] = pd.to_datetime(
        aqs["datetime_local_standard"]
    )
    aqs_period = aqs.loc[aqs["datetime_local_standard"].dt.year == config.year]
    uv = pd.read_csv(uv_path)
    uv = uv.rename(columns={uv.columns[0]: "uv_datetime", "HW": "UV"})
    uv["uv_datetime"] = pd.to_datetime(
        uv["uv_datetime"], format="mixed", errors="coerce"
    )
    uv = uv[["uv_datetime", "UV"]].dropna(subset=["uv_datetime"])

    accounting = {
        "aqs_rows": len(aqs),
        "aqs_year_rows": len(aqs_period),
        "aqs_year_min_timestamp": (
            str(aqs_period["datetime_local_standard"].min())
            if not aqs_period.empty
            else None
        ),
        "aqs_year_max_timestamp": (
            str(aqs_period["datetime_local_standard"].max())
            if not aqs_period.empty
            else None
        ),
        "uv_source_min_timestamp": str(uv["uv_datetime"].min()),
        "uv_source_max_timestamp": str(uv["uv_datetime"].max()),
    }
    selected_shift, alignment_diagnostics = evaluate_uv_alignment(aqs, uv, config)
    accounting["uv_alignment_method"] = (
        "explicit_shift"
        if config.uv_hour_shift is not None
        else "maximum_UV_SR_Pearson_correlation"
    )
    accounting["uv_selected_shift_hours"] = selected_shift
    accounting["uv_alignment_candidates"] = alignment_diagnostics

    uv["datetime_local_standard"] = (
        uv["uv_datetime"] + pd.to_timedelta(int(selected_shift), unit="h")
    )
    data = aqs.merge(
        uv[["datetime_local_standard", "uv_datetime", "UV"]],
        on="datetime_local_standard",
        how="inner",
    )
    data = data.set_index("datetime_local_standard").sort_index()
    accounting["exact_uv_matches"] = len(data)

    in_period = data.index.year == config.year
    if config.month is not None:
        in_period &= data.index.month == config.month
    data = data.loc[in_period].copy()
    accounting["period_rows"] = len(data)
    accounting["matched_period_min_timestamp"] = (
        str(data.index.min()) if not data.empty else None
    )
    accounting["matched_period_max_timestamp"] = (
        str(data.index.max()) if not data.empty else None
    )

    data["UV"] = data["UV"].where(data["UV"] > config.minimum_uv)
    accounting["uv_threshold_rows"] = int(data["UV"].notna().sum())

    data = data.dropna(subset=REQUIRED_MEASUREMENTS)
    accounting["base_analysis_rows"] = len(data)
    if data.empty:
        raise ValueError("No rows remain after the declared analysis filters")

    in_primary_window = data.between_time(
        config.daytime_start,
        config.daytime_end,
        inclusive="both",
    )
    accounting["primary_time_window_rows"] = len(in_primary_window)
    no_mask = apply_no_threshold(
        in_primary_window["NO"],
        config.minimum_no_ppb,
        config.minimum_no_operator,
    )
    accounting["primary_no_threshold_rows"] = int(no_mask.sum())
    data = (
        in_primary_window.loc[no_mask].copy()
        if apply_primary_no_filter
        else in_primary_window.copy()
    )
    if data.empty:
        raise ValueError(
            "No rows remain after the primary time-window and NO filters"
        )

    data["SR_W_m2"] = data["SR"] * LANGLEY_PER_MINUTE_TO_W_M2
    if config.apply_sr_ci:
        accounting["sr_threshold_rows"] = int(
            data["SR_W_m2"].ge(config.sr_threshold_w_m2).sum()
        )
        ci_history = (
            pd.read_parquet(config.ci_history_path)
            if config.ci_history_path is not None
            else None
        )
        if ci_history is not None:
            accounting["ci_history_path"] = str(config.ci_history_path)
            accounting["ci_history_rows"] = len(ci_history)
            accounting["ci_history_min_date"] = str(ci_history["valid_date"].min())
            accounting["ci_history_max_date"] = str(ci_history["valid_date"].max())
        data = apply_sr_ci_filters(
            data,
            enabled=True,
            sr_column="SR_W_m2",
            sr_threshold=config.sr_threshold_w_m2,
            clearing_index_threshold=config.clearing_index_threshold,
            target_airshed=config.target_airshed,
            clearing_index_history=ci_history,
        )
        accounting["sr_ci_row_accounting"] = data.attrs.get(
            "sr_ci_row_accounting", {}
        )
        accounting["sr_ci_filtered_rows"] = len(data)
        if data.empty:
            raise ValueError("No rows remain after SR and clearing-index filters")

    accounting["analysis_rows"] = len(data)
    return data, accounting


def apply_no_threshold(
    no_ppb: pd.Series,
    threshold_ppb: float,
    operator: Literal[">", ">="],
) -> pd.Series:
    """Return the declared NO-threshold mask without modifying source values."""
    if operator == ">":
        return no_ppb.gt(threshold_ppb)
    if operator == ">=":
        return no_ppb.ge(threshold_ppb)
    raise ValueError(f"Unsupported minimum NO operator: {operator!r}")


def summarize_no_threshold_sensitivity(
    data: pd.DataFrame,
    thresholds_ppb: tuple[float, ...] = NO_SENSITIVITY_THRESHOLDS_PPB,
) -> pd.DataFrame:
    """Summarize LR under strict NO cutoffs for a reproducible sensitivity table."""
    rows = []
    for threshold in thresholds_ppb:
        selected = data.loc[data["NO"].gt(threshold), "LR"]
        rows.append(
            {
                "minimum_no_ppb": threshold,
                "operator": ">",
                "count": int(selected.count()),
                "median_lr": float(selected.median()) if not selected.empty else None,
                "p90_lr": float(selected.quantile(0.90)) if not selected.empty else None,
                "max_lr": float(selected.max()) if not selected.empty else None,
            }
        )
    return pd.DataFrame(rows)


def calculate_leighton_ratio(
    data: pd.DataFrame,
    config: AnalysisConfig | None = None,
) -> pd.DataFrame:
    """Calculate J(NO2), concentrations, and the Leighton ratio."""
    config = config or AnalysisConfig()
    result = data.copy()
    result["Temp_K"] = (result["Temp"] - 32.0) * (5.0 / 9.0) + 273.15
    result["K"] = JPL_NO_O3_PREFACTOR * np.exp(
        -JPL_NO_O3_ACTIVATION_OVER_R_K / result["Temp_K"]
    )
    result["k_no_o3_method"] = "JPL_20_arrhenius"
    result["f_T"] = F298 * np.exp(
        G_TEMPERATURE * (1.0 / result["Temp_K"] - 1.0 / 298.0)
    )
    if "datetime_utc" not in result:
        raise ValueError("J(NO2) calculation requires datetime_utc")
    result["solar_zenith_angle_deg"] = calculate_solar_zenith_angle(
        result["datetime_utc"],
        config.site_latitude_deg,
        config.site_longitude_deg,
    )
    result["J"], result["j_conversion_coefficient_m2_w_s"] = calculate_tuv_j_no2(
        result["UV"],
        result["solar_zenith_angle_deg"],
    )
    result["j_calibration_method"] = "provisional_tuv_sza_quadratic"
    result["tuv_sza_within_provisional_qc_range"] = result[
        "solar_zenith_angle_deg"
    ].between(
        config.tuv_qc_sza_min_deg,
        config.tuv_qc_sza_max_deg,
        inclusive="both",
    )
    result["tuv_sza_outside_provisional_qc_range"] = ~result[
        "tuv_sza_within_provisional_qc_range"
    ]
    # Requested extrapolation flag; the calibration remains provisional because
    # its support uses the original Hawthorne-day calculations and the five
    # additional high-SZA calculations supplied on October 1, 2026.
    result["tuv_sza_extrapolated"] = result[
        "tuv_sza_outside_provisional_qc_range"
    ]
    result["tuv_sza_range_basis"] = (
        "documented_eleven_point_NCAR_TUV_support_range_2026_10_01"
    )

    number_density = (
        PRESSURE_PA / (BOLTZMANN_J_PER_K * result["Temp_K"])
    ) / 1e6
    result["air_number_density_cm3"] = number_density
    result["O3_molecules_cm3"] = result["O3"] * 1e-6 * number_density
    result["NO_molecules_cm3"] = result["NO"] * 1e-9 * number_density
    result["NO2_molecules_cm3"] = result["NO2"] * 1e-9 * number_density
    result["LR"] = (
        result["J"] * result["NO2_molecules_cm3"]
    ) / (
        result["K"]
        * result["O3_molecules_cm3"]
        * result["NO_molecules_cm3"]
    )

    result["LR"] = result["LR"].replace([np.inf, -np.inf], np.nan)
    result = result.dropna(subset=["LR"])
    if result.empty:
        raise ValueError("No finite Leighton-ratio values were calculated")
    result["log10_LR"] = np.log10(result["LR"])
    result["k_no_o3_cm3_molecule_s"] = result["K"]
    result["P_o3_molecules_cm3_s"] = (
        result["K"]
        * result["NO_molecules_cm3"]
        * result["O3_molecules_cm3"]
    )
    result["P_total_molecules_cm3_s"] = (
        result["J"] * result["NO2_molecules_cm3"]
    )
    result["P_excess_molecules_cm3_s"] = (
        result["P_total_molecules_cm3_s"]
        - result["P_o3_molecules_cm3_s"]
    )
    result["fractional_excess_oxidation"] = 1.0 - 1.0 / result["LR"]
    result["k_ro2_no_cm3_molecule_s"] = GENERIC_RO2_NO_PREFACTOR * np.exp(
        GENERIC_RO2_NO_ACTIVATION_OVER_R_K / result["Temp_K"]
    )
    result["k_ho2_no_cm3_molecule_s"] = JPL_HO2_NO_PREFACTOR * np.exp(
        JPL_HO2_NO_ACTIVATION_OVER_R_K / result["Temp_K"]
    )
    positive_excess = result["P_excess_molecules_cm3_s"].gt(0.0)
    result["ROx_equiv_molecules_cm3"] = (
        result["P_excess_molecules_cm3_s"]
        / (
            result["k_ro2_no_cm3_molecule_s"]
            * result["NO_molecules_cm3"]
        )
    ).where(positive_excess)
    result["HO2_inferred_signed_molecules_cm3"] = (
        result["P_excess_molecules_cm3_s"]
        / (
            result["k_ho2_no_cm3_molecule_s"]
            * result["NO_molecules_cm3"]
        )
    )
    result["HO2_inferred_molecules_cm3"] = result[
        "HO2_inferred_signed_molecules_cm3"
    ].where(positive_excess)
    result["LR_gt_1p5"] = result["LR"].gt(1.5)
    result["LR_gt_2"] = result["LR"].gt(2.0)
    result["provisional_total_lr_relative_uncertainty"] = (
        PROVISIONAL_TOTAL_LR_RELATIVE_UNCERTAINTY
    )
    result = add_quantified_lr_uncertainty(
        result,
        {
            LR_UNCERTAINTY_SOURCE: (
                "provisional_total_lr_relative_uncertainty"
            )
        },
    )
    result["LR_robustly_gt_1"] = (
        result["LR"] - result["LR_quantified_absolute_uncertainty"]
    ).gt(1.0)
    return result


def build_hourly_diagnostics(data: pd.DataFrame) -> pd.DataFrame:
    """Return Callum's compact, one-row-per-retained-hour diagnostics table.

    NO and NO2 are reported by the source table in ppb, so NOx is their sum in
    ppb. O3 retains its source unit (ppm), while SR_W_m2 is the converted solar
    radiation measurement. Clearing index is nullable because it is only
    available when the optional SR/CI archive join has been performed.
    """
    diagnostics = data.reset_index().copy()
    if "datetime_local_standard" not in diagnostics:
        raise ValueError(
            "Diagnostics require a datetime_local_standard index or column"
        )

    required = {
        "datetime_utc",
        "NO",
        "NO2",
        "O3",
        "UV",
        "SR_W_m2",
        "J",
        "solar_zenith_angle_deg",
        "Temp",
        "LR",
        "log10_LR",
    }
    missing = sorted(required.difference(diagnostics.columns))
    if missing:
        raise ValueError(
            "Diagnostics table is missing required analysis columns: "
            + ", ".join(missing)
        )

    diagnostics["NOx"] = diagnostics["NO"] + diagnostics["NO2"]
    if "clearing_index" not in diagnostics:
        diagnostics["clearing_index"] = pd.NA
    diagnostics["oxidative_regime"] = classify_oxidative_regime(
        diagnostics["LR"]
    )
    return diagnostics.loc[:, DIAGNOSTIC_COLUMNS]


def clear_stale_analysis_artifacts(output_dir: Path) -> None:
    """Remove only artifacts owned by this pipeline from a reused directory."""

    for pattern in (
        "leighton_ratio_*.parquet",
        "hourly_diagnostics_*.parquet",
        "oxidative_regime_summary_*.csv",
    ):
        for path in output_dir.glob(pattern):
            path.unlink()

    monthly_summary = output_dir / "monthly_summary.csv"
    if monthly_summary.exists():
        monthly_summary.unlink()

    monthly_dir = output_dir / "monthly"
    if monthly_dir.is_dir():
        for path in monthly_dir.glob("*_timeseries.png"):
            path.unlink()
        try:
            monthly_dir.rmdir()
        except OSError:
            # Preserve a nonempty directory containing files not owned here.
            pass


def split_time_windows(
    data: pd.DataFrame,
    config: AnalysisConfig,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Create non-overlapping clock-time groups."""
    daytime = data.between_time(
        config.daytime_start,
        config.daytime_end,
        inclusive="both",
    )
    outside = data.loc[~data.index.isin(daytime.index)]
    if len(daytime) + len(outside) != len(data):
        raise AssertionError("Time-window split did not preserve every row exactly once")
    return daytime, outside


def _style_axis(axis: plt.Axes) -> None:
    axis.spines[["top", "right"]].set_visible(False)
    axis.grid(axis="y", color="#D1D5DB", linewidth=0.7, alpha=0.65)
    axis.tick_params(colors="#374151")


def plot_ratio_timeseries(
    data: pd.DataFrame,
    config: AnalysisConfig,
    destination: Path,
) -> None:
    """Plot the calculated ratio by observation time."""
    fig, axis = plt.subplots(figsize=(11, 6.2))
    fig.subplots_adjust(left=0.09, right=0.985, top=0.84, bottom=0.18)
    axis.errorbar(
        data.index,
        data["LR"],
        yerr=data["LR_quantified_absolute_uncertainty"],
        fmt="o",
        color="#D97706",
        ecolor="#F59E0B",
        markeredgecolor="#92400E",
        markeredgewidth=0.45,
        markersize=6.5,
        elinewidth=0.8,
        capsize=2,
        alpha=0.82,
        label=(
            "Hourly observation with nominal "
            f"{PROVISIONAL_TOTAL_LR_RELATIVE_UNCERTAINTY:.1%} LR uncertainty"
        ),
    )
    axis.axhline(
        1.0,
        color="#374151",
        linewidth=1.4,
        linestyle="--",
        label="Unity reference",
    )
    axis.set_title(
        f"Leighton Ratio at Hawthorne — {period_label(config)}",
        loc="left",
        fontsize=16,
        fontweight="bold",
        color="#111827",
        pad=18,
    )
    filter_text = (
        f"UV > {config.minimum_uv:g} W/m² · NO {config.minimum_no_operator} "
        f"{config.minimum_no_ppb:g} ppb · "
        f"{config.daytime_start}–{config.daytime_end} LST"
    )
    if config.apply_sr_ci:
        filter_text += (
            f" · SR ≥ {config.sr_threshold_w_m2:g} W/m²"
            f" · CI ≤ {config.clearing_index_threshold}"
        )
    axis.text(
        0,
        1.01,
        (
            f"n={len(data)} hourly values · NO POC 2 · NO₂ POC 3 · "
            f"{filter_text}"
        ),
        transform=axis.transAxes,
        fontsize=10,
        color="#4B5563",
        va="bottom",
    )
    axis.set_ylabel("Leighton ratio (dimensionless)")
    axis.set_xlabel("Local Standard Time")
    axis.set_ylim(bottom=0)
    locator = mdates.AutoDateLocator(minticks=5, maxticks=10)
    axis.xaxis.set_major_locator(locator)
    axis.xaxis.set_major_formatter(mdates.ConciseDateFormatter(locator))
    axis.legend(frameon=False, loc="upper left")
    _style_axis(axis)
    fig.text(
        0.985,
        0.025,
        "Error bars show the nominal propagated LR sensitivity.",
        ha="right",
        va="bottom",
        fontsize=8,
        color="#6B7280",
    )
    fig.savefig(destination, dpi=180, bbox_inches="tight", facecolor="white")
    plt.close(fig)


def plot_log_ratio_timeseries(
    data: pd.DataFrame,
    config: AnalysisConfig,
    destination: Path,
) -> None:
    """Plot hourly log10(LR), including transformed uncertainty bounds."""

    lower_lr = (
        data["LR"] - data["LR_quantified_absolute_uncertainty"]
    ).clip(lower=np.finfo(float).tiny)
    upper_lr = data["LR"] + data["LR_quantified_absolute_uncertainty"]
    lower_error = data["log10_LR"] - np.log10(lower_lr)
    upper_error = np.log10(upper_lr) - data["log10_LR"]
    fig, axis = plt.subplots(figsize=(11, 6.2))
    fig.subplots_adjust(left=0.09, right=0.985, top=0.84, bottom=0.18)
    axis.errorbar(
        data.index,
        data["log10_LR"],
        yerr=np.vstack([lower_error, upper_error]),
        fmt="o",
        color="#2563EB",
        ecolor="#93C5FD",
        markeredgecolor="#1E3A8A",
        markeredgewidth=0.4,
        markersize=5.0,
        elinewidth=0.7,
        capsize=1.5,
        alpha=0.72,
        label=(
            "Hourly observation with transformed "
            f"{PROVISIONAL_TOTAL_LR_RELATIVE_UNCERTAINTY:.1%} interval"
        ),
    )
    axis.axhline(0.0, color="#374151", linewidth=1.4, linestyle="--", label="LR = 1")
    axis.set_title(
        f"Hourly log10(Leighton Ratio) at Hawthorne — {period_label(config)}",
        loc="left",
        fontsize=16,
        fontweight="bold",
        color="#111827",
        pad=18,
    )
    axis.text(
        0,
        1.01,
        f"n={len(data)} hourly values · {config.daytime_start}–{config.daytime_end} LST",
        transform=axis.transAxes,
        fontsize=10,
        color="#4B5563",
        va="bottom",
    )
    axis.set_ylabel("log10(Leighton ratio)")
    axis.set_xlabel("Local Standard Time")
    locator = mdates.AutoDateLocator(minticks=5, maxticks=10)
    axis.xaxis.set_major_locator(locator)
    axis.xaxis.set_major_formatter(mdates.ConciseDateFormatter(locator))
    axis.legend(frameon=False, loc="upper left")
    _style_axis(axis)
    fig.savefig(destination, dpi=180, bbox_inches="tight", facecolor="white")
    plt.close(fig)


def plot_ho2_diagnostic(
    data: pd.DataFrame,
    config: AnalysisConfig,
    destination: Path,
) -> None:
    """Plot positive-excess inferred HO2 and retain signed values for audit.

    ``HO2_inferred_molecules_cm3`` is the reportable diagnostic and is null
    unless inferred excess production is positive.  The second panel shows the
    corresponding signed calculation so zero and negative results remain
    visible rather than being silently omitted.
    """

    required = {
        "HO2_inferred_molecules_cm3",
        "HO2_inferred_signed_molecules_cm3",
    }
    missing = sorted(required.difference(data.columns))
    if missing:
        raise ValueError(
            "HO2 diagnostic plot is missing required columns: "
            + ", ".join(missing)
        )

    positive_values = pd.to_numeric(
        data["HO2_inferred_molecules_cm3"], errors="coerce"
    )
    positive = data.loc[
        positive_values.gt(0.0) & np.isfinite(positive_values)
    ].copy()
    signed_values = pd.to_numeric(
        data["HO2_inferred_signed_molecules_cm3"], errors="coerce"
    )
    signed = data.loc[signed_values.notna() & np.isfinite(signed_values)].copy()

    fig, axes = plt.subplots(2, 1, figsize=(11, 8.2), sharex=True)
    fig.subplots_adjust(left=0.11, right=0.985, top=0.86, bottom=0.12, hspace=0.20)
    fig.suptitle(
        f"Inferred HO2 Diagnostic at Hawthorne — {period_label(config)}",
        x=0.11,
        y=0.965,
        ha="left",
        fontsize=16,
        fontweight="bold",
        color="#111827",
    )
    fig.text(
        0.11,
        0.91,
        (
            f"n={len(positive)} positive-excess values from {len(data)} retained "
            "hourly observations · diagnostic only"
        ),
        fontsize=10,
        color="#4B5563",
    )

    positive_axis, signed_axis = axes
    if positive.empty:
        positive_axis.text(
            0.5,
            0.5,
            "No positive-excess inferred HO2 values",
            transform=positive_axis.transAxes,
            ha="center",
            va="center",
            fontsize=12,
            color="#6B7280",
        )
    else:
        positive_axis.scatter(
            positive.index,
            positive["HO2_inferred_molecules_cm3"],
            s=25,
            color="#059669",
            edgecolors="#065F46",
            linewidths=0.35,
            alpha=0.72,
        )
    positive_axis.set_ylabel("Positive-excess inferred HO2\n(molecule cm$^{-3}$)")
    positive_axis.set_title(
        "Reported positive-excess diagnostic", loc="left", fontsize=12
    )
    positive_axis.ticklabel_format(axis="y", style="sci", scilimits=(0, 0))
    _style_axis(positive_axis)

    if signed.empty:
        signed_axis.text(
            0.5,
            0.5,
            "No finite signed inferred HO2 values",
            transform=signed_axis.transAxes,
            ha="center",
            va="center",
            fontsize=12,
            color="#6B7280",
        )
    else:
        signed_axis.scatter(
            signed.index,
            signed["HO2_inferred_signed_molecules_cm3"],
            s=21,
            color="#2563EB",
            edgecolors="#1E3A8A",
            linewidths=0.3,
            alpha=0.62,
        )
    signed_axis.axhline(0.0, color="#374151", linewidth=1.2, linestyle="--")
    signed_axis.set_title(
        "Signed calculation retained for audit", loc="left", fontsize=12
    )
    signed_axis.set_ylabel("Signed inferred HO2\n(molecule cm$^{-3}$)")
    signed_axis.set_xlabel("Local Standard Time")
    signed_axis.ticklabel_format(axis="y", style="sci", scilimits=(0, 0))
    locator = mdates.AutoDateLocator(minticks=5, maxticks=10)
    signed_axis.xaxis.set_major_locator(locator)
    signed_axis.xaxis.set_major_formatter(mdates.ConciseDateFormatter(locator))
    _style_axis(signed_axis)

    fig.text(
        0.985,
        0.025,
        (
            "A corrected Leighton relationship is not shown; its definition "
            "requires Callum/Jaron clarification."
        ),
        ha="right",
        va="bottom",
        fontsize=8,
        color="#6B7280",
    )
    fig.savefig(destination, dpi=180, bbox_inches="tight", facecolor="white")
    plt.close(fig)


def plot_lr_relationship(
    data: pd.DataFrame,
    x_column: str,
    x_label: str,
    destination: Path,
    config: AnalysisConfig,
) -> None:
    """Plot row-level LR against one explanatory observation."""

    fig, axis = plt.subplots(figsize=(8.6, 6.2))
    fig.subplots_adjust(left=0.12, right=0.98, top=0.84, bottom=0.14)
    axis.scatter(
        data[x_column],
        data["LR"],
        s=25,
        color="#D97706",
        edgecolors="#92400E",
        linewidths=0.35,
        alpha=0.62,
    )
    axis.axhline(1.0, color="#374151", linewidth=1.3, linestyle="--")
    axis.set_title(
        f"Leighton Ratio vs {x_label} — {period_label(config)}",
        loc="left",
        fontsize=15,
        fontweight="bold",
        color="#111827",
        pad=18,
    )
    axis.text(
        0,
        1.01,
        f"n={len(data)} hourly observations · Hawthorne · {config.daytime_start}–{config.daytime_end} LST",
        transform=axis.transAxes,
        fontsize=9.5,
        color="#4B5563",
        va="bottom",
    )
    axis.set_xlabel(x_label)
    axis.set_ylabel("Leighton ratio (dimensionless)")
    axis.set_ylim(bottom=0)
    _style_axis(axis)
    fig.savefig(destination, dpi=180, bbox_inches="tight", facecolor="white")
    plt.close(fig)


def plot_ratio_distributions(
    daytime: pd.DataFrame,
    outside: pd.DataFrame,
    config: AnalysisConfig,
    destination: Path,
) -> None:
    """Plot non-overlapping time-window distributions."""
    nonempty = [frame for frame in [daytime, outside] if not frame.empty]
    maximum = max(frame["LR"].max() for frame in nonempty)
    bins = np.linspace(0, np.ceil(maximum), 22)
    fig, axes = plt.subplots(
        1,
        2,
        figsize=(11, 5.4),
        sharex=True,
        sharey=True,
        constrained_layout=True,
    )
    panels = [
        (
            axes[0],
            daytime,
            "#D97706",
            f"{config.daytime_start}–{config.daytime_end}",
        ),
        (axes[1], outside, "#2563EB", "Outside clock window"),
    ]
    for axis, frame, color, label in panels:
        if frame.empty:
            axis.text(
                0.5,
                0.5,
                "No retained observations",
                transform=axis.transAxes,
                ha="center",
                va="center",
                fontsize=12,
                color="#6B7280",
            )
            axis.set_title(f"{label}\nn=0", fontsize=12, color="#111827")
            axis.set_xlabel("Leighton ratio")
            _style_axis(axis)
            continue
        axis.hist(
            frame["LR"],
            bins=bins,
            color=color,
            edgecolor="#111827",
            linewidth=0.6,
            alpha=0.78,
        )
        axis.axvline(1.0, color="#374151", linewidth=1.4, linestyle="--")
        median = frame["LR"].median()
        axis.axvline(median, color=color, linewidth=2.0)
        axis.set_title(
            f"{label}\nn={len(frame)}, median={median:.2f}",
            fontsize=12,
            color="#111827",
        )
        axis.set_xlabel("Leighton ratio")
        _style_axis(axis)
    axes[0].set_ylabel("Hourly observations")
    fig.suptitle(
        "Leighton-Ratio Distributions by Non-Overlapping Clock Window",
        fontsize=15,
        fontweight="bold",
        color="#111827",
    )
    fig.savefig(destination, dpi=180, bbox_inches="tight", facecolor="white")
    plt.close(fig)


def plot_temperature_correction(data: pd.DataFrame, destination: Path) -> None:
    """Plot the temperature correction factor retained from the notebook."""
    ordered = data.sort_index()
    smoothed = ordered["f_T"].rolling(window=25, center=True, min_periods=8).mean()
    fig, axis = plt.subplots(figsize=(11, 5.4), constrained_layout=True)
    axis.scatter(
        ordered.index,
        ordered["f_T"],
        color="#9CA3AF",
        s=30,
        alpha=0.65,
        label="Hourly value",
    )
    axis.plot(
        ordered.index,
        smoothed,
        color="#2563EB",
        linewidth=2.0,
        label="25-observation rolling mean",
    )
    axis.set_title(
        "Temperature Correction Factor at Hawthorne",
        loc="left",
        fontsize=15,
        fontweight="bold",
        color="#111827",
    )
    axis.set_xlabel("Local Standard Time")
    axis.set_ylabel("f(T)")
    locator = mdates.AutoDateLocator(minticks=5, maxticks=10)
    axis.xaxis.set_major_locator(locator)
    axis.xaxis.set_major_formatter(mdates.ConciseDateFormatter(locator))
    axis.legend(frameon=False)
    _style_axis(axis)
    fig.savefig(destination, dpi=180, bbox_inches="tight", facecolor="white")
    plt.close(fig)


def plot_uv_alignment_diagnostic(
    diagnostics: list[dict[str, float | int]],
    selected_shift: int,
    config: AnalysisConfig,
    destination: Path,
) -> None:
    """Plot UV–SR agreement for each tested integer-hour alignment."""
    shifts = [int(row["shift_hours"]) for row in diagnostics]
    correlations = [float(row["uv_sr_pearson_r"]) for row in diagnostics]
    counts = [int(row["paired_rows"]) for row in diagnostics]
    colors = ["#D97706" if shift == selected_shift else "#93C5FD" for shift in shifts]

    fig, axis = plt.subplots(figsize=(8.5, 5.4))
    fig.subplots_adjust(left=0.12, right=0.98, top=0.78, bottom=0.18)
    bars = axis.bar(
        shifts,
        correlations,
        color=colors,
        edgecolor="#1F2937",
        linewidth=0.7,
    )
    axis.bar_label(
        bars,
        labels=[f"{value:.3f}" for value in correlations],
        padding=4,
        fontsize=9,
        color="#374151",
    )
    fig.suptitle(
        "UV Timestep Alignment Against AQS Solar Radiation",
        x=0.12,
        y=0.96,
        ha="left",
        fontsize=15,
        fontweight="bold",
        color="#111827",
    )
    fig.text(
        0.12,
        0.86,
        (
            f"{period_label(config)} hourly pairs · Pearson r · "
            f"selected shift={selected_shift:+d} h · "
            f"candidate n={min(counts)}–{max(counts)}"
        ),
        fontsize=10,
        color="#4B5563",
        va="center",
    )
    axis.set_xlabel("Shift applied to UV timestamp before AQS local-standard join (hours)")
    axis.set_ylabel("UV–SR Pearson correlation")
    axis.set_ylim(0, 1.08)
    axis.set_xticks(shifts)
    _style_axis(axis)
    fig.savefig(destination, dpi=180, bbox_inches="tight", facecolor="white")
    plt.close(fig)


def summarize(
    data: pd.DataFrame,
    daytime: pd.DataFrame,
    outside: pd.DataFrame,
    accounting: dict[str, object],
    config: AnalysisConfig,
) -> dict[str, object]:
    """Create a machine-readable replacement for notebook print statements."""
    def statistics(frame: pd.DataFrame) -> dict[str, float | int | None]:
        if frame.empty:
            return {
                "count": 0,
                "median": None,
                "p10": None,
                "p90": None,
                "minimum": None,
                "maximum": None,
            }
        return {
            "count": len(frame),
            "median": float(frame["LR"].median()),
            "p10": float(frame["LR"].quantile(0.10)),
            "p90": float(frame["LR"].quantile(0.90)),
            "minimum": float(frame["LR"].min()),
            "maximum": float(frame["LR"].max()),
        }

    observed_months = sorted(int(month) for month in data.index.month.unique())
    expected_months = list(range(1, 13)) if config.month is None else [config.month]
    missing_observation_months = [
        month for month in expected_months if month not in observed_months
    ]
    coverage_complete = not missing_observation_months

    return {
        "configuration": {
            "year": config.year,
            "month": config.month,
            "period": (
                "month" if config.month is not None else "year_available_observations"
            ),
            "minimum_uv": config.minimum_uv,
            "daytime_start": config.daytime_start,
            "daytime_end": config.daytime_end,
            "time_window_inclusive": "both",
            "time_standard": "local_standard_time",
            "minimum_no_ppb": config.minimum_no_ppb,
            "minimum_no_operator": config.minimum_no_operator,
            "site_latitude_deg": config.site_latitude_deg,
            "site_longitude_deg": config.site_longitude_deg,
            "poc_selections": EXPECTED_POCS,
            "apply_sr_ci": config.apply_sr_ci,
            "sr_threshold_w_m2": config.sr_threshold_w_m2,
            "clearing_index_threshold": config.clearing_index_threshold,
            "target_airshed": config.target_airshed,
            "uv_hour_shift": config.uv_hour_shift,
            "uv_alignment_max_shift": config.uv_alignment_max_shift,
            "tuv_qc_sza_min_deg": config.tuv_qc_sza_min_deg,
            "tuv_qc_sza_max_deg": config.tuv_qc_sza_max_deg,
            "ci_history_path": (
                str(config.ci_history_path)
                if config.ci_history_path is not None
                else None
            ),
        },
        "row_accounting": accounting,
        "coverage": {
            "analysis_min_timestamp": str(data.index.min()),
            "analysis_max_timestamp": str(data.index.max()),
            "months_with_retained_observations": observed_months,
            "months_without_retained_observations": missing_observation_months,
            "all_calendar_months_have_retained_observations": coverage_complete,
            "label": (
                "complete retained-month coverage"
                if coverage_complete
                else "available observations only; not complete retained-month coverage"
            ),
            "source_limitations": [
                "State UV source ends at "
                f"{accounting.get('uv_source_max_timestamp')}",
                "Rows are retained only when UV, NO, NO2, O3, and temperature are available and pass declared filters.",
            ]
            + (
                [
                    "SR/CI coverage is additionally limited by the clearing-index archive; see sr_ci_row_accounting."
                ]
                if config.apply_sr_ci
                else []
            ),
        },
        "all_observations": statistics(data),
        "daytime_window": statistics(daytime),
        "outside_window": statistics(outside),
        "scientific_assumptions_to_validate": {
            "j_calibration_method": "provisional_tuv_sza_quadratic",
            "j_calibration_source": J_CALIBRATION_SOURCE,
            "uv_units": "W m^-2",
            "solar_zenith_angle_units": "degrees",
            "j_units": "s^-1",
            "tuv_sza_intercept_m2_w_s": TUV_SZA_INTERCEPT_M2_W_S,
            "tuv_sza_slope_m2_w_s_deg": TUV_SZA_SLOPE_M2_W_S_DEG,
            "tuv_sza_quadratic_m2_w_s_deg2": TUV_SZA_QUADRATIC_M2_W_S_DEG2,
            "tuv_provisional_qc_sza_range_deg": [
                config.tuv_qc_sza_min_deg,
                config.tuv_qc_sza_max_deg,
            ],
            "tuv_sza_range_status": "documented_extended_TUV_support_range",
            "tuv_sza_range_basis": (
                "six original May 21, 2025 NCAR TUV calculations plus five "
                "points at 50, 55, 60, 65, and 70 degrees in Callum's "
                "2026-10-01 email"
            ),
            "sza_extrapolated_rows": int(data["tuv_sza_extrapolated"].sum()),
            "sza_method": "NOAA fractional-year solar-position approximation",
            "no_o3_rate_constant_method": "JPL_20_arrhenius",
            "no_o3_rate_constant_source": JPL_NO_O3_SOURCE,
            "no_o3_prefactor_cm3_molecule_s": JPL_NO_O3_PREFACTOR,
            "no_o3_activation_over_r_k": JPL_NO_O3_ACTIVATION_OVER_R_K,
            "generic_ro2_no_prefactor_cm3_molecule_s": (
                GENERIC_RO2_NO_PREFACTOR
            ),
            "generic_ro2_no_activation_over_r_k": (
                GENERIC_RO2_NO_ACTIVATION_OVER_R_K
            ),
            "ho2_no_prefactor_cm3_molecule_s": JPL_HO2_NO_PREFACTOR,
            "ho2_no_activation_over_r_k": JPL_HO2_NO_ACTIVATION_OVER_R_K,
            "state_uv_area_or_scale_correction": "none",
            "fixed_pressure_pa": PRESSURE_PA,
            "timestamp_join": (
                "UV timestamp shifted by the selected integer-hour lag, then "
                "matched exactly to AQS Local Standard Time"
            ),
        },
        "uncertainty": {
            "status": "provisional_total_relative_uncertainty",
            "scope": "nominal sensitivity under fixed relative assumptions",
            "source": LR_UNCERTAINTY_SOURCE,
            "quantified_relative_components": (
                PROVISIONAL_LR_RELATIVE_UNCERTAINTIES
            ),
            "components_rss_unrounded": combine_independent_relative_uncertainties(
                PROVISIONAL_LR_RELATIVE_UNCERTAINTIES.values()
            ),
            "combined_quantified_relative_uncertainty": (
                PROVISIONAL_TOTAL_LR_RELATIVE_UNCERTAINTY
            ),
            "combination_method": "root_sum_of_squares_assuming_independence",
            "plot_interval_label": (
                f"nominal {PROVISIONAL_TOTAL_LR_RELATIVE_UNCERTAINTY:.1%} "
                "total LR uncertainty"
            ),
            "row_level_method": (
                "absolute uncertainty = abs(LR) * "
                f"{PROVISIONAL_TOTAL_LR_RELATIVE_UNCERTAINTY}"
            ),
            "monitor_specific_aqs_qa_status": "not_retrieved_unverified",
        },
    }


def run_analysis(
    aqs_path: Path,
    uv_path: Path,
    output_dir: Path,
    config: AnalysisConfig,
) -> dict[str, object]:
    """Run the full analysis and export data, summaries, and figures."""
    output_dir.mkdir(parents=True, exist_ok=True)
    candidate_data, accounting = load_selected_measurements(
        aqs_path,
        uv_path,
        config,
        apply_primary_no_filter=False,
    )
    candidate_data = calculate_leighton_ratio(candidate_data, config)
    sensitivity = summarize_no_threshold_sensitivity(candidate_data)
    primary_mask = apply_no_threshold(
        candidate_data["NO"],
        config.minimum_no_ppb,
        config.minimum_no_operator,
    )
    data = candidate_data.loc[primary_mask].copy()
    accounting["primary_no_threshold_rows"] = len(data)
    accounting["analysis_rows"] = len(data)
    if data.empty:
        raise ValueError("No rows remain after the primary NO filter")
    accounting["finite_ratio_rows"] = len(data)
    daytime, outside = split_time_windows(data, config)

    clear_stale_analysis_artifacts(output_dir)
    period_slug = (
        f"{config.year}_{config.month:02d}"
        if config.month is not None
        else f"{config.year}_available_observations"
    )
    processed_path = output_dir / f"leighton_ratio_{period_slug}.parquet"
    diagnostics_path = output_dir / f"hourly_diagnostics_{period_slug}.parquet"
    summary_path = output_dir / "summary.json"
    timeseries_path = output_dir / "leighton_ratio_timeseries.png"
    log_timeseries_path = output_dir / "log10_leighton_ratio_timeseries.png"
    distributions_path = output_dir / "leighton_ratio_distributions.png"
    correction_path = output_dir / "temperature_correction.png"
    alignment_path = output_dir / "uv_alignment_diagnostic.png"
    ho2_diagnostic_path = output_dir / "ho2_inferred_diagnostic.png"
    no_sensitivity_path = output_dir / "no_threshold_sensitivity.csv"
    regime_summary_path = (
        output_dir / f"oxidative_regime_summary_{period_slug}.csv"
    )

    data.reset_index().to_parquet(processed_path, index=False)
    diagnostics = build_hourly_diagnostics(data)
    diagnostics.to_parquet(diagnostics_path, index=False)
    regime_summary = summarize_oxidative_regimes(diagnostics)
    regime_summary.to_csv(regime_summary_path, index=False)
    condition_report = generate_condition_report(
        diagnostics,
        output_dir,
        context=period_label(config),
        source_name=diagnostics_path.name,
    )
    sensitivity.to_csv(no_sensitivity_path, index=False)
    summary = summarize(data, daytime, outside, accounting, config)
    summary["source_provenance"] = summarize_aqs_source_provenance(aqs_path)
    summary["hourly_diagnostics"] = {
        "path": diagnostics_path.name,
        "rows": len(diagnostics),
        "columns": DIAGNOSTIC_COLUMNS,
        "units": {
            "NO": "ppb",
            "NO2": "ppb",
            "O3": "ppm",
            "NOx": "ppb",
            "UV": "W m^-2",
            "SR_W_m2": "W m^-2",
            "J": "s^-1",
            "solar_zenith_angle_deg": "degrees",
            "Temp": "degrees F",
            "clearing_index": "dimensionless",
            "LR": "dimensionless",
            "oxidative_regime": "categorical LR interval",
            "log10_LR": "dimensionless",
            "k_no_o3_cm3_molecule_s": "cm^3 molecule^-1 s^-1",
            "P_o3_molecules_cm3_s": "molecule cm^-3 s^-1",
            "P_total_molecules_cm3_s": "molecule cm^-3 s^-1",
            "P_excess_molecules_cm3_s": "molecule cm^-3 s^-1",
            "fractional_excess_oxidation": "dimensionless",
            "k_ro2_no_cm3_molecule_s": "cm^3 molecule^-1 s^-1",
            "ROx_equiv_molecules_cm3": "molecule cm^-3",
            "k_ho2_no_cm3_molecule_s": "cm^3 molecule^-1 s^-1",
            "HO2_inferred_signed_molecules_cm3": "molecule cm^-3",
            "HO2_inferred_molecules_cm3": "molecule cm^-3",
            "LR_gt_1p5": "boolean",
            "LR_gt_2": "boolean",
            "LR_robustly_gt_1": "boolean",
        },
        "derivations": {
            "NOx": "NO + NO2",
            "P_o3_molecules_cm3_s": "k_NO+O3 * [NO] * [O3]",
            "P_total_molecules_cm3_s": "J(NO2) * [NO2]",
            "P_excess_molecules_cm3_s": "P_total - P_o3",
            "fractional_excess_oxidation": "1 - 1 / LR",
            "ROx_equiv_molecules_cm3": (
                "P_excess / (k_RO2+NO * [NO]); null unless P_excess > 0"
            ),
            "HO2_inferred_signed_molecules_cm3": (
                "P_excess / (k_HO2+NO * [NO])"
            ),
            "HO2_inferred_molecules_cm3": (
                "signed inferred HO2; null unless P_excess > 0"
            ),
            "LR_robustly_gt_1": "LR - LR quantified absolute uncertainty > 1",
        },
        "clearing_index_availability": (
            "joined from the smoke-management archive"
            if "clearing_index" in data
            else "unavailable; values are null because SR/CI join was not requested"
        ),
    }
    regime_counts = diagnostics["oxidative_regime"].value_counts(sort=False)
    summary["oxidative_regimes"] = {
        "path": regime_summary_path.name,
        "classification_column": "oxidative_regime",
        "intervals": list(OXIDATIVE_REGIME_LABELS),
        "classified_rows": int(diagnostics["oxidative_regime"].notna().sum()),
        "unclassified_rows": int(diagnostics["oxidative_regime"].isna().sum()),
        "counts": {
            label: int(regime_counts.get(label, 0))
            for label in OXIDATIVE_REGIME_LABELS
        },
        "variables": dict(OXIDATIVE_REGIME_VARIABLE_UNITS),
        "statistics": [
            "regime_rows",
            "valid_count",
            "missing_count",
            "mean",
            "std",
            "min",
            "p25",
            "median",
            "p75",
            "max",
        ],
        "scope": "descriptive statistics only; no atmospheric interpretation",
    }
    summary["condition_report"] = condition_report
    summary["no_threshold_sensitivity"] = sensitivity.replace(
        {np.nan: None}
    ).to_dict(orient="records")
    positive_ho2 = pd.to_numeric(
        data["HO2_inferred_molecules_cm3"], errors="coerce"
    )
    signed_ho2 = pd.to_numeric(
        data["HO2_inferred_signed_molecules_cm3"], errors="coerce"
    )
    summary["ho2_diagnostic"] = {
        "path": ho2_diagnostic_path.name,
        "positive_excess_rows": int(
            (positive_ho2.gt(0.0) & np.isfinite(positive_ho2)).sum()
        ),
        "signed_audit_rows": int(np.isfinite(signed_ho2).sum()),
        "reported_series": (
            "HO2_inferred_molecules_cm3; populated only where "
            "P_excess_molecules_cm3_s > 0"
        ),
        "audit_series": "HO2_inferred_signed_molecules_cm3",
        "limitation": (
            "No corrected Leighton relationship is calculated; its definition "
            "requires Callum/Jaron clarification."
        ),
    }
    summary_path.write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
    plot_ratio_timeseries(data, config, timeseries_path)
    plot_log_ratio_timeseries(data, config, log_timeseries_path)
    plot_ho2_diagnostic(data, config, ho2_diagnostic_path)
    plot_ratio_distributions(daytime, outside, config, distributions_path)
    plot_temperature_correction(data, correction_path)
    plot_uv_alignment_diagnostic(
        accounting["uv_alignment_candidates"],
        accounting["uv_selected_shift_hours"],
        config,
        alignment_path,
    )
    if config.month is None:
        monthly_dir = output_dir / "monthly"
        monthly_dir.mkdir(exist_ok=True)
        monthly_rows: list[dict[str, object]] = []
        for month in range(1, 13):
            monthly = data.loc[data.index.month == month]
            monthly_rows.append(
                {
                    "year": config.year,
                    "month": month,
                    "count": len(monthly),
                    "median_lr": (
                        float(monthly["LR"].median()) if not monthly.empty else None
                    ),
                    "sza_extrapolated_rows": (
                        int(monthly["tuv_sza_extrapolated"].sum())
                        if not monthly.empty
                        else 0
                    ),
                }
            )
            if monthly.empty:
                continue
            monthly_config = replace(config, month=month)
            stem = f"{config.year}-{month:02d}"
            plot_ratio_timeseries(
                monthly,
                monthly_config,
                monthly_dir / f"{stem}_leighton_ratio_timeseries.png",
            )
            plot_log_ratio_timeseries(
                monthly,
                monthly_config,
                monthly_dir / f"{stem}_log10_leighton_ratio_timeseries.png",
            )
        pd.DataFrame(monthly_rows).to_csv(
            output_dir / "monthly_summary.csv", index=False
        )

    print(f"Saved {len(data)} analyzed rows to {processed_path}")
    print(f"Saved {len(diagnostics)} hourly diagnostics rows to {diagnostics_path}")
    print(f"Saved oxidative-regime summaries to {regime_summary_path}")
    print(
        "Leighton ratio: "
        f"median={data['LR'].median():.3f}, "
        f"p10={data['LR'].quantile(0.10):.3f}, "
        f"p90={data['LR'].quantile(0.90):.3f}"
    )
    print(
        f"Clock windows: {len(daytime)} rows from "
        f"{config.daytime_start}–{config.daytime_end}; "
        f"{len(outside)} outside"
    )
    print(f"Saved figures to {output_dir}")
    return summary


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Calculate and plot the Hawthorne Leighton ratio"
    )
    parser.add_argument("--aqs", type=Path, default=DEFAULT_AQS_PATH)
    parser.add_argument("--uv", type=Path, default=DEFAULT_UV_PATH)
    parser.add_argument("--output-dir", type=Path, default=DEFAULT_OUTPUT_DIR)
    parser.add_argument("--year", type=int, default=2025)
    parser.add_argument("--month", type=int, default=5)
    parser.add_argument(
        "--full-year",
        action="store_true",
        help="analyze all available observations in --year and write monthly plots",
    )
    parser.add_argument("--minimum-uv", type=float, default=10.0)
    parser.add_argument("--minimum-no", type=float, default=0.20)
    parser.add_argument(
        "--minimum-no-operator",
        choices=(">", ">="),
        default=">",
        help="comparison used for the primary NO cutoff (default: strict >)",
    )
    parser.add_argument(
        "--apply-sr-ci",
        action="store_true",
        help="apply collocated AQS SR and Northern Wasatch Front CI filters",
    )
    parser.add_argument("--sr-threshold", type=float, default=710.0)
    parser.add_argument("--ci-threshold", type=int, default=1000)
    parser.add_argument(
        "--airshed",
        default="Northern Wasatch Front",
    )
    parser.add_argument(
        "--uv-hour-shift",
        type=int,
        default=None,
        help=(
            "integer hours added to UV timestamps before the AQS local-standard "
            "join; omit to select the best shift from -3 through +3 using UV–SR"
        ),
    )
    parser.add_argument(
        "--tuv-sza-min",
        type=float,
        default=DEFAULT_TUV_QC_SZA_MIN_DEG,
        help=(
            "lower bound of the documented October 1, 2026 extended TUV "
            "support range (degrees)"
        ),
    )
    parser.add_argument(
        "--tuv-sza-max",
        type=float,
        default=DEFAULT_TUV_QC_SZA_MAX_DEG,
        help=(
            "upper bound of the documented October 1, 2026 extended TUV "
            "support range (degrees)"
        ),
    )
    parser.add_argument(
        "--ci-history",
        type=Path,
        default=None,
        help="optional cached clearing-index history Parquet (avoids live retrieval)",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    config = AnalysisConfig(
        year=args.year,
        month=None if args.full_year else args.month,
        minimum_uv=args.minimum_uv,
        minimum_no_ppb=args.minimum_no,
        minimum_no_operator=args.minimum_no_operator,
        apply_sr_ci=args.apply_sr_ci,
        sr_threshold_w_m2=args.sr_threshold,
        clearing_index_threshold=args.ci_threshold,
        target_airshed=args.airshed,
        uv_hour_shift=args.uv_hour_shift,
        tuv_qc_sza_min_deg=args.tuv_sza_min,
        tuv_qc_sza_max_deg=args.tuv_sza_max,
        ci_history_path=args.ci_history,
    )
    run_analysis(args.aqs, args.uv, args.output_dir, config)


if __name__ == "__main__":
    main()
