"""
Create aggregated leverage datasets by size quartiles, for U.S. commercial banks.

Two aggregation methods:
1. Equal-weight quartiles (by bank count): Each quartile contains 25% of the quarter's banks
2. Value-weight quartiles (by total assets): Each quartile contains about 25% of the quarter's
   total assets

Banks are ranked again each quarter on that quarter's total assets, so membership changes
over time. The quartiles are this repo's own construction and come from no paper.
"""

import sys
sys.path.insert(1, "./src/")

import pandas as pd
import numpy as np
import chartbook
import call_report_sample

BASE_DIR = chartbook.env.get_project_root()
DATA_DIR = BASE_DIR / "_data"

EW_LABELS = ["Q1_small_ew", "Q2_ew", "Q3_ew", "Q4_large_ew"]
VW_LABELS = ["Q1_small_vw", "Q2_vw", "Q3_vw", "Q4_large_vw"]


def assign_quartiles(df: pd.DataFrame) -> pd.DataFrame:
    """
    Add the columns ew_quartile and vw_quartile, from the ranks of banks by total assets
    within each date. Ties are broken by rssdid.

    A bank whose assets straddle a value-weight boundary goes to the higher quartile, so
    the shares are not exactly 25%. Q4 always holds at least 25%.
    """
    df = df.sort_values(["date", "assets", "rssdid"]).reset_index(drop=True)
    by_date = df.groupby("date")["assets"]

    # Equal-weight: position in the ranking, from 0 to n - 1
    ew = 4 * by_date.cumcount() // by_date.transform("size")
    df["ew_quartile"] = pd.Categorical.from_codes(ew, EW_LABELS, ordered=True)

    # Value-weight: assets of the bank and all smaller ones, in quarters of the total
    cum_quarters = 4 * by_date.cumsum() / by_date.transform("sum")
    vw = np.ceil(cum_quarters).clip(1, 4).astype(int) - 1
    df["vw_quartile"] = np.array(VW_LABELS)[vw]

    return df


def create_aggregated_leverage():
    """Create both EW and VW aggregated leverage datasets."""

    # Load raw data
    print("Loading NYU Call Report data...")
    df_all = call_report_sample.load_commercial_banks(data_dir=DATA_DIR)

    # Filter out invalid equity values
    df_clean = df_all[(df_all["equity"] > 1e-10) & (df_all["assets"] > 0)].copy()
    df_clean["leverage"] = df_clean["assets"] / df_clean["equity"]

    # Drop infinite/NaN values
    df_clean = df_clean.dropna(subset=["leverage"])
    df_clean = df_clean[~df_clean["leverage"].isin([float("inf"), float("-inf")])]

    print(f"Total observations: {len(df_clean)}")
    print(f"Unique banks: {df_clean['rssdid'].nunique()}")

    df_leverage = assign_quartiles(df_clean[["rssdid", "date", "leverage", "assets"]])

    # Print the mean share of each quartile in the quarter's banks and assets
    print("\nEqual-weight quartiles, mean share of banks:")
    counts = df_leverage.groupby(["date", "ew_quartile"], observed=True).size().unstack()
    print(counts.div(counts.sum(axis=1), axis=0).mean())

    print("\nValue-weight quartiles, mean share of assets:")
    assets = df_leverage.groupby(["date", "vw_quartile"])["assets"].sum().unstack()
    print(assets.div(assets.sum(axis=1), axis=0).mean())

    # --- Equal-weight aggregation ---
    # Calculate mean leverage per quartile per date (equal-weight)
    df_ew_agg = (
        df_leverage.groupby(["date", "ew_quartile"], observed=True)
        .agg({"leverage": "mean"})
        .reset_index()
    )

    df_ew_agg = df_ew_agg.rename(columns={
        "ew_quartile": "unique_id",
        "date": "ds",
        "leverage": "y"
    })

    df_ew_agg = df_ew_agg.sort_values(["unique_id", "ds"]).reset_index(drop=True)

    print(f"\nEW aggregated dataset: {len(df_ew_agg)} rows")
    print(f"Unique quartiles: {df_ew_agg['unique_id'].unique().tolist()}")

    # --- Value-weight aggregation ---
    # Calculate asset-weighted mean leverage per quartile per date
    def weighted_mean(group):
        return np.average(group["leverage"], weights=group["assets"])

    df_vw_agg = (
        df_leverage.groupby(["date", "vw_quartile"])
        .apply(weighted_mean, include_groups=False)
        .reset_index(name="leverage")
    )

    df_vw_agg = df_vw_agg.rename(columns={
        "vw_quartile": "unique_id",
        "date": "ds",
        "leverage": "y"
    })

    df_vw_agg = df_vw_agg.sort_values(["unique_id", "ds"]).reset_index(drop=True)

    print(f"\nVW aggregated dataset: {len(df_vw_agg)} rows")
    print(f"Unique quartiles: {df_vw_agg['unique_id'].unique().tolist()}")

    # Save datasets
    ew_path = DATA_DIR / "ftsfr_nyu_call_report_leverage_ew_quartile.parquet"
    vw_path = DATA_DIR / "ftsfr_nyu_call_report_leverage_vw_quartile.parquet"

    df_ew_agg.to_parquet(ew_path)
    df_vw_agg.to_parquet(vw_path)

    print(f"\nSaved: {ew_path}")
    print(f"Saved: {vw_path}")

    return df_ew_agg, df_vw_agg


if __name__ == "__main__":
    create_aggregated_leverage()
