"""Tests of the dataset scripts on a small synthetic call report file.

Each test runs the script itself in a temporary project folder, so no real data
is needed and nothing in _data is touched.
"""

import os
import subprocess
import sys
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

SRC_DIR = Path(__file__).resolve().parents[1] / "src"
Q1, Q2, Q3 = pd.to_datetime(["2000-03-31", "2000-06-30", "2000-09-30"])
COMMERCIAL, EDGE, FOREIGN_BRANCH = "200", "400", "0"


def run_script(script, reports, folder):
    """Run a script of src/ on `reports` in `folder` and return its data folder."""
    columns = ["rssdid", "chartertype", "bhcid", "date", "assets", "equity", "cash"]
    data_dir = folder / "_data"
    data_dir.mkdir(parents=True)
    (folder / "requirements.txt").touch()  # marks the project root
    pd.DataFrame(reports, columns=columns).to_parquet(
        data_dir / "nyu_call_report.parquet"
    )
    env = {**os.environ, "BASE_DIR": str(folder)}
    subprocess.run(
        [sys.executable, str(SRC_DIR / script)], cwd=folder, env=env, check=True
    )
    return data_dir


# --- Bank and holding company files ---


@pytest.fixture(scope="module")
def ratios(tmp_path_factory):
    """The four ratio files as series indexed by (unique_id, ds)."""
    nan = np.nan
    reports = [
        # Holding company 900: a bank, the Edge corporation that the bank already
        # consolidates, and a second bank that reports no equity in Q1.
        ("10", COMMERCIAL, "900", Q1, 1000.0, 100.0, 50.0),
        ("10", COMMERCIAL, "900", Q2, 1000.0, 80.0, 60.0),
        ("11", COMMERCIAL, "900", Q1, 500.0, nan, 25.0),
        ("12", EDGE, "900", Q1, 400.0, 90.0, 30.0),
        ("12", EDGE, "900", Q2, nan, 90.0, nan),
        # A foreign branch with next to no equity
        ("20", FOREIGN_BRANCH, "0", Q1, 5000.0, 1.0, 10.0),
        # Holding company 901: its only bank does not report cash in Q1
        ("30", COMMERCIAL, "901", Q1, 100.0, 10.0, nan),
        ("30", COMMERCIAL, "901", Q2, 100.0, 10.0, 7.0),
        ("30", COMMERCIAL, "901", Q3, 100.0, 10.0, 8.0),
        # Banks with no holding company: constant cash ratio, and a single quarter
        ("40", COMMERCIAL, "0", Q1, 100.0, 10.0, 25.0),
        ("40", COMMERCIAL, "0", Q2, 200.0, 10.0, 50.0),
        ("41", COMMERCIAL, "0", Q1, 100.0, 5.0, 10.0),
        # Negative equity
        ("42", COMMERCIAL, "0", Q1, 100.0, -5.0, 10.0),
        ("43", COMMERCIAL, "902", Q1, 100.0, -5.0, 10.0),
        # Holding company 903: two banks that report everything
        ("50", COMMERCIAL, "903", Q1, 1000.0, 100.0, 50.0),
        ("51", COMMERCIAL, "903", Q1, 3000.0, 60.0, 30.0),
    ]
    data_dir = run_script(
        "create_ftsfr_datasets.py", reports, tmp_path_factory.mktemp("ratios")
    )
    names = [
        "leverage",
        "cash_liquidity",
        "holding_company_leverage",
        "holding_company_cash_liquidity",
    ]
    return {
        name: pd.read_parquet(data_dir / f"ftsfr_nyu_call_report_{name}.parquet")
        .set_index(["unique_id", "ds"])
        .y
        for name in names
    }


def test_only_commercial_banks(ratios):
    for name in ["leverage", "cash_liquidity"]:
        ids = set(ratios[name].index.get_level_values("unique_id"))
        assert not ids & {"12", "20"}
    assert ratios["leverage"][("10", Q1)] == 10


def test_edge_corporation_is_not_added_to_its_parent(ratios):
    # Q2: only the Edge corporation's equity would enter, as it reports no assets
    assert ratios["holding_company_leverage"][("900", Q2)] == 1000 / 80
    assert ratios["holding_company_cash_liquidity"][("900", Q2)] == 60 / 1000


def test_holding_company_pools_its_banks(ratios):
    # Not the mean of the two ratios, 10 and 50, and not the larger bank's
    assert ratios["holding_company_leverage"][("903", Q1)] == 4000 / 160
    assert ratios["holding_company_cash_liquidity"][("903", Q1)] == 80 / 4000


def test_member_without_equity_is_left_out_of_the_leverage_sum(ratios):
    assert ratios["holding_company_leverage"][("900", Q1)] == 1000 / 100
    # It reports cash, so it stays in the cash sum
    assert ratios["holding_company_cash_liquidity"][("900", Q1)] == 75 / 1500


def test_missing_cash_is_not_zero(ratios):
    cash = ratios["holding_company_cash_liquidity"]
    assert ("901", Q1) not in cash.index
    assert cash[("901", Q2)] == 0.07


def test_zero_or_negative_equity_and_no_holding_company(ratios):
    assert ("42", Q1) not in ratios["leverage"].index
    assert ("42", Q1) in ratios["cash_liquidity"].index
    ids = ratios["holding_company_leverage"].index.get_level_values("unique_id")
    assert set(ids) == {"900", "901", "903"}


def test_constant_cash_series_are_dropped_from_the_cash_file_only(ratios):
    cash_ids = set(ratios["cash_liquidity"].index.get_level_values("unique_id"))
    assert "40" not in cash_ids
    assert "41" in cash_ids  # a single quarter is not a constant series
    assert ("40", Q1) in ratios["leverage"].index


# --- Size quartiles ---


def quartiles(reports, folder):
    """Both quartile files, in wide form."""
    data_dir = run_script("create_aggregated_leverage.py", reports, folder)
    return [
        pd.read_parquet(data_dir / f"ftsfr_nyu_call_report_leverage_{w}_quartile.parquet")
        .astype({"unique_id": str})
        .pivot(index="ds", columns="unique_id", values="y")
        for w in ["ew", "vw"]
    ]


def bank(rssdid, date, assets, leverage, charter=COMMERCIAL):
    return (rssdid, charter, "0", date, float(assets), assets / leverage, 1.0)


def test_banks_are_ranked_again_each_quarter(tmp_path):
    # Bank 8 is the smallest in Q1 and the largest in Q2. Leverage names the bank.
    reports = [bank(str(i), Q1, 100 + i, i) for i in range(1, 8)]
    reports += [bank("8", Q1, 1, 8)]
    reports += [bank(str(i), Q2, 100 + i, i) for i in range(1, 8)]
    reports += [bank("8", Q2, 10_000, 8)]
    ew, vw = quartiles(reports, tmp_path)
    np.testing.assert_allclose(
        ew[["Q1_small_ew", "Q2_ew", "Q3_ew", "Q4_large_ew"]],
        [[4.5, 2.5, 4.5, 6.5], [1.5, 3.5, 5.5, 7.5]],
    )
    assert vw.loc[Q2, "Q4_large_vw"] == pytest.approx(8)
    # The boundaries use the total of the quarter itself, so Q1 has its own Q4
    assert vw.loc[Q1, "Q4_large_vw"] == pytest.approx((106 * 6 + 107 * 7) / 213)


def test_value_weight_quartiles_split_the_assets_of_the_quarter(tmp_path):
    # Total 400. The last two banks end exactly on a boundary, so Q3 and Q4 hold 100
    sizes = [20, 30, 50, 40, 60, 100, 100]
    reports = [bank(str(i), Q1, sizes[i], i + 1) for i in range(7)]
    reports += [bank("99", Q1, 1_000_000, 50, charter=EDGE)]
    _, vw = quartiles(reports, tmp_path)
    # By size: 20, 30, 40, 50, 60, 100, 100. Cumulative: 20, 50, 90, 140, 200, 300, 400
    assert vw.loc[Q1, "Q1_small_vw"] == pytest.approx((20 * 1 + 30 * 2 + 40 * 4) / 90)
    assert vw.loc[Q1, "Q2_vw"] == pytest.approx((50 * 3 + 60 * 5) / 110)
    assert vw.loc[Q1, "Q3_vw"] == pytest.approx(6)
    assert vw.loc[Q1, "Q4_large_vw"] == pytest.approx(7)


def test_ties_in_assets_are_broken_by_rssdid(tmp_path):
    ids = [f"{i:03d}" for i in range(1, 101)]
    reports = [bank(rssdid, Q1, 100, int(rssdid)) for rssdid in ids]
    shuffled = np.random.default_rng(0).permutation(len(reports))
    ew, vw = quartiles([reports[i] for i in shuffled], tmp_path)
    np.testing.assert_allclose(ew.iloc[0].sort_index(), [13, 38, 63, 88])
    np.testing.assert_allclose(vw.iloc[0].sort_index(), [13, 38, 63, 88])
