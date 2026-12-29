"""
Do the sample and the finished datasets agree with published numbers, and make sense?

"Published" is the FDIC's totals for commercial banks since 1976, and table I of Drechsler,
Savov and Schnabl (2017). The papers do not publish leverage or cash ratios.
"""

import numpy as np
import pandas as pd
import pytest
from compare_to_papers import compare_with_fdic, table1

EW = ["Q1_small_ew", "Q2_ew", "Q3_ew", "Q4_large_ew"]
VW = ["Q1_small_vw", "Q2_vw", "Q3_vw", "Q4_large_vw"]


@pytest.fixture(scope="module")
def fdic(banks):
    return compare_with_fdic(banks)


@pytest.fixture(scope="module")
def quartiles(dataset):
    def load(kind, columns):
        df = dataset(f"leverage_{kind}_quartile")
        return df.pivot(index="ds", columns="unique_id", values="y")[columns]

    return {"ew": load("ew", EW), "vw": load("vw", VW)}


# ---- published numbers -----------------------------------------------------------------


def test_the_sample_agrees_with_the_fdic(fdic):
    """
    44 year-ends. The FDIC also counts industrial banks (Merrill Lynch, American Express),
    up to 1% of the banks and 2.4% of the assets, which are left out here.
    """
    assert fdic.index.tolist() == list(range(1976, 2020))
    assert fdic["banks_gap"].between(-1.3, 0.1).all()
    assert fdic["assets_gap"].between(-2.5, 0.4).all()


def test_leverage_and_cash_agree_with_the_fdic(fdic):
    """Total assets over total equity, and total cash over total assets, of all banks."""
    assert fdic["leverage_gap"].count() == 36  # the FDIC's equity starts in 1984
    assert fdic["leverage_gap"].abs().max() < 0.8  # percent
    assert fdic["cash_gap"].abs().max() < 0.2  # percentage points


def test_replicates_the_bank_table_of_the_deposits_channel(banks):
    """The paper keeps banks that match its branch data, 89% of ours."""
    table = table1(banks)
    ratio = table["ours"] / table["paper"]
    assert ratio["assets, mean (millions)"] == pytest.approx(1, abs=0.03)
    assert ratio["assets, st. dev. (millions)"] == pytest.approx(1, abs=0.05)
    gap = table["ours"] - table["paper"]
    assert abs(gap["deposits / liabilities, mean (%)"]) < 1
    assert 1 < ratio["bank-quarters"] < 1.2


# ---- the files -----------------------------------------------------------------------------


@pytest.mark.parametrize(
    "name,low,high",
    [
        ("leverage", 1, np.inf),  # equity is at most total assets
        ("holding_company_leverage", 1, np.inf),
        ("cash_liquidity", 0, 1),
        ("holding_company_cash_liquidity", 0, 1),
    ],
)
def test_file_format(dataset, name, low, high):
    df = dataset(name)
    assert list(df.columns) == ["unique_id", "ds", "y"]
    assert not df.duplicated(["unique_id", "ds"]).any()
    assert df["y"].between(low, high).all() and np.isfinite(df["y"]).all()
    assert df["ds"].dt.is_quarter_end.all()
    assert df["ds"].nunique() == 177
    assert not df["unique_id"].isin(["0", "<NA>", "99999"]).any()


def test_bank_files_are_the_ratios_of_the_sample(banks, dataset):
    """Rebuild total equity and cash from the files. They must be those of the sample."""
    sample = banks.rename(columns={"rssdid": "unique_id", "date": "ds"})
    for name, item in [("leverage", "equity"), ("cash_liquidity", "cash")]:
        df = dataset(name).merge(sample, on=["unique_id", "ds"], validate="one_to_one")
        rebuilt = df["assets"] / df["y"] if item == "equity" else df["assets"] * df["y"]
        total = rebuilt.groupby(df["ds"]).sum()
        positive = sample[sample[item] > 0].groupby("ds")[item].sum()
        assert (total / positive - 1).abs().max() < 1e-4, name


# ---- common sense ----------------------------------------------------------------------------


def test_leverage_of_the_typical_bank(dataset):
    """Banks have hardly ever had less than 7% or more than 12% equity at the median."""
    df = dataset("leverage")
    median = df.groupby("ds")["y"].median()
    assert median.between(8, 13).all()
    # After the capital rules of 1991 (FDICIA) and 2010 (Basel III) banks hold more equity
    assert median["1976":"1990"].min() > median["1995":].max()
    # Under 1% equity is a bank about to fail: some 200 a year in the crisis of the 1980s
    failing = (df["y"] > 100).groupby(df["ds"].dt.year).mean()
    assert failing.idxmax() in range(1986, 1992)
    assert failing.max() < 0.01


def test_cash_since_quantitative_easing(fdic):
    """Reserves at the Fed: the cash ratio doubled in 2008 and peaked in 2014."""
    cash = fdic["cash"]
    assert cash[2008] > 1.7 * cash[2007]
    assert cash.loc[2008:].idxmax() == 2014
    # Before that it fell for thirty years, with lower reserve requirements
    assert cash[1978] > 2 * cash[1995] > 2 * cash[2005]


def test_leverage_has_no_breaks(banks):
    """
    A change of form or sample would show as a jump. The real ones are small: +8.5% when
    deposits flood in at the start of the pandemic, +6.9% when Citibank and others write
    down loans to Latin America (1987Q2), -7.4% when JPMorgan buys Bank One (2004Q3).
    """
    total = banks.groupby("date")[["assets", "equity"]].sum()
    change = (total["assets"] / total["equity"]).pct_change().dropna()
    assert change.abs().max() < 0.09
    assert change.idxmax() == pd.Timestamp("2020-03-31")
    assert pd.Timestamp("1987-06-30") in change.nlargest(3).index


def test_leverage_of_a_holding_company_lies_between_its_banks(banks, dataset):
    """A pooled ratio is an average. 88% of the companies have only one bank."""
    own = banks[(banks["bhcid"] != "0") & (banks["equity"] > 0)]
    own = own.assign(y=own["assets"] / own["equity"])
    by_company = own.groupby(["bhcid", "date"])["y"].agg(["min", "max", "size"])
    pooled = dataset("holding_company_leverage").set_index(["unique_id", "ds"])["y"]
    df = by_company.join(pooled.rename_axis(["bhcid", "date"]), how="inner")
    inside = df["y"].between(df["min"] * (1 - 1e-9), df["max"] * (1 + 1e-9))
    # The exceptions have a bank with negative equity in the pool
    assert inside.mean() > 0.999
    assert (df["size"] == 1).mean() == pytest.approx(0.88, abs=0.02)


def test_large_banks_hold_less_equity(quartiles):
    """Until the capital rules after the crisis of 2008."""
    for table in quartiles.values():
        assert table.shape == (177, 4) and table.notna().all(axis=None)
        # From 1986 on, small banks near failure in farm and oil states lift Q1
        before = table[:"1985"]
        assert (before.iloc[:, 3] > before.iloc[:, 0]).all()
        assert table["2015":].mean().max() < 11
    # The largest banks were the most leveraged ones, at 4% equity
    assert quartiles["vw"].loc[:"1990", "Q4_large_vw"].mean() > 22


def test_quartiles_average_the_banks(banks, quartiles):
    """The mean of the four equal-weight quartiles is the mean of all banks."""
    own = banks[(banks["equity"] > 0) & (banks["assets"] > 0)]
    y = own["assets"] / own["equity"]
    mean = y.groupby(own["date"]).mean()
    np.testing.assert_allclose(quartiles["ew"].mean(axis=1), mean, rtol=0.003)
    # The asset-weighted mean of all banks lies between the lowest and highest quartile
    weighted = (y * own["assets"]).groupby(own["date"]).sum() / own.groupby("date")["assets"].sum()
    assert weighted.between(quartiles["vw"].min(axis=1), quartiles["vw"].max(axis=1)).all()
