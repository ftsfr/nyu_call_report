"""
Does the call report file of Drechsler, Savov and Schnabl look like US banks?

The limits come from accounting and from the rules of bank supervision. If a new file fails
one of them, look at the data before changing the limit.
"""

import pandas as pd
import pytest

BRANCH, SAVINGS_BANK, EDGE = "0", "300", "400"
NOT_BANKS = [BRANCH, EDGE, "420"]


def test_one_report_per_filer_and_quarter(filers):
    assert not filers.duplicated(["rssdid", "date"]).any()
    dates = pd.DatetimeIndex(sorted(filers["date"].unique()))
    assert dates.equals(pd.date_range("1976-03-31", dates[-1], freq="QE"))


def test_the_charter_type_is_known(filers):
    """The sample is chosen by it. The WRDS table lacks it for half of the banks in 2001."""
    assert filers["chartertype"].isna().sum() < 50
    december = filers[filers["date"].dt.month == 12]
    count = december.groupby([december["date"].dt.year, "chartertype"]).size().unstack()
    # Foreign banks report 190 to 650 branches after the International Banking Act of 1978.
    # Most are missing in 2012Q4. Savings banks peak in 2012, when they all had to file.
    assert count.loc[1980:2019, BRANCH].drop(2012).between(190, 650).all()
    assert count.loc[:2019, SAVINGS_BANK].between(260, 720).all()


def test_the_balance_sheet_balances(filers):
    """Assets are liabilities plus equity, to 1% (minority interests are apart)."""
    banks = filers[~filers["chartertype"].isin(NOT_BANKS) & (filers["assets"] > 0)]
    gap = (banks["liabilities"] + banks["equity"] - banks["assets"]).abs()
    assert (gap > 0.01 * banks["assets"]).mean() < 0.01


def test_parts_are_not_larger_than_total_assets(filers):
    """Assets, equity, loans, cash and deposits must be in the same unit."""
    banks = filers[~filers["chartertype"].isin(NOT_BANKS) & (filers["assets"] > 0)]
    assert not (banks["equity"] > banks["assets"]).any()
    assert (banks["loans"] > banks["assets"]).mean() < 0.001
    assert (banks["cash"] > banks["assets"]).mean() < 0.0001
    assert (banks["deposits"] > 1.02 * banks["assets"]).mean() < 0.001


@pytest.mark.parametrize(
    "name,rssdid,assets,equity",
    [
        ("JPMorgan Chase Bank", "852218", 2338, 246),
        ("Bank of America", "480228", 1853, 212),
        ("Wells Fargo Bank", "451965", 1713, 167),
        ("Citibank", "476810", 1454, 150),
    ],
)
def test_the_large_banks_at_the_end_of_2019(banks, name, rssdid, assets, equity):
    """In billions of dollars, so the file is in thousands. RSSD IDs are not mixed up."""
    row = banks[(banks["rssdid"] == rssdid) & (banks["date"] == "2019-12-31")]
    assert row["assets"].item() / 1e6 == pytest.approx(assets, rel=0.01)
    assert row["equity"].item() / 1e6 == pytest.approx(equity, rel=0.01)


@pytest.mark.parametrize(
    "name,rssdid,last",
    [
        ("Colonial Bank", "570231", "2009-06-30"),  # failed on August 14, 2009
        ("Wachovia Bank", "484422", "2009-12-31"),  # merged into Wells Fargo in March 2010
    ],
)
def test_no_survivorship(banks, name, rssdid, last):
    """A bank that failed or merged stays in the data up to its last report."""
    assert banks.loc[banks["rssdid"] == rssdid, "date"].max() == pd.Timestamp(last)


def test_a_bank_belongs_to_the_holding_company_of_the_quarter(banks):
    """Not to its last one: Wells Fargo & Company bought Wachovia at the end of 2008."""
    wachovia = banks[banks["rssdid"] == "484422"].set_index("date")["bhcid"]
    assert wachovia["2008-09-30"] == "1073551"
    assert wachovia["2009-03-31"] == "1120754"
