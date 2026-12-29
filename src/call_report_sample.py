"""
Load the sample behind all the datasets of this repo: U.S. commercial banks.

The data file of Drechsler, Savov and Schnabl (2017) also holds institutions that are
not commercial banks. Their paper uses "all U.S. commercial banks" (section V.A),
which is charter type 200 (Federal Reserve MDRM, item RSSD9048). The other charter
types must not be used here:

- Branches (0), mostly of foreign banks, report no equity or next to none, so
  assets / equity means nothing for them.
- Edge and Agreement corporations (400) are subsidiaries. A bank consolidates the ones
  it majority-owns in its own report (FFIEC 031 and 041 general instructions), so a
  holding company sum would count them twice. Code 420, used until 1999, is not in the
  current MDRM list. The names under it are similar institutions.
- Nondeposit trust companies (250), savings institutions (300 to 320), industrial
  banks (340) and the rest are not commercial banks. Many savings institutions only
  file from 2012.
"""

import pandas as pd

COMMERCIAL_BANK = "200"
COLUMNS = ["rssdid", "chartertype", "bhcid", "date", "assets", "equity", "cash"]


def load_commercial_banks(data_dir, extra_columns=()):
    """Load the balance sheet items used in this repo, for commercial banks only."""
    # Read by column: the file has 187 columns and takes gigabytes in memory
    df = pd.read_parquet(
        data_dir / "nyu_call_report.parquet",
        columns=[*COLUMNS, *extra_columns],
    )
    return df[df["chartertype"] == COMMERCIAL_BANK].reset_index(drop=True)
