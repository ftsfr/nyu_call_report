"""
Compare the sample with published numbers. Writes two files to _output:

- fdic_comparison.csv: number of commercial banks, total assets, leverage and cash ratio at
  each year-end, next to the FDIC's own totals
- deposits_channel_table1.csv: table I, panel D of Drechsler, Savov and Schnabl (2017)
"""

import sys

sys.path.insert(1, "./src/")

import chartbook
import pandas as pd

import call_report_sample

BASE_DIR = chartbook.env.get_project_root()
DATA_DIR = BASE_DIR / "_data"
OUTPUT_DIR = BASE_DIR / "_output"

# Insured commercial banks at year-end: number, then total assets, equity, and cash and
# balances due in billions of dollars. FDIC historical bank data,
# https://api.fdic.gov/banks/summary, CB_SI = CB, all states and territories, read in
# December 2026. Equity starts in 1984.
FDIC = {
    1976: (14_410, 1_182.4, None, 203.8),
    1977: (14_411, 1_339.4, None, 243.0),
    1978: (14_391, 1_507.9, None, 274.0),
    1979: (14_364, 1_691.8, None, 306.6),
    1980: (14_434, 1_855.7, None, 331.9),
    1981: (14_414, 2_029.0, None, 327.4),
    1982: (14_451, 2_193.3, None, 334.2),
    1983: (14_469, 2_342.1, None, 341.9),
    1984: (14_496, 2_508.9, 154.1, 323.7),
    1985: (14_417, 2_730.7, 169.1, 340.7),
    1986: (14_210, 2_940.7, 182.1, 379.3),
    1987: (13_723, 2_999.9, 180.7, 358.3),
    1988: (13_137, 3_130.8, 196.5, 355.6),
    1989: (12_715, 3_299.4, 204.8, 350.2),
    1990: (12_347, 3_389.5, 218.6, 318.0),
    1991: (11_927, 3_430.7, 231.7, 304.9),
    1992: (11_467, 3_506.2, 263.5, 298.1),
    1993: (10_961, 3_707.1, 296.6, 273.0),
    1994: (10_453, 4_012.1, 312.2, 303.6),
    1995: (9_943, 4_315.2, 349.8, 306.5),
    1996: (9_530, 4_582.2, 375.6, 336.1),
    1997: (9_144, 5_018.5, 418.0, 355.1),
    1998: (8_775, 5_442.6, 462.2, 356.7),
    1999: (8_582, 5_735.1, 479.7, 366.5),
    2000: (8_315, 6_245.6, 530.4, 369.9),
    2001: (8_082, 6_552.3, 593.6, 390.3),
    2002: (7_887, 7_076.8, 647.4, 383.8),
    2003: (7_767, 7_601.0, 691.8, 387.4),
    2004: (7_628, 8_420.1, 850.6, 387.6),
    2005: (7_523, 9_046.9, 912.9, 400.4),
    2006: (7_397, 10_097.7, 1030.5, 433.1),
    2007: (7_279, 11_181.9, 1143.5, 482.3),
    2008: (7_077, 12_313.1, 1154.5, 1041.9),
    2009: (6_829, 11_826.8, 1288.4, 977.1),
    2010: (6_519, 12_069.4, 1337.9, 922.9),
    2011: (6_275, 12_650.5, 1403.8, 1197.2),
    2012: (6_072, 13_387.5, 1486.8, 1335.2),
    2013: (5_847, 13_673.1, 1518.7, 1632.5),
    2014: (5_607, 14_474.7, 1606.8, 1854.5),
    2015: (5_340, 14_893.2, 1675.8, 1686.4),
    2016: (5_112, 15_627.8, 1737.9, 1738.3),
    2017: (4_918, 16_217.9, 1825.0, 1833.0),
    2018: (4_717, 16_728.1, 1888.6, 1617.3),
    2019: (4_526, 17_491.8, 1985.8, 1594.3),
}
FDIC_COLUMNS = ["banks", "assets", "equity", "cash"]

# Table I, panel D: bank-quarters from 1994 to 2013 that match the paper's branch data
PAPER_YEARS = (1994, 2013)
PAPER = {
    "assets, mean (millions)": 1_028,
    "assets, st. dev. (millions)": 21_961,
    "deposits / liabilities, mean (%)": 94.19,
    "deposits / liabilities, st. dev. (%)": 7.09,
    "bank-quarters": 558_739,
}


def compare_with_fdic(banks):
    """
    One row per year-end. Leverage is total assets over total equity of all banks together.
    Gaps are in percent of the FDIC's number, and in percentage points for the cash ratio.
    """
    december = banks[(banks["date"].dt.month == 12) & (banks["assets"] > 0)]
    by_year = december.groupby(december["date"].dt.year)
    ours = by_year[["assets", "equity", "cash"]].sum() / 1e6
    ours.insert(0, "banks", by_year.size())
    fdic = pd.DataFrame.from_dict(FDIC, orient="index", columns=FDIC_COLUMNS).astype(float)
    table = pd.DataFrame(index=ours.index.intersection(fdic.index).rename("year"))
    for name, df in [("", ours), ("_fdic", fdic)]:
        table["banks" + name] = df["banks"]
        table["assets" + name] = df["assets"]
        table["leverage" + name] = df["assets"] / df["equity"]
        table["cash" + name] = df["cash"] / df["assets"] * 100
    for name in ["banks", "assets", "leverage"]:
        table[name + "_gap"] = (table[name] / table[name + "_fdic"] - 1) * 100
    table["cash_gap"] = table["cash"] - table["cash_fdic"]
    return table


def table1(banks):
    """Table I, panel D, for all commercial banks. banks has liabilities and deposits."""
    sample = banks[banks["date"].dt.year.between(*PAPER_YEARS) & (banks["assets"] > 0)]
    assets = sample["assets"] / 1e3
    # The paper's banks have branches, so they have deposits
    share = (sample["deposits"] / sample["liabilities"] * 100)[sample["deposits"] > 0]
    values = [assets.mean(), assets.std(), share.mean(), share.std(), len(sample)]
    ours = pd.Series([float(v) for v in values], index=list(PAPER))
    return pd.DataFrame({"paper": pd.Series(PAPER, dtype=float), "ours": ours})


def load_sample(data_dir=DATA_DIR):
    """The commercial banks with two more columns than the datasets need."""
    return call_report_sample.load_commercial_banks(
        data_dir, extra_columns=["liabilities", "deposits"]
    )


def main():
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    banks = load_sample()
    fdic = compare_with_fdic(banks)
    fdic.round(2).to_csv(OUTPUT_DIR / "fdic_comparison.csv")
    print(fdic.filter(regex="_gap").round(2).to_string())
    paper = table1(banks)
    paper.round(2).to_csv(OUTPUT_DIR / "deposits_channel_table1.csv")
    print(paper.round(2).to_string())


if __name__ == "__main__":
    main()
