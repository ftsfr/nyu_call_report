# Replication notes: NYU call report

The method in detail, comparisons with the papers, and limits of the data. For how to get the data, see the [README](../README.md).

## Sample

The file also holds institutions that are not commercial banks. We keep charter type 200, which the Federal Reserve defines as "Commercial Bank" ([MDRM](https://www.federalreserve.gov/apps/mdrm/), item RSSD9048), because the paper uses "all U.S. commercial banks" (section V.A). Edge and Agreement corporations must be left out for a second reason: a bank consolidates its majority-owned Edge and Agreement subsidiaries in its own call report ([FFIEC 031 and 041 general instructions](https://www.fdic.gov/resources/bankers/call-reports/crinst-031-041/2017/2017-03-generalinst.pdf), March 2017, p. 10). The filter is in `src/call_report_sample.py`, which also says what it leaves out and why.

**Check:** the paper's table I gives mean bank assets of $1,028 million for 1994 to 2013. The commercial banks in the file give $1,044 million, and all institutions $1,198 million.

## Comparison with published numbers

`src/compare_to_papers.py` writes both tables to `_output/`.

**The FDIC's totals for commercial banks,** at the 44 year-ends from 1976 to 2019 ([historical bank data](https://api.fdic.gov/banks/docs/)):

| | Largest gap below | Largest gap above |
|---|---|---|
| Number of banks | 1.2% | 0.1% |
| Total assets | 2.4% | 0.3% |
| Total assets / total equity (from 1984) | 0.1% | 0.7% |
| Cash / total assets, in percentage points | 0.13 | 0.09 |

The number and the assets are below the FDIC's because it counts industrial banks (charter type 340) as commercial.

**Table I, Panel D of the paper,** bank-quarters from 1994 to 2013. The paper keeps only the banks that it can match to branch data.

| | Paper | Here |
|---|---|---|
| Assets, mean ($ million) | 1,028 | 1,044 |
| Assets, standard deviation | 21,961 | 21,310 |
| Deposits / liabilities, mean (%) | 94.19 | 93.54 |
| Deposits / liabilities, standard deviation | 7.09 | 10.18 |
| Bank-quarters | 558,739 | 630,762 |

**The [`wrds_bank_premium`](https://github.com/ftsfr/wrds_bank_premium) pipeline** takes the same reports from WRDS. To 2020Q1, 99.9% of the shared bank-quarters have the same total assets, and the others differ by revisions. The samples differ a little, because the WRDS table lacks the charter type for many banks from 2001 on. It has 5,236 bank-quarters that we leave out, most of them of savings and industrial banks, and lacks 1,218 that we have.

## Where we deviate, and why

- **Industrial banks are left out,** although the FDIC counts them as commercial. The paper says "all U.S. commercial banks", and the Federal Reserve gives industrial banks their own charter type.
- **All commercial banks are kept,** also those without branches, which the paper drops from its bank-level sample.

## Definitions

- **Items:** total assets are call report item 2170, total equity is item 3210, and cash is item 0010, cash and balances due from depository institutions. Where item 0010 is missing, the authors use the sum of its parts, 0071 and 0081. They take the consolidated series (RCFD), or the domestic one (RCON) where a bank does not report the first. This is in their [variable key](https://pages.stern.nyu.edu/~pschnabl/research/CallReportVariableKey_WRDS_2021.xlsx) and [SAS code](https://pages.stern.nyu.edu/~pschnabl/research/callreport_1976_2020_WRDS.sas). The holding company is item RSSD9348.
- **Leverage** is book total assets over book total equity. Bank-quarters with zero or negative equity are left out.
- **Cash liquidity** is cash over total assets.
- **Holding company ratios** pool the commercial banks of each holding company: the sum of one item over the sum of the other. This is not the consolidated leverage of the parent, which also has nonbank subsidiaries and its own debt. A bank that does not report both items is left out of both sums. A bank with negative equity stays in, and only a company whose summed equity is zero or negative is dropped. Banks without a holding company, 35% of the bank-quarters, are not in these files.
- **Size quartiles** rank the banks with positive equity again each quarter, on that quarter's total assets, so membership changes from quarter to quarter. Ties are broken by RSSD ID, compared as text.
  - **Equal-weight:** each quartile holds 25% of the quarter's banks.
  - **Value-weight:** each quartile holds about 25% of the quarter's assets. A bank that straddles a boundary goes to the higher quartile, so the shares average 24.9%, 24.7%, 22.7% and 27.7% from Q1 to Q4. With a few very large banks the split can be coarser: Q3 falls to 14.1% in one quarter, and Q4 reaches 36.1% in another. Q4 holds 2 to 15 banks.

## Limits of the data

- **Near-failed banks are kept.** Leverage explodes when equity is close to zero. 1,426 bank-quarters are above 100, and the largest is 21,336. Nothing is winsorised. A single such bank can move the mean of an equal-weight quartile, mostly from 1986 to 1992 and from 2009 to 2012.
- **The asset-weighted mean is above total assets / total equity.** It is above it in every quarter, on average by 1.2, 1.2, 0.6 and 0.3 for Q1 to Q4, and by up to 7.2 (Q1) in a single quarter. For the leverage of a quartile as a whole, divide its total assets by its total equity.
- **Constant cash series are dropped.** The forecasting benchmark built on these data scales errors by a series' own changes (MASE), which is undefined for a constant series. The rule removes 3 banks (14 rows) from the bank cash file and no holding company. A series with a single quarter stays.
- **Gaps:** 324 banks in the leverage file miss at least one quarter between their first and last. A bank can also leave or enter the sample when its charter type changes.
- **One pandemic quarter.** The file ends in 2020Q1, when total assets / total equity rose by 8.5%, the largest change of the sample.
- **Banks owned by other banks** may still be counted twice in the holding company and quartile files. The source file does not name the direct owner.

## Tests

`uv run pytest` checks three things. Tests that need the call report file are skipped if it is not in `_data/`.

- **The code** (`test_call_report.py`): made-up reports with known answers.
- **The input** (`test_inputs.py`): balance sheets that balance, units, charter types, the largest banks, and banks that failed.
- **The output** (`test_outputs.py`): the FDIC's totals, Table I of the paper, and economics, e.g. more equity after the capital rules of 1991 and more cash since 2008.
