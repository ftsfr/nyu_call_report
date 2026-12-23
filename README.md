# NYU Call Report Pipeline

Quarterly leverage and cash ratios of U.S. commercial banks, 1976Q1 to 2020Q1, from the call report file that Drechsler, Savov and Schnabl post at NYU Stern.

> **Data built before December 2026 should be rebuilt.** The files mixed in foreign bank branches and other institutions, counted some subsidiaries twice in the holding company sums, and ranked banks into size quartiles only once. See [what was wrong](#what-was-wrong-in-earlier-versions).

## Data Source

The data come from [NYU Stern](https://pages.stern.nyu.edu/~pschnabl/data/data_callreport.htm). The authors' page allows use for non-commercial purposes, free of charge, and asks users to cite at least one of the two papers in the [references](#references).

## Outputs

All six files are in `_data` and have the columns `unique_id`, `ds` (quarter end) and `y`.

| File | `y` | `unique_id` | Series | Rows |
|---|---|---|---|---|
| `ftsfr_nyu_call_report_leverage.parquet` | Total assets / total equity | Bank (RSSD ID) | 20,742 | 1,734,241 |
| `ftsfr_nyu_call_report_cash_liquidity.parquet` | Cash / total assets | Bank (RSSD ID) | 20,769 | 1,736,147 |
| `ftsfr_nyu_call_report_holding_company_leverage.parquet` | Total assets / total equity, pooled | Holding company (BHC ID) | 13,207 | 816,692 |
| `ftsfr_nyu_call_report_holding_company_cash_liquidity.parquet` | Cash / total assets, pooled | Holding company (BHC ID) | 13,207 | 817,384 |
| `ftsfr_nyu_call_report_leverage_ew_quartile.parquet` | Mean leverage | Size quartile by number of banks | 4 | 708 |
| `ftsfr_nyu_call_report_leverage_vw_quartile.parquet` | Asset-weighted mean leverage | Size quartile by total assets | 4 | 708 |

The 2017 paper defines neither ratio. The 2021 paper uses equity / assets, the inverse of our leverage. Neither has series by size quartile. The ratios and the quartiles are this repo's own construction. What we take from the papers is the data and the sample.

## Sample

The file also holds institutions that are not commercial banks. We keep charter type 200, which the Federal Reserve defines as "Commercial Bank" ([MDRM](https://www.federalreserve.gov/apps/mdrm/), item RSSD9048), because the paper uses "all U.S. commercial banks" (section V.A). Edge and Agreement corporations must be left out for a second reason: a bank consolidates its majority-owned Edge and Agreement subsidiaries in its own call report ([FFIEC 031 and 041 general instructions](https://www.fdic.gov/resources/bankers/call-reports/crinst-031-041/2017/2017-03-generalinst.pdf), March 2017, p. 10). The filter is in `src/call_report_sample.py`, which also says what it leaves out and why.

**Check:** the paper's table I gives mean bank assets of $1,028 million for 1994 to 2013. The commercial banks in the file give $1,044 million, and all institutions $1,198 million.

## Definitions

- **Leverage** is book total assets over book total equity. Bank-quarters with zero or negative equity are left out.
- **Cash liquidity** is cash over total assets.
- **Holding company ratios** pool the commercial banks of each holding company: the sum of one item over the sum of the other. This is not the consolidated leverage of the parent, which also has nonbank subsidiaries and its own debt. A bank that does not report both items is left out of both sums. Banks without a holding company, 35% of the bank-quarters, are not in these files.
- **Size quartiles** rank the banks with positive equity again each quarter, on that quarter's total assets, so membership changes from quarter to quarter. Ties are broken by RSSD ID.
  - **Equal-weight:** each quartile holds 25% of the quarter's banks.
  - **Value-weight:** each quartile holds about 25% of the quarter's assets. A bank that straddles a boundary goes to the higher quartile, so the shares average 24.9%, 24.7%, 22.7% and 27.7% from Q1 to Q4. With a few very large banks the split can be coarser: Q3 falls to 14.1% in one quarter, and Q4 reaches 36.1% in another. Q4 holds 2 to 15 banks.

## Things to know before using the data

- **Near-failed banks are kept.** Leverage explodes when equity is close to zero. 1,426 bank-quarters are above 100, and the largest is 21,336. Nothing is winsorised. A single such bank can move the mean of an equal-weight quartile, mostly from 1986 to 1992 and from 2009 to 2012.
- **The asset-weighted mean is above total assets / total equity.** It is above it in every quarter, on average by 1.2, 1.2, 0.6 and 0.3 for Q1 to Q4, and by up to 7.2 (Q1) in a single quarter. For the leverage of a quartile as a whole, divide its total assets by its total equity.
- **Constant cash series are dropped.** The forecasting benchmark built on these data scales errors by a series' own changes (MASE), which is undefined for a constant series. The rule removes 3 banks (14 rows) from the bank cash file and no holding company. A series with a single quarter stays.
- **Gaps:** 324 banks in the leverage file miss at least one quarter between their first and last. A bank can also leave or enter the sample when its charter type changes.
- **Banks owned by other banks** may still be counted twice in the holding company and quartile files. The source file does not name the direct owner.

## What was wrong in earlier versions

- **All institutions were used, not only commercial banks.** 115,716 of the 1,849,957 rows of the bank leverage file belonged to others. Most foreign branches report no equity, and the others next to none: Credit Lyonnais New York had a "leverage" of 36,527 in 1979Q2. The values of the commercial banks themselves have not changed.
- **Edge corporations were counted twice.** These are subsidiaries that the parent bank already consolidates in its own report (see [Sample](#sample)). Some reported equity but no assets, which lowered leverage further. JPMorgan's leverage was 8.6 and not 15.2 in 2000Q1, and 8.5 and not 12.6 in 2012Q1. Leaving out Edge and Agreement corporations alone changes 4,087 holding company values by more than 1%, and 816 by more than 10%. All the corrections together change 6,760 and 1,785.
- **Missing cash was summed as zero** in the holding company cash file.
- **Banks were ranked once,** on their assets in the first quarter they appear, in the dollars of that quarter. The value-weight Q4, described as 25% of assets, held 4% of them on average and was a single bank for most of the sample. It was empty from 1999Q3 to 2001Q1, so the file had 701 rows. JPMorgan Chase Bank and Citibank were in Q3.

The largest value of each value-weight quartile shows the effect:

| | Q1 | Q2 | Q3 | Q4 |
|---|---|---|---|---|
| Before | 35.0 | 433.6 | 26.1 | 165.5 |
| Now | 18.6 | 20.8 | 22.2 | 26.9 |

## Usage

1. Install [uv](https://docs.astral.sh/uv/getting-started/installation/). On the first run it installs Python and every
   package, at the versions in `uv.lock`

2. Run the pipeline:
   ```bash
   uv run doit
   ```

3. View the generated documentation in `docs/index.html`

Run the tests, which need no real data, with `uv run python -m pytest tests`.

## References

- Drechsler, I., A. Savov, and P. Schnabl (2017). "The Deposits Channel of Monetary Policy." *Quarterly Journal of Economics* 132(4), 1819-1876.
- Drechsler, I., A. Savov, and P. Schnabl (2021). "Banking on Deposits: Maturity Transformation without Interest Rate Risk." *Journal of Finance* 76(3), 1091-1143.
