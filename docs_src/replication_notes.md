# Replication notes: NYU call report

The method in detail, comparisons with the papers, and limits of the data. For how to get the data, see the [README](../README.md).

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

## Limits of the data

- **Near-failed banks are kept.** Leverage explodes when equity is close to zero. 1,426 bank-quarters are above 100, and the largest is 21,336. Nothing is winsorised. A single such bank can move the mean of an equal-weight quartile, mostly from 1986 to 1992 and from 2009 to 2012.
- **The asset-weighted mean is above total assets / total equity.** It is above it in every quarter, on average by 1.2, 1.2, 0.6 and 0.3 for Q1 to Q4, and by up to 7.2 (Q1) in a single quarter. For the leverage of a quartile as a whole, divide its total assets by its total equity.
- **Constant cash series are dropped.** The forecasting benchmark built on these data scales errors by a series' own changes (MASE), which is undefined for a constant series. The rule removes 3 banks (14 rows) from the bank cash file and no holding company. A series with a single quarter stays.
- **Gaps:** 324 banks in the leverage file miss at least one quarter between their first and last. A bank can also leave or enter the sample when its charter type changes.
- **Banks owned by other banks** may still be counted twice in the holding company and quartile files. The source file does not name the direct owner.
