Quarterly asset-weighted mean leverage of US commercial banks in four size groups with about the same total assets, 1976Q1 to 2020Q1. Computed from the call report file of Drechsler, Savov, and Schnabl (2017), which New York University hosts.

## Columns

| Column | Description |
|---|---|
| `unique_id` | Size group: `Q1_small_vw` (smallest banks), `Q2_vw`, `Q3_vw`, `Q4_large_vw` (largest) |
| `ds` | Last day of the quarter |
| `y` | Mean of total assets / total equity over the banks of the group, weighted by total assets |

## Before you use it

- **Groups are formed again each quarter,** so a series follows a size group and not a fixed set of banks.
- **The largest groups hold few banks:** Q4 has 2 to 15 and Q3 has 3 to 84, while Q1 has thousands. One large bank can move them.
- **The shares are not exactly 25%.** They average 24.9%, 24.7%, 22.7% and 27.7% of assets from Q1 to Q4.
- **The mean is above the group's total assets over its total equity,** on average by 1.2, 1.2, 0.6 and 0.3 from Q1 to Q4.

## How it is built

**Data.** Banks report their balance sheet to the regulators every quarter, in the call report. We use total assets (item 2170) and total equity (item 3210). They are book values in thousands of dollars. The leverage of a bank is its total assets over its total equity, as in `ftsfr_nyu_call_report_leverage`.

**Filters.** We keep commercial banks (charter type 200), the sample of the paper. This leaves out:

- branches of foreign banks, which report almost no equity
- Edge and Agreement corporations, which are subsidiaries that the parent bank already includes in its own report
- savings institutions, industrial banks and trust companies
- bank-quarters with missing, zero or negative assets or equity

**Groups.** Each quarter, the banks of that quarter are ranked by total assets $A$, starting with the smallest. For each bank we take the share of all assets that it holds together with all smaller banks:

$$
S_{k,t} = \frac{\sum_{j \le k} A_{j,t}}{\sum_{j} A_{j,t}}
$$

Q1 has the banks with $S \le 0.25$, Q2 those up to 0.50, Q3 those up to 0.75, and Q4 the rest. A bank that straddles a boundary is therefore in the higher group.

**Mean.** With total equity $E$, each bank counts in proportion to its assets in the same quarter:

$$
y_{q,t} = \frac{\sum_{i \in q} A_{i,t} \, (A_{i,t} / E_{i,t})}{\sum_{i \in q} A_{i,t}}
$$

## How close it is to the paper

The quartiles are our own construction and come from no paper. The sample of banks agrees with the paper and with the FDIC's totals. The [replication notes](../replication_notes.md) have the comparisons in detail.

## Reference

Drechsler, I., A. Savov, and P. Schnabl (2017). "The Deposits Channel of Monetary Policy." *Quarterly Journal of Economics* 132(4), 1819-1876.
