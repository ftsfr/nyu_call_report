Quarterly mean leverage of US commercial banks in four size groups with the same number of banks, 1976Q1 to 2020Q1. Computed from the call report file of Drechsler, Savov, and Schnabl (2017), which New York University hosts.

## Columns

| Column | Description |
|---|---|
| `unique_id` | Size group: `Q1_small_ew` (smallest banks), `Q2_ew`, `Q3_ew`, `Q4_large_ew` (largest) |
| `ds` | Last day of the quarter |
| `y` | Mean of total assets / total equity over the banks of the group |

## Before you use it

- **Groups are formed again each quarter,** so a series follows a size group and not a fixed set of banks.
- **Near-failed banks are kept.** Their leverage is so high that a single one can move the mean, mostly from 1986 to 1992 and from 2009 to 2012.
- **Q4 is a fourth of the banks, not of the assets.** It holds more than a thousand banks, from medium-sized to the largest. `ftsfr_nyu_call_report_leverage_vw_quartile` splits by assets.

## How it is built

**Data.** Banks report their balance sheet to the regulators every quarter, in the call report. We use total assets (item 2170) and total equity (item 3210). They are book values in thousands of dollars. The leverage of a bank is its total assets over its total equity, as in `ftsfr_nyu_call_report_leverage`.

**Filters.** We keep commercial banks (charter type 200), the sample of the paper. This leaves out:

- branches of foreign banks, which report almost no equity
- Edge and Agreement corporations, which are subsidiaries that the parent bank already includes in its own report
- savings institutions, industrial banks and trust companies
- bank-quarters with missing, zero or negative assets or equity

**Groups.** Each quarter, the $n_t$ banks of that quarter are ranked by total assets, from $k = 1$ (smallest) to $n_t$. The bank with rank $k$ is in group

$$
q = 1 + \left\lfloor \frac{4 (k - 1)}{n_t} \right\rfloor
$$

so each group has a fourth of the banks, give or take one.

**Mean.** With total assets $A$, total equity $E$ and $n_{q,t}$ banks in the group, each bank counts the same:

$$
y_{q,t} = \frac{1}{n_{q,t}} \sum_{i \in q} \frac{A_{i,t}}{E_{i,t}}
$$

## How close it is to the paper

The quartiles are our own construction and come from no paper. The sample of banks agrees with the paper and with the FDIC's totals. The [replication notes](../replication_notes.md) have the comparisons in detail.

## Reference

Drechsler, I., A. Savov, and P. Schnabl (2017). "The Deposits Channel of Monetary Policy." *Quarterly Journal of Economics* 132(4), 1819-1876.
