Quarterly cash ratio of each US commercial bank, 1976Q1 to 2020Q1: cash over total assets. Computed from the call report file of Drechsler, Savov, and Schnabl (2017), which New York University hosts.

## Columns

| Column | Description |
|---|---|
| `unique_id` | RSSD ID of the bank, the Federal Reserve's identifier |
| `ds` | Last day of the quarter |
| `y` | Cash / total assets, as a decimal between 0 and 1 |

## Before you use it

- **Cash includes balances at other banks and at the Federal Reserve.** The ratio rises after 2008, when banks began to hold large reserves.
- **Constant series are left out,** because the forecasting benchmark built on these data cannot scale their errors. These are 3 banks (14 rows) with nothing but cash.

## How it is built

**Data.** Banks report their balance sheet to the regulators every quarter, in the call report. We use total assets (item 2170) and cash and balances due from other banks (item 0010). They are book values in thousands of dollars.

**Filters.** We keep commercial banks (charter type 200), the sample of the paper. This leaves out:

- branches of foreign banks, which report almost no equity
- Edge and Agreement corporations, which are subsidiaries that the parent bank already includes in its own report
- savings institutions, industrial banks and trust companies
- bank-quarters with missing or zero assets, or with missing or negative cash

**Cash ratio.** For bank $i$ at the end of quarter $t$, with cash $C$ and total assets $A$:

$$
y_{i,t} = \frac{C_{i,t}}{A_{i,t}}
$$

## How close it is to the paper

The paper does not define this ratio, so we compare the sample. Mean bank assets for 1994 to 2013 are USD 1,044 million here and USD 1,028 million in the paper. Total cash over total assets of all banks together is within 0.13 percentage points of the FDIC's number at every year-end from 1976 to 2019. The [replication notes](../replication_notes.md) have the comparisons in detail.

## Reference

Drechsler, I., A. Savov, and P. Schnabl (2017). "The Deposits Channel of Monetary Policy." *Quarterly Journal of Economics* 132(4), 1819-1876.
