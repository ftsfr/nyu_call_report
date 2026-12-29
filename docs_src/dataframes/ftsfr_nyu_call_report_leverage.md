Quarterly leverage of each US commercial bank, 1976Q1 to 2020Q1: total assets over total equity. Computed from the call report file of Drechsler, Savov, and Schnabl (2017), which New York University hosts.

## Columns

| Column | Description |
|---|---|
| `unique_id` | RSSD ID of the bank, the Federal Reserve's identifier |
| `ds` | Last day of the quarter |
| `y` | Total assets / total equity. 10 means that equity is 10% of assets |

## Before you use it

- **Near-failed banks are kept,** and nothing is winsorized. Leverage explodes when equity is close to zero: 1,426 values are above 100, and the largest is 21,336.
- **Banks with zero or negative equity are missing** in those quarters.
- **Some banks have gaps.** 324 of the 20,742 banks miss at least one quarter between their first and last.

## How it is built

**Data.** Banks report their balance sheet to the regulators every quarter, in the call report. We use total assets (item 2170) and total equity (item 3210). They are book values in thousands of dollars.

**Filters.** We keep commercial banks (charter type 200), the sample of the paper. This leaves out:

- branches of foreign banks, which report almost no equity
- Edge and Agreement corporations, which are subsidiaries that the parent bank already includes in its own report
- savings institutions, industrial banks and trust companies
- bank-quarters with missing, zero or negative assets or equity

**Leverage.** For bank $i$ at the end of quarter $t$, with total assets $A$ and total equity $E$:

$$
y_{i,t} = \frac{A_{i,t}}{E_{i,t}}
$$

## How close it is to the paper

The paper does not define this ratio, so we compare the sample. Mean bank assets for 1994 to 2013 are USD 1,044 million here and USD 1,028 million in the paper. Total assets over total equity of all banks together is within 0.7% of the FDIC's number at every year-end from 1984 to 2019. The [replication notes](../replication_notes.md) have the comparisons in detail.

## Reference

Drechsler, I., A. Savov, and P. Schnabl (2017). "The Deposits Channel of Monetary Policy." *Quarterly Journal of Economics* 132(4), 1819-1876.
