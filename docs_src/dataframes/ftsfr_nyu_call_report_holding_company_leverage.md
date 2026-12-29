Quarterly leverage of the US commercial banks of each bank holding company, taken together, 1976Q1 to 2020Q1. Computed from the call report file of Drechsler, Savov, and Schnabl (2017), which New York University hosts.

## Columns

| Column | Description |
|---|---|
| `unique_id` | Identifier of the bank holding company (BHC ID, an RSSD ID) |
| `ds` | Last day of the quarter |
| `y` | Sum of total assets / sum of total equity. 10 means that equity is 10% of assets |

## Before you use it

- **This is not the consolidated company.** Only its commercial banks are included, not its other subsidiaries or the debt of the parent.
- **Most companies have one bank.** In 88% of the rows the ratio is that of a single bank.
- **Banks without a holding company are not included.** They are 35% of the bank-quarters.
- **A bank owned by another bank may be counted twice,** because the source does not name the direct owner.
- **Near-failed banks are kept,** and nothing is winsorized. Leverage explodes when equity is close to zero, and the largest value is 14,699.

## How it is built

**Data.** Banks report their balance sheet to the regulators every quarter, in the call report. We use total assets (item 2170) and total equity (item 3210). They are book values in thousands of dollars.

**Filters.** We keep commercial banks (charter type 200), the sample of the paper. This leaves out:

- branches of foreign banks, which report almost no equity
- Edge and Agreement corporations, which are subsidiaries that the parent bank already includes in its own report
- savings institutions, industrial banks and trust companies
- banks that do not report both items, and companies whose banks together have zero or negative equity

**Pooling.** Each bank belongs to the holding company that it reports for that quarter. For the banks $i$ of holding company $h$ at the end of quarter $t$, with total assets $A$ and total equity $E$:

$$
y_{h,t} = \frac{\sum_{i \in h} A_{i,t}}{\sum_{i \in h} E_{i,t}}
$$

This is the mean leverage of the banks, weighted by their equity. A bank with negative equity stays in the sums and lowers the equity of the group.

## How close it is to the paper

The paper does not define this ratio, so we compare the sample. Mean bank assets for 1994 to 2013 are USD 1,044 million here and USD 1,028 million in the paper. Total assets over total equity of all banks together is within 0.7% of the FDIC's number at every year-end from 1984 to 2019. The [replication notes](../replication_notes.md) have the comparisons in detail.

## Reference

Drechsler, I., A. Savov, and P. Schnabl (2017). "The Deposits Channel of Monetary Policy." *Quarterly Journal of Economics* 132(4), 1819-1876.
