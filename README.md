# NYU Call Report

Quarterly leverage and cash ratios of US commercial banks, from 1976Q1 to 2020Q1.

**Replication.** The sample matches Table I in Drechsler, Savov and Schnabl (2017): mean bank assets for 1994-2013 are $1,044 million here and $1,028 million in the paper (see the [replication notes](docs_src/replication_notes.md#sample)).

## What you get

| File in `_data/`, each starting with `ftsfr_nyu_call_report_` | Content | Series |
|---|---|---|
| `leverage.parquet` | Total assets / total equity of each bank | 20,742 |
| `cash_liquidity.parquet` | Cash / total assets of each bank | 20,769 |
| `holding_company_leverage.parquet` | Leverage of each holding company's banks together | 13,207 |
| `holding_company_cash_liquidity.parquet` | Cash ratio of each holding company's banks together | 13,207 |
| `leverage_ew_quartile.parquet` | Mean leverage by size, with the same number of banks in each quartile | 4 |
| `leverage_vw_quartile.parquet` | Asset-weighted mean leverage by size, with about the same assets in each quartile | 4 |

Columns: `unique_id` (RSSD ID of the bank, BHC ID of the holding company, or the quartile), `ds` (quarter end) and `y`.

## Quickstart

You need [uv](https://docs.astral.sh/uv/getting-started/installation/). No account is required.

```bash
uv tool install chartbook-cli  # once, for every project
git clone https://github.com/ftsfr/nyu_call_report.git
cd nyu_call_report
uv run doit
```

The files are written to `_data/`, and a site with charts and documentation to `docs/index.html`.

### Check that your data match ours

To match the data used on the current version of the FTSFR website, run:

```bash
uv run chartbook lock --check
```

It compares your files with the hashes in `chartbook.lock`. They match if every line has a ✓: `exact match`, or
`rows match through <date>` if your pull has newer rows. A ✗ names the dates that differ, for example because the source
has revised its data.

## Before you use the data

- **Near-failed banks are kept.** Leverage explodes when equity is close to zero, and a single bank can move the mean of an equal-weight quartile.
- **Holding company ratios cover the commercial banks only,** not the consolidated company. Banks without a holding company, 35% of the bank-quarters, are not in those files.
- **Quartiles are formed again each quarter,** so their members change.
- **Banks with zero or negative equity are left out** of the leverage files.
- **Some banks have gaps** between their first and last quarter.

## Method

We keep the commercial banks (charter type 200) of the call report file and compute the ratios. The ratios and quartiles are our own construction; the papers do not define them.

## Data sources

- **[NYU Stern](https://pages.stern.nyu.edu/~pschnabl/data/data_callreport.htm):** the call report file of Drechsler, Savov and Schnabl. The authors allow non-commercial use free of charge and ask users to cite at least one of the two papers below.

## References

- Drechsler, I., A. Savov, and P. Schnabl (2017). "The Deposits Channel of Monetary Policy." *Quarterly Journal of Economics* 132(4), 1819-1876.
- Drechsler, I., A. Savov, and P. Schnabl (2021). "Banking on Deposits: Maturity Transformation without Interest Rate Risk." *Journal of Finance* 76(3), 1091-1143.

## More

- [Documentation of each file](docs_src/dataframes/): what it holds and how it is computed
- [Replication notes](docs_src/replication_notes.md): the method in detail, comparisons with the papers, and limits of the data
- [Changelog](CHANGELOG.md): changes to the data
