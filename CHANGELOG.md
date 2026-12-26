# Changelog

## December 2026

Data built before December 2026 should be rebuilt.

- **All institutions were used, not only commercial banks.** 115,716 of the 1,849,957 rows of the bank leverage file belonged to others. Most foreign branches report no equity, and the others next to none: Credit Lyonnais New York had a "leverage" of 36,527 in 1979Q2. The values of the commercial banks themselves have not changed.
- **Edge corporations were counted twice.** These are subsidiaries that the parent bank already consolidates in its own report (see [Sample](docs_src/replication_notes.md#sample)). Some reported equity but no assets, which lowered leverage further. JPMorgan's leverage was 8.6 and not 15.2 in 2000Q1, and 8.5 and not 12.6 in 2012Q1. Leaving out Edge and Agreement corporations alone changes 4,087 holding company values by more than 1%, and 816 by more than 10%. All the corrections together change 6,760 and 1,785.
- **Missing cash was summed as zero** in the holding company cash file.
- **Banks were ranked once,** on their assets in the first quarter they appear, in the dollars of that quarter. The value-weight Q4, described as 25% of assets, held 4% of them on average and was a single bank for most of the sample. It was empty from 1999Q3 to 2001Q1, so the file had 701 rows. JPMorgan Chase Bank and Citibank were in Q3.

The largest value of each value-weight quartile shows the effect:

| | Q1 | Q2 | Q3 | Q4 |
|---|---|---|---|---|
| Before | 35.0 | 433.6 | 26.1 | 165.5 |
| Now | 18.6 | 20.8 | 22.2 | 26.9 |
