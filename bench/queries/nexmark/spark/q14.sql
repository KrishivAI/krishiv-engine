-- SPDX-License-Identifier: Apache-2.0
-- Adapted from nexmark/nexmark (Apache-2.0) commit 6b3646c3baec701f1fa74baf938d235f742e5d3c, q14.sql.
-- mode: append
-- modified: count_char UDF written with length and replace
SELECT auction, bidder, 0.908 * price AS price,
  CASE WHEN hour(`dateTime`) >= 8 AND hour(`dateTime`) <= 18 THEN 'dayTime'
       WHEN hour(`dateTime`) <= 6 OR hour(`dateTime`) >= 20 THEN 'nightTime'
       ELSE 'otherTime' END AS bidTimeType,
  `dateTime`, extra, length(extra) - length(replace(extra, 'c', '')) AS c_counts
FROM bid WHERE 0.908 * price > 1000000 AND 0.908 * price < 50000000
