-- SPDX-License-Identifier: Apache-2.0
-- Adapted from nexmark/nexmark (Apache-2.0) commit 6b3646c3baec701f1fa74baf938d235f742e5d3c, q7.sql.
-- mode: append
-- modified: TUMBLE table function written as window()
SELECT B.auction, B.price, B.bidder, B.`dateTime`, B.extra
FROM bid B JOIN (
  SELECT window(`dateTime`, '10 seconds') AS w, max(price) AS maxprice FROM bid GROUP BY window(`dateTime`, '10 seconds')
) B1 ON B.price = B1.maxprice AND B.`dateTime` BETWEEN B1.w.end - INTERVAL '10' SECOND AND B1.w.end
