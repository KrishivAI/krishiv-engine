-- SPDX-License-Identifier: Apache-2.0
-- Adapted from nexmark/nexmark (Apache-2.0) commit 6b3646c3baec701f1fa74baf938d235f742e5d3c, q10.sql.
-- mode: append
-- sink: files partitioned by dt, hm
SELECT auction, bidder, price, `dateTime`, extra,
  date_format(`dateTime`, 'yyyy-MM-dd') AS dt, date_format(`dateTime`, 'HH:mm') AS hm
FROM bid
