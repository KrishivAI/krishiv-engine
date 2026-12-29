-- SPDX-License-Identifier: Apache-2.0
-- Adapted from nexmark/nexmark (Apache-2.0) commit 6b3646c3baec701f1fa74baf938d235f742e5d3c, q18.sql.
-- mode: update
-- modified: ROW_NUMBER() <= 1 written as max_by: Spark streaming has no ranking windows
SELECT auction, bidder, last.price, last.channel, last.url, last.`dateTime`, last.extra
FROM (SELECT bidder, auction, max_by(struct(price, channel, url, `dateTime`, extra), `dateTime`) AS last
      FROM bid GROUP BY bidder, auction)
