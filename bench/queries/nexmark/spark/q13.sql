-- SPDX-License-Identifier: Apache-2.0
-- Adapted from nexmark/nexmark (Apache-2.0) commit 6b3646c3baec701f1fa74baf938d235f742e5d3c, q13.sql.
-- mode: append
-- modified: FOR SYSTEM_TIME AS OF lookup join written as a stream-static join
SELECT B.auction, B.bidder, B.price, B.`dateTime`, S.value
FROM bid B JOIN side_input S ON mod(B.auction, 10000) = S.key
