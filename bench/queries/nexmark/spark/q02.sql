-- SPDX-License-Identifier: Apache-2.0
-- Adapted from nexmark/nexmark (Apache-2.0) commit 6b3646c3baec701f1fa74baf938d235f742e5d3c, q2.sql.
-- mode: append
SELECT auction, price FROM bid WHERE mod(auction, 123) = 0
