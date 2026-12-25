-- SPDX-License-Identifier: Apache-2.0
-- Adapted from nexmark/nexmark (Apache-2.0) commit 6b3646c3baec701f1fa74baf938d235f742e5d3c, q5.sql.
-- mode: append
-- modified: HOP written as window(); the self-join on the per-window maximum written as max_by, so one auction is returned where several tie (Spark never closes the windows of one side of the self-join and returns no rows)
WITH counts AS (SELECT auction, window(`dateTime`, '10 seconds', '2 seconds') AS w, count(*) AS num FROM bid GROUP BY auction, window(`dateTime`, '10 seconds', '2 seconds')),
per_window AS (SELECT w, max_by(struct(auction, num), num) AS b FROM counts GROUP BY w)
SELECT b.auction, b.num FROM per_window
