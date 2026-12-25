-- SPDX-License-Identifier: Apache-2.0
-- Adapted from nexmark/nexmark (Apache-2.0) commit 6b3646c3baec701f1fa74baf938d235f742e5d3c, q8.sql.
-- mode: append
-- modified: TUMBLE table function written as window()
SELECT P.id, P.name, P.w.start AS starttime
FROM (SELECT id, name, window(`dateTime`, '10 seconds') AS w FROM person GROUP BY id, name, window(`dateTime`, '10 seconds')) P
JOIN (SELECT seller, window(`dateTime`, '10 seconds') AS w FROM auction GROUP BY seller, window(`dateTime`, '10 seconds')) A
ON P.id = A.seller AND P.w = A.w
