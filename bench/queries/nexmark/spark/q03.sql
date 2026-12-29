-- SPDX-License-Identifier: Apache-2.0
-- Adapted from nexmark/nexmark (Apache-2.0) commit 6b3646c3baec701f1fa74baf938d235f742e5d3c, q3.sql.
-- mode: append
SELECT P.name, P.city, P.state, A.id
FROM auction AS A INNER JOIN person AS P ON A.seller = P.id
WHERE A.category = 10 AND (P.state = 'OR' OR P.state = 'ID' OR P.state = 'CA')
