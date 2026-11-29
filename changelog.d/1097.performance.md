A hash join whose build side has up to about a million rows on one dense integer key (a TPC-DS dimension such as
`item`) now probes through a direct index once the probe has read four times the build's rows, instead of hashing
every probe row; builds whose key range is too wide are refused before any per-row work.
