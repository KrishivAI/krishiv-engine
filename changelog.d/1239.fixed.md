A JSON line or a JSON file read whole now reserves memory for the value tree it parses as well as its text, so a
record such as `[1,1,1,...]` (one tree node per two bytes) no longer under-reserves.
