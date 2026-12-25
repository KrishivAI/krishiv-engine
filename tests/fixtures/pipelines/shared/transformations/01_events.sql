CREATE STREAMING TABLE shared_events AS SELECT k, v FROM STREAM shared_src;
