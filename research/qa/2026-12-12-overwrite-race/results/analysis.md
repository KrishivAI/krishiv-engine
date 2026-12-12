| store | scenario | protocol | runs | Krishiv pass | writer errors (CONCURRENT_COMMIT) | both writers ok | dirs with orphan files (files) | Spark pass |
|---|---|---|---|---|---|---|---|---|
| local | S1_two_overwrites_fresh | AUTO | 20 | 20/20 | 20 | 0 | 20 (227) | 0/20 |
| local | S1_two_overwrites_fresh | LOG | 20 | 20/20 | 20 | 0 | 20 (228) | 0/20 |
| local | S1_two_overwrites_fresh | NONE | 20 | 0/20 | 0 | 20 | 0 (0) | 0/20 |
| local | S1s_two_overwrites_seeded | AUTO | 20 | 20/20 | 19 | 1 | 19 (199) | 1/20 |
| local | S1s_two_overwrites_seeded | LOG | 20 | 20/20 | 20 | 0 | 20 (228) | 0/20 |
| local | S1s_two_overwrites_seeded | NONE | 20 | 0/20 | 0 | 20 | 0 (0) | 0/20 |
| local | S2_retry_fresh | AUTO | 20 | 20/20 | 20 | 0 | 20 (224) | 0/20 |
| local | S2_retry_fresh | LOG | 20 | 20/20 | 20 | 0 | 20 (227) | 0/20 |
| local | S2_retry_fresh | NONE | 20 | 0/20 | 0 | 20 | 0 (0) | 0/20 |
| local | S2s_retry_seeded | AUTO | 20 | 20/20 | 20 | 0 | 20 (224) | 0/20 |
| local | S2s_retry_seeded | LOG | 20 | 20/20 | 20 | 0 | 20 (227) | 0/20 |
| local | S2s_retry_seeded | NONE | 20 | 0/20 | 0 | 20 | 0 (0) | 0/20 |
| local | S3_overwrite_vs_append | AUTO | 20 | 20/20 | 20 | 0 | 20 (227) | 0/20 |
| local | S3_overwrite_vs_append | LOG | 20 | 20/20 | 20 | 0 | 20 (230) | 0/20 |
| local | S3_overwrite_vs_append | NONE | 20 | 20/20 | 0 | 20 | 0 (0) | 20/20 |
| local | S3b_append_vs_overwrite | AUTO | 20 | 20/20 | 0 | 20 | 0 (0) | 20/20 |
| local | S3b_append_vs_overwrite | LOG | 20 | 20/20 | 0 | 20 | 0 (0) | 20/20 |
| local | S3b_append_vs_overwrite | NONE | 20 | 0/20 | 0 | 20 | 0 (0) | 0/20 |
| s3 | S1_two_overwrites_fresh | AUTO | 20 | 20/20 | 20 | 0 | 20 (230) | 0/20 |
| s3 | S1_two_overwrites_fresh | LOG | 20 | 20/20 | 20 | 0 | 20 (223) | 0/20 |
| s3 | S1_two_overwrites_fresh | NONE | 20 | 0/20 | 0 | 20 | 0 (0) | 0/20 |
| s3 | S1s_two_overwrites_seeded | AUTO | 20 | 20/20 | 20 | 0 | 20 (226) | 0/20 |
| s3 | S1s_two_overwrites_seeded | LOG | 20 | 20/20 | 20 | 0 | 20 (224) | 0/20 |
| s3 | S1s_two_overwrites_seeded | NONE | 20 | 0/20 | 0 | 20 | 0 (0) | 0/20 |
| s3 | S2_retry_fresh | AUTO | 20 | 20/20 | 20 | 0 | 20 (232) | 0/20 |
| s3 | S2_retry_fresh | LOG | 20 | 20/20 | 20 | 0 | 20 (230) | 0/20 |
| s3 | S2_retry_fresh | NONE | 20 | 0/20 | 0 | 20 | 0 (0) | 0/20 |
| s3 | S2s_retry_seeded | AUTO | 20 | 20/20 | 20 | 0 | 20 (221) | 0/20 |
| s3 | S2s_retry_seeded | LOG | 20 | 20/20 | 20 | 0 | 20 (229) | 0/20 |
| s3 | S2s_retry_seeded | NONE | 20 | 0/20 | 0 | 20 | 0 (0) | 0/20 |
| s3 | S3_overwrite_vs_append | AUTO | 20 | 20/20 | 20 | 0 | 20 (226) | 0/20 |
| s3 | S3_overwrite_vs_append | LOG | 20 | 20/20 | 20 | 0 | 20 (223) | 0/20 |
| s3 | S3_overwrite_vs_append | NONE | 20 | 20/20 | 0 | 20 | 0 (0) | 20/20 |
| s3 | S3b_append_vs_overwrite | AUTO | 20 | 20/20 | 0 | 20 | 0 (0) | 20/20 |
| s3 | S3b_append_vs_overwrite | LOG | 20 | 20/20 | 0 | 20 | 0 (0) | 20/20 |
| s3 | S3b_append_vs_overwrite | NONE | 20 | 0/20 | 0 | 20 | 0 (0) | 0/20 |

('local', 'S1_two_overwrites_fresh', 'AUTO'): 13x S:FAIL rows of a failed writer: runs 1 run1=20000rows/20000distinct run2=20000rows/20000distinct
('local', 'S1_two_overwrites_fresh', 'AUTO'): 7x S:FAIL rows of a failed writer: runs 2 run1=20000rows/20000distinct run2=20000rows/20000distinct
('local', 'S1_two_overwrites_fresh', 'LOG'): 12x S:FAIL rows of a failed writer: runs 2 run1=20000rows/20000distinct run2=20000rows/20000distinct
('local', 'S1_two_overwrites_fresh', 'LOG'): 8x S:FAIL rows of a failed writer: runs 1 run1=20000rows/20000distinct run2=20000rows/20000distinct
('local', 'S1_two_overwrites_fresh', 'NONE'): 16x K:FAIL rows of two overwrites mixed: runs 1,2 READ run1=20000rows/20000distinct run2=20000rows/20000distinct
('local', 'S1_two_overwrites_fresh', 'NONE'): 16x S:FAIL rows of two overwrites mixed: runs 1,2 run1=20000rows/20000distinct run2=20000rows/20000distinct
('local', 'S1_two_overwrites_fresh', 'NONE'): 1x K:FAIL run1 has 11666 rows READ run1=11666rows/11666distinct run2=20000rows/20000distinct
('local', 'S1_two_overwrites_fresh', 'NONE'): 1x S:FAIL run1 has 11666 rows run1=11666rows/11666distinct run2=20000rows/20000distinct
('local', 'S1s_two_overwrites_seeded', 'AUTO'): 10x S:FAIL rows of a failed writer: runs 2 run1=20000rows/20000distinct run2=20000rows/20000distinct
('local', 'S1s_two_overwrites_seeded', 'AUTO'): 9x S:FAIL rows of a failed writer: runs 1 run1=20000rows/20000distinct run2=20000rows/20000distinct
('local', 'S1s_two_overwrites_seeded', 'LOG'): 10x S:FAIL rows of a failed writer: runs 1 run1=20000rows/20000distinct run2=20000rows/20000distinct
('local', 'S1s_two_overwrites_seeded', 'LOG'): 10x S:FAIL rows of a failed writer: runs 2 run1=20000rows/20000distinct run2=20000rows/20000distinct
('local', 'S1s_two_overwrites_seeded', 'NONE'): 18x K:FAIL rows of two overwrites mixed: runs 1,2 READ run1=20000rows/20000distinct run2=20000rows/20000distinct
('local', 'S1s_two_overwrites_seeded', 'NONE'): 18x S:FAIL rows of two overwrites mixed: runs 1,2 run1=20000rows/20000distinct run2=20000rows/20000distinct
('local', 'S1s_two_overwrites_seeded', 'NONE'): 1x K:FAIL run2 has 3333 rows READ run1=20000rows/20000distinct run2=3333rows/3333distinct
('local', 'S1s_two_overwrites_seeded', 'NONE'): 1x S:FAIL run2 has 3333 rows run1=20000rows/20000distinct run2=3333rows/3333distinct
('local', 'S2_retry_fresh', 'AUTO'): 20x S:FAIL duplicates run1=40000rows/20000distinct
('local', 'S2_retry_fresh', 'LOG'): 20x S:FAIL duplicates run1=40000rows/20000distinct
('local', 'S2_retry_fresh', 'NONE'): 14x K:FAIL duplicates READ run1=21666rows/20000distinct
('local', 'S2_retry_fresh', 'NONE'): 14x S:FAIL duplicates run1=21666rows/20000distinct
('local', 'S2_retry_fresh', 'NONE'): 6x K:FAIL duplicates READ run1=21667rows/20000distinct
('local', 'S2_retry_fresh', 'NONE'): 6x S:FAIL duplicates run1=21667rows/20000distinct
('local', 'S2s_retry_seeded', 'AUTO'): 20x S:FAIL duplicates run1=40000rows/20000distinct
('local', 'S2s_retry_seeded', 'LOG'): 20x S:FAIL duplicates run1=40000rows/20000distinct
('local', 'S2s_retry_seeded', 'NONE'): 18x K:FAIL duplicates READ run1=21666rows/20000distinct
('local', 'S2s_retry_seeded', 'NONE'): 18x S:FAIL duplicates run1=21666rows/20000distinct
('local', 'S2s_retry_seeded', 'NONE'): 2x K:FAIL duplicates READ run1=21667rows/20000distinct
('local', 'S2s_retry_seeded', 'NONE'): 2x S:FAIL duplicates run1=21667rows/20000distinct
('local', 'S3_overwrite_vs_append', 'AUTO'): 20x S:FAIL rows of a failed writer: runs 1 run0=500rows/500distinct run1=20000rows/20000distinct run2=20000rows/20000distinct
('local', 'S3_overwrite_vs_append', 'LOG'): 20x S:FAIL rows of a failed writer: runs 1 run0=500rows/500distinct run1=20000rows/20000distinct run2=20000rows/20000distinct
('local', 'S3b_append_vs_overwrite', 'NONE'): 19x K:FAIL run2 has 1666 rows READ run1=20000rows/20000distinct run2=1666rows/1666distinct
('local', 'S3b_append_vs_overwrite', 'NONE'): 19x S:FAIL run2 has 1666 rows run1=20000rows/20000distinct run2=1666rows/1666distinct
('local', 'S3b_append_vs_overwrite', 'NONE'): 1x K:FAIL run2 has 1667 rows READ run1=20000rows/20000distinct run2=1667rows/1667distinct
('local', 'S3b_append_vs_overwrite', 'NONE'): 1x S:FAIL run2 has 1667 rows run1=20000rows/20000distinct run2=1667rows/1667distinct
('s3', 'S1_two_overwrites_fresh', 'AUTO'): 11x S:FAIL rows of a failed writer: runs 1 run1=20000rows/20000distinct run2=20000rows/20000distinct
('s3', 'S1_two_overwrites_fresh', 'AUTO'): 9x S:FAIL rows of a failed writer: runs 2 run1=20000rows/20000distinct run2=20000rows/20000distinct
('s3', 'S1_two_overwrites_fresh', 'LOG'): 11x S:FAIL rows of a failed writer: runs 2 run1=20000rows/20000distinct run2=20000rows/20000distinct
('s3', 'S1_two_overwrites_fresh', 'LOG'): 9x S:FAIL rows of a failed writer: runs 1 run1=20000rows/20000distinct run2=20000rows/20000distinct
('s3', 'S1_two_overwrites_fresh', 'NONE'): 20x K:FAIL rows of two overwrites mixed: runs 1,2 READ run1=20000rows/20000distinct run2=20000rows/20000distinct
('s3', 'S1_two_overwrites_fresh', 'NONE'): 20x S:FAIL rows of two overwrites mixed: runs 1,2 run1=20000rows/20000distinct run2=20000rows/20000distinct
('s3', 'S1s_two_overwrites_seeded', 'AUTO'): 11x S:FAIL rows of a failed writer: runs 2 run1=20000rows/20000distinct run2=20000rows/20000distinct
('s3', 'S1s_two_overwrites_seeded', 'AUTO'): 9x S:FAIL rows of a failed writer: runs 1 run1=20000rows/20000distinct run2=20000rows/20000distinct
('s3', 'S1s_two_overwrites_seeded', 'LOG'): 11x S:FAIL rows of a failed writer: runs 2 run1=20000rows/20000distinct run2=20000rows/20000distinct
('s3', 'S1s_two_overwrites_seeded', 'LOG'): 9x S:FAIL rows of a failed writer: runs 1 run1=20000rows/20000distinct run2=20000rows/20000distinct
('s3', 'S1s_two_overwrites_seeded', 'NONE'): 20x K:FAIL rows of two overwrites mixed: runs 1,2 READ run1=20000rows/20000distinct run2=20000rows/20000distinct
('s3', 'S1s_two_overwrites_seeded', 'NONE'): 20x S:FAIL rows of two overwrites mixed: runs 1,2 run1=20000rows/20000distinct run2=20000rows/20000distinct
('s3', 'S2_retry_fresh', 'AUTO'): 20x S:FAIL duplicates run1=40000rows/20000distinct
('s3', 'S2_retry_fresh', 'LOG'): 20x S:FAIL duplicates run1=40000rows/20000distinct
('s3', 'S2_retry_fresh', 'NONE'): 19x K:FAIL duplicates READ run1=21666rows/20000distinct
('s3', 'S2_retry_fresh', 'NONE'): 19x S:FAIL duplicates run1=21666rows/20000distinct
('s3', 'S2_retry_fresh', 'NONE'): 1x K:FAIL duplicates READ run1=21667rows/20000distinct
('s3', 'S2_retry_fresh', 'NONE'): 1x S:FAIL duplicates run1=21667rows/20000distinct
('s3', 'S2s_retry_seeded', 'AUTO'): 20x S:FAIL duplicates run1=40000rows/20000distinct
('s3', 'S2s_retry_seeded', 'LOG'): 20x S:FAIL duplicates run1=40000rows/20000distinct
('s3', 'S2s_retry_seeded', 'NONE'): 15x K:FAIL duplicates READ run1=21666rows/20000distinct
('s3', 'S2s_retry_seeded', 'NONE'): 15x S:FAIL duplicates run1=21666rows/20000distinct
('s3', 'S2s_retry_seeded', 'NONE'): 5x K:FAIL duplicates READ run1=21667rows/20000distinct
('s3', 'S2s_retry_seeded', 'NONE'): 5x S:FAIL duplicates run1=21667rows/20000distinct
('s3', 'S3_overwrite_vs_append', 'AUTO'): 20x S:FAIL rows of a failed writer: runs 1 run0=500rows/500distinct run1=20000rows/20000distinct run2=20000rows/20000distinct
('s3', 'S3_overwrite_vs_append', 'LOG'): 20x S:FAIL rows of a failed writer: runs 1 run0=500rows/500distinct run1=20000rows/20000distinct run2=20000rows/20000distinct
('s3', 'S3b_append_vs_overwrite', 'NONE'): 19x K:FAIL run2 has 1666 rows READ run1=20000rows/20000distinct run2=1666rows/1666distinct
('s3', 'S3b_append_vs_overwrite', 'NONE'): 19x S:FAIL run2 has 1666 rows run1=20000rows/20000distinct run2=1666rows/1666distinct
('s3', 'S3b_append_vs_overwrite', 'NONE'): 1x K:FAIL run2 has 1667 rows READ run1=20000rows/20000distinct run2=1667rows/1667distinct
('s3', 'S3b_append_vs_overwrite', 'NONE'): 1x S:FAIL run2 has 1667 rows run1=20000rows/20000distinct run2=1667rows/1667distinct
