Iceberg tables of a declared catalog: queries started together on one session no longer hang when there are as many
of them as `krishiv.io.blockingThreads` (8 by default) and the tables are on the local file system.
