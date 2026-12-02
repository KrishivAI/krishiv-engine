A directory written many times no longer slows down: its `_krishiv_log/` deletes the entries and checkpoints older
than the checkpoint before the newest one each time a checkpoint is written (every 64 commits), so a read lists at
most about 128 entries. A read that finds its entries pruned by a concurrent writer lists the log again.
