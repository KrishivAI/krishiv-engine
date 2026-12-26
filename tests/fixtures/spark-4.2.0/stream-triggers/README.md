# Streaming triggers, Spark 4.2.0

What Spark 4.2.0 does for each trigger kind: argument checks, the moment each real-time-mode refusal is raised,
batches per run for `Once` and `AvailableNow`, restarts that change the trigger, and progress per trigger. The S4
design note (`krishiv-internal/design/0.4-S4-three-profiles.md`) rests on these facts; its test T14 asserts them
against Krishiv once the S4 runtime lands.

- `common.py`, `nokafka.py`, `kafka.py`: the PySpark probes. Each probe records the result or the error (type, error
  class, SQLSTATE, first message line).
- `curate.py`: reduces the probes' raw output to `triggers.json`, keeping only what does not change between runs
  (no query ids, timestamps or wall times).
- `triggers.json`: the facts. Keys start with the item number of the research list
  (`krishiv-internal/research/p4/spark-4.2.0-triggers.md`, "To verify by a Spark 4.2.0 run").

Regenerate (from this folder; the folder must be writable by the container's user):

```sh
mkdir -p run && chmod 777 . run
docker run --rm -v "$PWD":/w apache/spark:4.2.0 /opt/spark/bin/spark-submit /w/nokafka.py
docker run -d --rm --name s4probe-kafka apache/kafka:4.1.0
docker exec s4probe-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic t --partitions 2
docker run --rm --network container:s4probe-kafka -v "$PWD":/w -v <dir with the jars>:/jars:ro apache/spark:4.2.0 \
  /opt/spark/bin/spark-submit --jars /jars/spark-sql-kafka-0-10_2.13-4.2.0.jar,/jars/spark-token-provider-kafka-0-10_2.13-4.2.0.jar,/jars/kafka-clients-3.9.2.jar,/jars/commons-pool2-2.13.1.jar /w/kafka.py
docker stop s4probe-kafka
python3 curate.py out-nokafka.json out-kafka.json > triggers.json
rm -rf run out-*.json
```

Two keys depend on timing and can differ on a slow machine: `7.rtm_log_transitions[offsets,commits]` (a snapshot
every 0.5 s may or may not catch the offset file before the commit file) and the batch counts of `6.kafka_*`, which
depend on how many 5 s batches fit in the run. Everything else is stable.

Not covered: item 9's sink commit after a crash mid real-time batch (needs a fault inside a sink), and item 10's
server side (no PySpark client sends `availableNow=False`).
