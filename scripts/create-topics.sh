#!/usr/bin/env bash
# Creates every Kafka Agent Mesh topic.
# Idempotent: --if-not-exists makes re-running safe (e.g. on every `make up`).
# Note: it won't change the config of a topic that already exists;
# use `make reset` for that.
set -euo pipefail

BOOTSTRAP_SERVERS="${BOOTSTRAP_SERVERS:-kafka:29092}"
KAFKA_TOPICS=/opt/kafka/bin/kafka-topics.sh
DAY_MS=$((24 * 60 * 60 * 1000))

create_topic() {
  local name=$1 partitions=$2 retention_days=$3
  "$KAFKA_TOPICS" --bootstrap-server "$BOOTSTRAP_SERVERS" \
    --create --if-not-exists \
    --topic "$name" \
    --partitions "$partitions" \
    --replication-factor 1 \
    --config retention.ms=$((retention_days * DAY_MS))
  echo "ok: $name (partitions=$partitions, retention=${retention_days}d)"
}

# Every message is keyed by customer_id, so all events for one customer land
# on the same partition (per-customer ordering). 3 partitions allow up to
# 3 parallel consumers per group.
#
# Retention: the raw, high-volume topic is kept briefly; the low-volume
# derived topics are kept longer because they are the audit trail.
#            name           partitions  retention (days)
create_topic transactions   3           1
create_topic alerts         3           7
create_topic investigations 3           7
create_topic decisions      3           7
# DLQ: low volume and order doesn't matter, so one partition. Kept longest
# so someone has time to inspect and replay failures.
create_topic dlq            1           14

echo "--- topics on broker ---"
"$KAFKA_TOPICS" --bootstrap-server "$BOOTSTRAP_SERVERS" --list
