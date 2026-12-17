#!/bin/bash
# Creates the Kafka topics. Runs inside the one-shot `kafka-init` container.
# Topic auto-creation is disabled on the broker, so partitions and retention
# are always set here explicitly instead of by broker defaults.
set -euo pipefail

BOOTSTRAP="${KAFKA_BOOTSTRAP_SERVERS:-kafka:9092}"
TOPICS_BIN=/opt/kafka/bin/kafka-topics.sh

create_topic() {
    local name="$1" partitions="$2" retention_ms="$3"
    # --if-not-exists makes the script safe to run on every `docker compose up`.
    "$TOPICS_BIN" --bootstrap-server "$BOOTSTRAP" --create --if-not-exists \
        --topic "$name" \
        --partitions "$partitions" \
        --replication-factor 1 \
        --config cleanup.policy=delete \
        --config retention.ms="$retention_ms"
    # --if-not-exists does not change an existing topic. Partitions are not
    # changed automatically: adding partitions remaps keys to new partitions,
    # which breaks per-symbol ordering for data already in the topic.
    local actual
    actual=$("$TOPICS_BIN" --bootstrap-server "$BOOTSTRAP" --describe --topic "$name" \
        | sed -n 's/.*PartitionCount: *\([0-9]*\).*/\1/p')
    if [ "$actual" != "$partitions" ]; then
        echo "WARNING: topic $name has $actual partitions, configured $partitions." >&2
        echo "         Recreate the topic (make reset) or alter it deliberately." >&2
    fi
    # Retention is safe to change at any time, so apply it on every run.
    /opt/kafka/bin/kafka-configs.sh --bootstrap-server "$BOOTSTRAP" --alter \
        --entity-type topics --entity-name "$name" \
        --add-config retention.ms="$retention_ms" >/dev/null
}

create_topic "${KAFKA_TRADES_TOPIC:?}" "${KAFKA_TRADES_PARTITIONS:?}" "${KAFKA_TRADES_RETENTION_MS:?}"
# One partition is enough: the DLQ is low volume and read by humans, not by a
# parallel consumer.
create_topic "${KAFKA_DLQ_TOPIC:?}" 1 "${KAFKA_DLQ_RETENTION_MS:?}"

"$TOPICS_BIN" --bootstrap-server "$BOOTSTRAP" --describe \
    --topic "${KAFKA_TRADES_TOPIC}"
"$TOPICS_BIN" --bootstrap-server "$BOOTSTRAP" --describe \
    --topic "${KAFKA_DLQ_TOPIC}"
