"""Operational queries via Kafka's admin API: consumer lag, topic sizes, broker health.

Consumer lag is the first thing an on-call engineer looks at: per partition,
the latest offset minus the group's committed offset, i.e. how much work is
waiting. A rising lag with 0 members means an agent is down; a rising lag
with members means it's too slow (e.g. throttled by the LLM provider).
"""

from confluent_kafka import ConsumerGroupTopicPartitions, KafkaException, TopicPartition
from confluent_kafka.admin import AdminClient, OffsetSpec
from pydantic import BaseModel

from agent_mesh import topics
from agent_mesh.config import Settings

# Which topic each agent's consumer group reads.
AGENT_GROUPS = {
    "detector": topics.TRANSACTIONS,
    "investigator": topics.ALERTS,
    "policy": topics.INVESTIGATIONS,
}
TIMEOUT_S = 5


class GroupLag(BaseModel):
    group: str
    topic: str
    lag: int | None  # None when it couldn't be measured
    members: int
    state: str  # stable, empty (no members), dead (never existed), ...


class KafkaProbe:
    def __init__(self, settings: Settings) -> None:
        self._admin = AdminClient(
            {"bootstrap.servers": settings.kafka_bootstrap_servers, "client.id": "api-probe"}
        )

    def reachable(self) -> bool:
        try:
            self._admin.list_topics(timeout=3)
            return True
        except KafkaException:
            return False

    def topic_sizes(self, names: list[str]) -> dict[str, int]:
        """Messages currently retained per topic (latest minus earliest offset)."""
        return {
            name: sum(high - low for low, high in self._offsets(name).values()) for name in names
        }

    def consumer_lag(self) -> list[GroupLag]:
        return [self._group_lag(group, topic) for group, topic in AGENT_GROUPS.items()]

    def _group_lag(self, group: str, topic: str) -> GroupLag:
        try:
            offsets = self._offsets(topic)
            request = ConsumerGroupTopicPartitions(
                group, [TopicPartition(topic, p) for p in offsets]
            )
            committed = (
                self._admin.list_consumer_group_offsets([request])[group]
                .result(timeout=TIMEOUT_S)
                .topic_partitions
            )
            # A partition with no committed offset yet (offset < 0) will be
            # read from the earliest retained message, so all of it is lag.
            lag = sum(
                offsets[tp.partition][1]
                - (tp.offset if tp.offset >= 0 else offsets[tp.partition][0])
                for tp in committed
            )
            description = self._admin.describe_consumer_groups([group])[group].result(
                timeout=TIMEOUT_S
            )
            return GroupLag(
                group=group,
                topic=topic,
                lag=lag,
                members=len(description.members),
                state=description.state.name.lower(),
            )
        except KafkaException:
            return GroupLag(group=group, topic=topic, lag=None, members=0, state="unknown")

    def _offsets(self, topic: str) -> dict[int, tuple[int, int]]:
        """partition -> (earliest, latest) offset."""
        partitions = self._admin.list_topics(topic, timeout=TIMEOUT_S).topics[topic].partitions
        tps = [TopicPartition(topic, p) for p in partitions]
        earliest = self._admin.list_offsets({tp: OffsetSpec.earliest() for tp in tps})
        latest = self._admin.list_offsets({tp: OffsetSpec.latest() for tp in tps})
        return {
            tp.partition: (
                earliest[tp].result(timeout=TIMEOUT_S).offset,
                latest[tp].result(timeout=TIMEOUT_S).offset,
            )
            for tp in tps
        }
