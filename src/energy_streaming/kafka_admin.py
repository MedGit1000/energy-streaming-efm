"""Lightweight topic setup, avoiding a second Java CLI in a small broker container."""
from __future__ import annotations


def ensure_topic(settings):
    from kafka.admin import KafkaAdminClient, NewTopic
    admin = KafkaAdminClient(bootstrap_servers=settings.brokers.split(','), client_id='energy-setup', request_timeout_ms=15000)
    try:
        if settings.topic not in admin.list_topics():
            admin.create_topics([NewTopic(settings.topic, num_partitions=3, replication_factor=2)])
        result = admin.describe_topics([settings.topic])
        topic = result[0]
        partitions = topic['partitions']
        if len(partitions) != 3 or any(len(p['replica_nodes']) != 2 for p in partitions):
            raise RuntimeError('Topic exists with a different partition/replication contract')
        return {'topic': settings.topic, 'partitions': partitions, 'replication_factor': 2}
    finally:
        admin.close()
