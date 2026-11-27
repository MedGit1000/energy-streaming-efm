"""Créer le topic du run : 3 partitions, 2 copies, réparties sur les 3 brokers.

Client Python plutôt que kafka-topics.sh, pour ne pas lancer une seconde JVM dans
un petit conteneur. La vérification visuelle reste la commande du cours :

    /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka1:9092 --describe --topic <topic>
    python -m energy_streaming.cli init-topic
"""
from __future__ import annotations


def ensure_topic(settings):
    """Créer le topic s'il manque, puis refuser un topic au mauvais nombre de partitions ou copies."""
    from kafka.admin import KafkaAdminClient, NewTopic
    admin = KafkaAdminClient(bootstrap_servers=settings.brokers.split(','), client_id='energy-setup', request_timeout_ms=15000)
    try:
        if settings.topic not in admin.list_topics():
            # 3 partitions lues en parallèle ; 2 copies : un broker peut tomber sans perte.
            admin.create_topics([NewTopic(settings.topic, num_partitions=3, replication_factor=2)])
        result = admin.describe_topics([settings.topic])
        topic = result[0]
        partitions = topic['partitions']
        if len(partitions) != 3 or any(len(p['replica_nodes']) != 2 for p in partitions):
            raise RuntimeError('Topic exists with a different partition/replication contract')
        return {'topic': settings.topic, 'partitions': partitions, 'replication_factor': 2}
    finally:
        admin.close()
