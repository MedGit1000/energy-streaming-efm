"""Moteur du sujet 09 : surveiller une consommation électrique en continu.

Rejeu UCI -> Kafka (3 brokers) -> Spark Structured Streaming -> HDFS et Cassandra.
Ce paquet ne dépend d'aucune interface : le tableau de bord ne fait que le lire.
"""
__version__ = "0.1.0"
