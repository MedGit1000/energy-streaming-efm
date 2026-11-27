"""Le traitement en flux : Kafka -> HDFS -> Cassandra, en trois requêtes Structured Streaming.

- audit : chaque message Kafka est journalisé tel quel dans HDFS (Parquet), même invalide.
- accept : temps de l'événement, watermark de 10 minutes et suppression des doublons
  par event_id ; les mesures acceptées vont dans HDFS (Parquet partitionné par jour)
  et dans Cassandra (historique par capteur et par jour).
- windows : fenêtres de 5 minutes glissantes et règle d'alerte, écrites dans Cassandra.

Chaque requête a son checkpoint dans HDFS : après un arrêt brutal, le flux reprend
aux offsets notés, avec l'état des fenêtres. Les écritures Cassandra sont rejouables :
même clé, même ligne. C'est de l'au-moins-une-fois vers un puits idempotent ;
l'exactly-once de bout en bout n'est pas promis.

    spark-submit /workspace/jobs/stream.py
"""
from __future__ import annotations

from pathlib import Path
import json

from . import cassandra_io
from .storage import ensure_contract, filesystem, publish_batch, write_json_atomic
from .transforms import accepted_columns, kafka_schema, normalise, windows


def session(settings, test=False):
    """Ouvrir la session Spark du cluster ; refuser le mode local et les chemins hors HDFS."""
    from pyspark.sql import SparkSession
    spark = SparkSession.builder.appName("energy-" + settings.run_id).getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    # 4 partitions de shuffle : une par cœur (2 workers x 2 cœurs), au lieu de 200 par défaut.
    spark.conf.set("spark.sql.shuffle.partitions", str(settings.partitions))
    if not test:
        if not spark.sparkContext.master.startswith("spark://"):
            raise RuntimeError("Submission runs require the supplied Spark cluster, not local mode")
        if not settings.root.startswith("hdfs://"):
            raise RuntimeError("Production data and checkpoints must live in HDFS")
    return spark


def progress_listener(settings):
    """Écrire la progression de chaque micro-lot (débit, watermark, rejets) dans reports/."""
    from pyspark.sql.streaming import StreamingQueryListener
    class Progress(StreamingQueryListener):
        def onQueryStarted(self, event):
            pass
        def onQueryIdle(self, event):
            pass
        def onQueryTerminated(self, event):
            pass
        def onQueryProgress(self, event):
            value = json.loads(event.progress.json)
            destination = Path(settings.reports) / settings.run_id / "progress" / value["name"]
            write_json_atomic(destination / f"{value['batchId']:020d}.json", value)
    return Progress()


def start(spark, settings, test_input=None, measurement_sink=None, window_sink=None):
    """Démarrer les trois requêtes ; les tests remplacent Kafka et Cassandra par des fichiers."""
    from pyspark.sql import functions as F
    ensure_contract(spark, settings)
    measurement_sink = measurement_sink or (lambda df, batch_id: cassandra_io.write_frame(df, settings, "measurements"))
    window_sink = window_sink or (lambda df, batch_id: cassandra_io.write_frame(df, settings, "windows"))
    listener = progress_listener(settings)
    spark.streams.addListener(listener)
    if test_input is not None:
        source = spark.readStream.schema(kafka_schema()).json(test_input)
    else:
        source = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", settings.brokers)
                  .option("subscribe", settings.topic)
                  # Kafka garde les messages et leurs offsets : au premier démarrage on relit
                  # tout le topic ; ensuite, c'est le checkpoint qui donne l'offset de reprise.
                  .option("startingOffsets", "earliest")
                  .option("maxOffsetsPerTrigger", settings.max_offsets)   # taille maximale d'un micro-lot
                  .option("failOnDataLoss", "true").load())
    audited = normalise(source, settings.run_id)
    audited_schema = audited.schema
    # Le brut reste dans HDFS, rejets compris : on peut toujours expliquer un écart.
    audit_query = (audited.writeStream.format("parquet").outputMode("append")
                   .option("path", settings.path("deliveries"))
                   .option("checkpointLocation", settings.path("checkpoints/audit"))
                   .queryName("audit").trigger(processingTime=f"{settings.trigger_seconds} seconds").start())
    running = [audit_query]
    try:
        delivered = spark.readStream.schema(audited_schema).parquet(settings.path("deliveries"))
        valid = delivered.filter(F.col("rejection_reason").isNull()).select(*accepted_columns())
        # Watermark : on accepte 10 minutes de retard en temps de l'événement ; au-delà, l'état
        # est libéré et la mesure est écartée (comptée dans numRowsDroppedByWatermark).
        # Un doublon garde le même event_id : il ne compte qu'une fois.
        deduplicated = valid.withWatermark("event_time", f"{settings.watermark_minutes} minutes").dropDuplicates(["event_id", "event_time"])
        accepted_schema = deduplicated.schema

        def accept_batch(frame, batch_id):
            """Appelée à chaque micro-lot : HDFS d'abord, puis Cassandra."""
            frame.persist()   # deux écritures du même lot : on ne relit pas la source deux fois
            try:
                if frame.isEmpty():
                    return
                # Le numéro du micro-lot nomme le dossier : un lot rejoué retrouve le sien.
                publish_batch(spark, frame, settings.path("accepted"), batch_id)
                summary = measurement_sink(frame, batch_id)
                if summary is not None:
                    write_json_atomic(Path(settings.reports) / settings.run_id / "measurements" / f"{batch_id:020d}.json", summary)
                    print(f"micro-lot {batch_id} : {summary['rows_written']} mesures écrites", flush=True)
            finally:
                frame.unpersist()

        # Checkpoint dans HDFS : offsets lus et état de déduplication survivent à un arrêt brutal.
        accept_query = (deduplicated.writeStream.foreachBatch(accept_batch).outputMode("append")
                        .option("checkpointLocation", settings.path("checkpoints/accept"))
                        .queryName("accept").trigger(processingTime=f"{settings.trigger_seconds} seconds").start())
        running.append(accept_query)
        fs, target = filesystem(spark, settings.path("accepted"))
        fs.mkdirs(target)
        accepted = (spark.readStream.schema(accepted_schema).option("recursiveFileLookup", "true")
                    .parquet(settings.path("accepted")).withColumn("event_date", F.to_date("event_time")))
        # Même watermark pour les fenêtres : une fenêtre se ferme 10 minutes après sa fin.
        aggregates = windows(accepted.withWatermark("event_time", f"{settings.watermark_minutes} minutes"), settings)

        def aggregate_batch(frame, batch_id):
            """Appelée à chaque micro-lot avec les fenêtres modifiées (mode update)."""
            frame.persist()
            try:
                if frame.isEmpty():
                    return
                summary = window_sink(frame, batch_id)
                if summary is not None:
                    write_json_atomic(Path(settings.reports) / settings.run_id / "windows" / f"{batch_id:020d}.json", summary)
                    print(f"micro-lot {batch_id} : {summary['rows_written']} fenêtres écrites", flush=True)
            finally:
                frame.unpersist()

        # Mode update : on réécrit la valeur complète de chaque fenêtre modifiée, jamais un
        # incrément. Un micro-lot rejoué après une panne réécrit donc les mêmes valeurs.
        window_query = (aggregates.writeStream.foreachBatch(aggregate_batch).outputMode("update")
                        .option("checkpointLocation", settings.path("checkpoints/windows"))
                        .queryName("windows").trigger(processingTime=f"{settings.trigger_seconds} seconds").start())
        running.append(window_query)
        # scripts/full-validation.sh attend cette ligne avant de lancer le producteur.
        print(f"Flux prêt : audit, accept et windows démarrées ; checkpoints dans {settings.path('checkpoints')}", flush=True)
        return RunningPipeline(spark, running, listener)
    except Exception:
        for query in reversed(running):
            query.stop()
        spark.streams.removeListener(listener)
        raise


class RunningPipeline:
    def __init__(self, spark, queries, listener):
        self.spark, self.queries, self.listener = spark, queries, listener

    def drain(self):
        # On vide les étapes dans l'ordre des dépendances. On n'invente pas d'événement
        # futur pour avancer la watermark : les dernières fenêtres restent provisoires.
        for query in self.queries:
            query.processAllAvailable()

    def stop(self):
        for query in reversed(self.queries):
            query.stop()
        self.spark.streams.removeListener(self.listener)

    def await_termination(self):
        try:
            self.spark.streams.awaitAnyTermination()
        finally:
            self.stop()
