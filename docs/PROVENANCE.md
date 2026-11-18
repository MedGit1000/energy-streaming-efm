# Provenance

The infrastructure follows Dr Paul Menounga Mbilong's supplied ISMAGI CI3 AI EFM
cluster, academic year 2026–2027. Source course repository:
https://github.com/M2P-git/tp-big-data, inspected revision
`d8f4cba8941bd4a258bbbf7a550fa4b43e492811`.

Adapted files: `compose.yaml`, `infra/hadoop.env`, `infra/spark/spark-defaults.conf`
and the Spark image/connector construction pattern. Only the HDFS, Spark, Kafka
and Cassandra services needed by subject 09 are retained. Added persistent Kafka
and Cassandra volumes and localhost-bound browser ports. No licence file was
present in the inspected course repository; these files retain this attribution.
No blanket licence is asserted over the instructor's materials.

The engine code and synthetic five-record test fixture were written for this
project. The project is private. Course PDFs, other subjects, unrelated exercises,
credentials, downloaded datasets and generated reports are not included in Git.

## Data

UCI Individual Household Electric Power Consumption:
https://archive.ics.uci.edu/dataset/235/individual+household+electric+power+consumption

Credit Georges Hebrail, Alice Berard and UCI Machine Learning Repository.
CC BY 4.0, https://creativecommons.org/licenses/by/4.0/ . The acquisition command
records URL, timestamp, file/archive hashes and byte size. The archive remains
unchanged; labelled perturbations alter only replay envelopes.

## Runtime choice

The course Dockerfile specifies an October 2026 Spark image and a 4.2.0 Kafka
connector. The locally available Jupyter image was actually inspected and contains
**Spark 4.3.0**, Python 3.13 and Java 21. We pin its immutable digest and download
**the matching 4.3.0 connector**; no mismatched connector or floating `latest` is
used. The course's DataFrame, window, watermark, checkpoint and foreachBatch APIs
are preserved. `make test-spark` uses this same pinned base image.

Official Spark limitation and recommended workaround:
https://spark.apache.org/docs/4.3.0/streaming/apis-on-dataframes-and-datasets.html#unsupported-operations

Update-mode aggregation cannot simply chain another stateful deduplication.
The engine therefore separates these stages through immutable HDFS Parquet.
