# Energy Streaming EFM

<!-- impeccable:product-schema 1 -->

## Platform

web

## Stack

The engine uses Python, Spark, Kafka, HDFS and Cassandra. Its usage companion is a
standalone French HTML document with inline CSS and JavaScript, usable offline.

## Users and purpose

A three-person Big Data student team must understand, run, test and explain the
subject 09 electricity-streaming engine. The user requests short practical steps,
contextual definitions and preparation for professor questions.

## Constraints and evidence

Keep the engine aligned with the course and the guide simple. Record the
active topology for each experiment. The final evaluation uses the full topology
described in docs/FULL_TEST_RUNBOOK.md.
Measured evidence is recorded in docs/STATUS.md and docs/evidence/.

## Companion scope

The guide at docs/guide.html extends the existing French learning guide at
../subject-09-guide/fr.html. It explains the engine; it does not operate it or
replace execution in VS Code. A small local dashboard now presents saved results
and provides an explicit Cassandra-read action. It requires no hosting. The original English guide is preserved.
