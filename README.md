# Weather Stations with Kafka Streams

A university project about processing weather-station data with Apache Kafka. Source and configuration files are in `kafkaProject/`; the assignment deliverable is available as [the project brief](2022-is-project3.pdf).

![Kafka weather-station processing architecture](kafka-architecture.svg)

The diagram summarizes the checked-in source topology. The report PDF contains the original deliverable material and its project-specific figures.

## Repository contents

- `kafkaProject/` — source, configuration, and container-related files
- [`2022-is-project3.pdf`](2022-is-project3.pdf) — assignment brief and architecture context

## Getting started

Review the configuration files and assignment brief first. The repository does not document a verified one-command startup sequence, so use the checked-in project configuration for required services and settings.

## Takeaway

Kafka provides a durable event log that lets producers and stream processors evolve independently. It also introduces operational requirements—broker setup, topic configuration, and consumer progress—that should be considered alongside the processing logic. Refer to the assignment deliverable for the project-specific architecture and conclusions.