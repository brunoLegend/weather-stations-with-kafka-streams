# Weather Stations with Kafka Streams

A university project about processing weather-station data with Apache Kafka. Source and configuration files are in `kafkaProject/`; the assignment deliverable is available as [the project brief](2022-is-project3.pdf).

```mermaid
flowchart LR
    DB[(PostgreSQL<br/>station metadata)] --> SRC[JDBC source connector]
    SRC -->|station data| META[Station metadata]
    WX[WeatherStations producer] -->|standardWeather<br/>weatherAlerts| K[(Kafka topics)]
    META --> K
    K --> KS[Kafka Streams]
    KS -->|counts · min/max · averages<br/>alert summaries| OUT[(Result topics)]
    OUT --> SINK[JDBC sinks]
    SINK -->|per station / location| DB
```

The flow is rendered directly in this README. [Open the standalone architecture graphic](kafka-architecture.svg) or see the [project PDF](2022-is-project3.pdf) for the original deliverable figures.

## Repository contents

- `kafkaProject/` — source, configuration, and container-related files
- [`2022-is-project3.pdf`](2022-is-project3.pdf) — assignment brief and architecture context

## Getting started

Review the configuration files and assignment brief first. The repository does not document a verified one-command startup sequence, so use the checked-in project configuration for required services and settings.

## Takeaway

Kafka provides a durable event log that lets producers and stream processors evolve independently. It also introduces operational requirements—broker setup, topic configuration, and consumer progress—that should be considered alongside the processing logic. Refer to the assignment deliverable for the project-specific architecture and conclusions.