# Weather Stations with Kafka Streams

A university project about processing weather-station data with Apache Kafka. Source and configuration files are in `kafkaProject/`; the assignment deliverable is available as [the project brief](2022-is-project3.pdf).

```mermaid
flowchart TB
    subgraph INPUTS["Data sources"]
        direction LR
        DB[("PostgreSQL<br/>station metadata")] --> SRC["JDBC source<br/>Kafka Connect"] --> ST["Station metadata topic"]
        WX["WeatherStations<br/>event producer"] --> WT["Kafka input topics<br/>standardWeather<br/>weatherAlerts"]
    end

    ST --> KS["Kafka Streams<br/>keyed and windowed processing"]
    WT --> KS

    KS --> OUT["Result topics<br/>counts per station and location<br/>minimum / maximum temperatures<br/>averages and alert summaries"]
    OUT --> SINK["JDBC sink connectors"]
    SINK --> TABLES[("PostgreSQL result tables<br/>readings per station<br/>readings per location")]

    classDef source fill:#eaf7f0,stroke:#428463,color:#20334b,stroke-width:2px
    classDef topic fill:#fff4e8,stroke:#bd7624,color:#20334b,stroke-width:2px
    classDef stream fill:#eaf2ff,stroke:#4274ad,color:#20334b,stroke-width:3px
    class DB,WX,TABLES source
    class ST,WT,OUT topic
    class KS stream
```

The flow is rendered directly in this README. [Open the standalone architecture graphic](kafka-architecture.svg) or see the [project PDF](2022-is-project3.pdf) for the original deliverable figures.

## Repository contents

- `kafkaProject/` — source, configuration, and container-related files
- [`2022-is-project3.pdf`](2022-is-project3.pdf) — assignment brief and architecture context

## Getting started

Review the configuration files and assignment brief first. The repository does not document a verified one-command startup sequence, so use the checked-in project configuration for required services and settings.

## Takeaway

Kafka provides a durable event log that lets producers and stream processors evolve independently. It also introduces operational requirements—broker setup, topic configuration, and consumer progress—that should be considered alongside the processing logic. Refer to the assignment deliverable for the project-specific architecture and conclusions.