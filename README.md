# Divvy Bike-Share Stream Processing

A Java application that processes Divvy bike-share events in real time using **Apache Kafka** and **Apache Flink**.

The project uses trip data from September 2026. Each ride is converted into two events — a departure and an arrival — which are published to Kafka and processed by two independent Flink modules.

## Overview

The application consists of three main components:

- **Kafka Producer (Python):** Reads the Divvy dataset and publishes departure and arrival events to Kafka. It can introduce artificial delays to simulate out-of-order event arrival.
- **Analytics Module (Flink):** Groups events by station and calculates departure and arrival statistics using tumbling event-time windows.
- **Event-Driven Module (Flink):** Maintains station-level state and uses event-time timers to detect significant imbalances between departures and arrivals.

Flink uses event timestamps and watermarks to handle events that do not arrive in chronological order.

## Technologies

| Technology | Purpose |
|---|---|
| Java 17 | Flink application |
| Apache Flink 2.3.0 | Stream processing |
| Apache Kafka 3.9.0 | Event streaming |
| Python 3 | Data producer |
| pandas | Dataset processing |
| kafka-python | Kafka producer client |
| Maven | Java dependency management |
| Docker Compose | Kafka setup |

## Project Structure

```text
divvy-flink-stream-processing/
├── data/                   # Local dataset (not included in Git)
├── docs/                   # Project documentation
├── flink-app/              # Java Flink application
├── kafka/
│   └── docker-compose.yml  # Kafka configuration
├── producer/
│   ├── producer.py
│   └── requirements.txt
├── .gitignore
└── README.md
```

## Kafka Topics

The application uses three Kafka topics:

| Topic | Description |
|---|---|
| `divvy-events` | Input departure and arrival events |
| `divvy-analytics` | Station-level windowed analytics |
| `divvy-alerts` | Event-driven station imbalance alerts |

All messages produced by the application are serialized as JSON.

## Requirements

Before running the project, make sure you have installed:

- Java 17
- Maven
- Python 3
- Docker Desktop with Docker Compose

## Dataset

The project uses the September 2026 Divvy bike-share trip dataset.

Download the dataset separately and place the CSV file at:

```text
data/202609-divvy-tripdata/202609-divvy-tripdata.csv
```

The dataset is not included in this repository.

## Running the Application

Run the following steps from the project directory unless stated otherwise.

### 1. Start Kafka

```powershell
docker compose -f kafka/docker-compose.yml up -d
```

### 2. Install Python dependencies

```powershell
cd producer
pip install -r requirements.txt
```

### 3. Start the producer

Run this command from the `producer` directory:

```powershell
python producer.py --speedup 3000 --late-ratio 0.3
```

The producer publishes events to the `divvy-events` topic. The speedup parameter controls the playback speed, while the late ratio controls the probability of introducing artificial delays.

### 4. Run the Flink application

Open another terminal, navigate to `flink-app`, and execute:

```powershell
mvn -Pide compile exec:exec "-Dexec.executable=java" "-Dexec.args=-classpath %classpath mk.ukim.finki.rnmp.divvy.DivvyApp --offsets earliest --ooo 120 --window-min 15"
```

**Note:** The command above uses the `exec:exec` Maven goal to launch the application in a separate Java process.

### 5. Configure the application

The Flink application supports the following arguments:

| Argument | Default | Description |
|---|---:|---|
| `--offsets` | `earliest` | Kafka starting offset (`earliest` or `latest`) |
| `--ooo` | `120` | Allowed out-of-order interval in seconds |
| `--window-min` | `15` | Analytics window duration in minutes |
| `--bootstrap` | `localhost:9092` | Kafka bootstrap server |

**Offset testing:**

- `earliest`: Start the producer first, then launch Flink to process the available messages.
- `latest`: Launch Flink first, then start the producer to consume newly published messages.

### 6. Stop Kafka

From the project root:

```powershell
docker compose -f kafka/docker-compose.yml down
```

## Documentation

See the `docs/` directory for additional documentation covering the application architecture, processing logic, event-time handling, and experimental results.
