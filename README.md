\# Divvy Bike-Share Stream Processing



A real-time stream-processing application built with \*\*Apache Kafka\*\* and \*\*Apache Flink\*\*, using Divvy bike-share trip data.



The project demonstrates event-time stream processing, tumbling window analytics, watermarks, and stateful event-driven processing.



\## Features



\- \*\*Python Kafka Producer:\*\* Reads Divvy trip data and publishes departure and arrival events to Kafka.

\- \*\*Analytics Module:\*\* Groups events by station and calculates statistics using tumbling event-time windows.

\- \*\*Event-Driven Module:\*\* Monitors station activity using keyed state and event-time timers, generating alerts when departures exceed arrivals by a defined threshold.

\- \*\*Out-of-Order Event Handling:\*\* Simulates delayed events and processes them using Flink watermarks.



\## Technologies



\- Java 17

\- Apache Flink 2.3.0

\- Apache Kafka 3.9.0

\- Python

\- pandas

\- kafka-python

\- Maven

\- Docker



\## Project Structure



```text

divvy-flink-stream-processing/

├── flink-app/       # Java Flink application

├── producer/        # Python Kafka producer

├── kafka/           # Kafka Docker Compose configuration

├── docs/            # Project documentation

├── .gitignore

└── README.md

```



\## Kafka Topics



| Topic | Description |

|---|---|

| `divvy-events` | Input departure and arrival events |

| `divvy-analytics` | Station-level windowed analytics |

| `divvy-alerts` | Event-driven station imbalance alerts |



All output messages are serialized as JSON.



\## Prerequisites



Make sure you have installed:



\- Java 17

\- Maven

\- Python 3

\- Docker Desktop with Docker Compose



\## Dataset



The application uses the September 2026 Divvy trip dataset.



Download the CSV dataset separately and place it at:



```text

data/202609-divvy-tripdata/202609-divvy-tripdata.csv

```



The dataset is not included in this repository.



\## Running the Application



\### 1. Start Kafka



From the project root:



```bash

docker compose -f kafka/docker-compose.yml up -d

```



\### 2. Install Python dependencies



```bash

cd producer

pip install -r requirements.txt

```



\### 3. Start the producer



Run from the `producer` directory:



```bash

python producer.py --speedup 3000 --late-ratio 0.3

```



\### 4. Run the Flink application



Open another terminal and execute:



```bash

cd flink-app

mvn -Pide clean compile exec:java -Dexec.args="--offsets earliest --ooo 120 --window-min 15"

```



For `latest` offset testing, start the Flink application first and then start the producer.



\### 5. Configuration Arguments



| Argument | Default | Description |

|---|---:|---|

| `--offsets` | `earliest` | Kafka starting offset (`earliest` or `latest`) |

| `--ooo` | `120` | Allowed out-of-order interval in seconds |

| `--window-min` | `15` | Analytics window duration in minutes |

| `--bootstrap` | `localhost:9092` | Kafka bootstrap server |



\### 6. Stop Kafka



From the project root:



```bash

docker compose -f kafka/docker-compose.yml down

```



\## Documentation



Detailed project documentation, including the architecture, implementation details, watermark configuration, and experimental results, will be available in the `docs/` directory.

