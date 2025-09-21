# Kafka Infrastructure

This directory contains the Docker setup for the Kafka Streams workshop infrastructure.

## Services

- **Kafka**: Apache Kafka broker running in KRaft mode (port 9092)
- **AKHQ**: Web UI for Kafka management and monitoring (port 8080)

## Pre-configured Topics

- `sensor-readings`: Raw IoT sensor data input
- `sensor-config`: Sensor configuration data (for Exercise 5)

## Quick Start

```bash
# Start all services
docker-compose up -d

# Check service status
docker-compose ps

# View logs
docker-compose logs -f

# Stop services
docker-compose down
```

## Accessing Services

- **AKHQ Web UI**: http://localhost:8080
- **Kafka Bootstrap Server**: localhost:9092

## Verification

After starting the services, verify everything is working:

1. Open AKHQ at http://localhost:8080
2. Navigate to "Topics" to see the pre-created topics
3. Check that topics show 0 messages initially (before starting the producer)

## Troubleshooting

- If Kafka fails to start, make sure port 9092 is not in use
- If AKHQ shows connection errors, wait a minute for Kafka to fully initialize
- Use `docker-compose logs kafka` to check Kafka startup logs