# Sensor Data Producer

A Java application that generates realistic IoT sensor data and publishes it to Kafka.

## Features

- Generates data for 6 types of sensors: Temperature, Humidity, Motion, Air Quality, Pressure, Light
- 3 sensors per type (18 total sensors)
- Realistic data patterns (heating/cooling cycles, activity bursts, ventilation patterns)
- Battery level simulation with gradual drain
- Occasional sensor malfunctions
- Configurable data generation interval

## Generated Data Format

```json
{
  "sensorId": "temperature-001",
  "sensorType": "TEMPERATURE",
  "location": "building-A-floor-2", 
  "timestamp": "2024-01-15T10:30:00Z",
  "value": 23.5,
  "unit": "°C",
  "metadata": {
    "batteryLevel": 85,
    "signalStrength": -45,
    "lowBattery": false
  }
}
```

## Running the Producer

### Prerequisites
- Java 21 or higher
- Maven handled automatically via wrapper
- Kafka running on localhost:9092 (or specify different server)

### Build and Run

```bash
# Build the application
../mvnw clean compile -s ../.mvn/settings.xml

# Run with default settings (localhost:9092, 5 second interval)
../mvnw exec:java -s ../.mvn/settings.xml

# Run with custom Kafka server
../mvnw exec:java -s ../.mvn/settings.xml -Dexec.args="localhost:9092"

# Run with custom server and interval (3 seconds)
../mvnw exec:java -s ../.mvn/settings.xml -Dexec.args="localhost:9092 3"
```

### Command Line Arguments

1. **Bootstrap Servers** (optional): Kafka server address (default: `localhost:9092`)
2. **Interval** (optional): Data generation interval in seconds (default: `5`)

## Sensor Types and Locations

### Sensor Types
- **TEMPERATURE**: -20°C to 50°C with 10-minute heating/cooling cycles (±4°C variation)
- **HUMIDITY**: 0% to 100% with 5-minute ventilation cycles (+8% spikes)  
- **MOTION**: Boolean (0/1) with 2-minute activity patterns (30% vs 5% activity)
- **AIR_QUALITY**: 0-500 ppm with 3-minute activity bursts (+80 ppm spikes)
- **PRESSURE**: 950-1050 hPa with 8-minute weather simulation cycles (±5 hPa)
- **LIGHT**: 0-10000 lux with 4-minute lighting events (+2000 lux spikes)

### Locations
- building-A-floor-1, building-A-floor-2, building-A-floor-3
- building-B-floor-1, building-B-floor-2  
- warehouse-zone-1, warehouse-zone-2, warehouse-zone-3
- parking-garage, server-room

## Realistic Features

- **Battery Simulation**: Starts at 80-100%, gradually drains, triggers low battery alerts
- **Signal Strength**: Varies between -30 to -70 dBm
- **Sensor Failures**: 0.5% chance of malfunction errors
- **Time-based Patterns**: Observable cycles every 2-10 minutes for engaging workshop demonstrations

## Monitoring

The producer logs sensor readings at DEBUG level and errors at ERROR level. To see all readings:

```bash
# Add to src/main/resources/simplelogger.properties
org.slf4j.simpleLogger.log.com.workshop.producer=DEBUG
```

## Stopping

The producer handles graceful shutdown on SIGTERM/SIGINT (Ctrl+C).