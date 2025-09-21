# Kafka Streams Workshop

A hands-on workshop for learning Kafka Streams with IoT sensor data processing. This repository provides a complete local development environment with realistic sensor data and progressive exercises.

## 🎯 Workshop Overview

**Duration:** ~1.5 hours hands-on (2 sessions)  
**Level:** Intermediate Java developers  
**Prerequisites:** Java 21+, Docker (Maven handled automatically)  

### What You'll Learn

**Session 1: Core Stream Processing (45 minutes)**
- Stream processing fundamentals with Kafka Streams
- Filtering and transforming real-time data
- Basic aggregations (count, aggregate, reduce)

**Session 2: Advanced Operations (45 minutes)**  
- Stream-stream joins for event correlation
- Stream-table joins for data enrichment
- Windowed aggregations and time-based analysis
- Testing stream processing topologies

## 🚀 Quick Start

### 1. Start Infrastructure

```bash
# Start Kafka and AKHQ
cd docker
docker-compose up -d

# Verify services are running
docker-compose ps
```

**Services:**
- **Kafka**: localhost:9092
- **AKHQ** (Web UI): http://localhost:8080

### 2. Start Sensor Data Producer

```bash
cd sensor-data-producer

# Build and run (generates data every 5 seconds)
../mvnw clean compile exec:java -s ../.mvn/settings.xml

# Or with custom interval (3 seconds)
../mvnw exec:java -s ../.mvn/settings.xml -Dexec.args="localhost:9092 3"
```

### 3. Start Streams Processor

```bash
cd streams-processor

# Build and run
../mvnw clean compile spring-boot:run -s ../.mvn/settings.xml
```

### 4. Verify Setup

1. Open AKHQ: http://localhost:8080
2. Check topics contain data:
   - `sensor-readings` - Should show incoming sensor data
3. Monitor console output from both applications

### 5. Complete Exercises

Work through the exercises in two sessions:

**Session 1: Core Stream Processing**
1. **[Exercise 1: Basic Filtering](exercises/Exercise1-BasicFiltering.md)**
2. **[Exercise 2: Transformations](exercises/Exercise2-Transformations.md)**  
3. **[Exercise 3: Aggregations](exercises/Exercise3-Aggregations.md)**

**Session 2: Advanced Operations**
4. **[Exercise 4: Stream-Stream Joins](exercises/Exercise4-StreamStreamJoins.md)**
5. **[Exercise 5: Stream-Table Joins](exercises/Exercise5-StreamTableJoins.md)**
6. **[Exercise 6: Windowed Aggregations](exercises/Exercise6-WindowedAggregations.md)**

## 📊 Sample Data

The workshop uses realistic IoT sensor data:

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

**Features:**
- 6 sensor types: Temperature, Humidity, Motion, Air Quality, Pressure, Light
- 3 sensors per type (18 total sensors)
- 10 different locations
- Observable patterns (2-10 minute cycles perfect for workshop demonstrations)
- Battery simulation with gradual drain
- Occasional sensor malfunctions
