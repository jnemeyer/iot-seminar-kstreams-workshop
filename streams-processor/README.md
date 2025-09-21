# Kafka Streams Processor

A Spring Boot application with Kafka Streams configured for processing IoT sensor data. This application serves as the foundation for workshop exercises.

## Features

- Pre-configured Spring Boot application with Kafka Streams
- JSON serialization/deserialization utilities
- Sample data models for sensor readings
- Unit test framework with TopologyTestDriver
- Health check endpoints
- Actuator integration for monitoring

## Project Structure

```
src/main/java/com/workshop/streams/
├── StreamsProcessorApplication.java    # Main Spring Boot application
├── model/
│   ├── SensorReading.java             # Input data model
│   ├── ProcessedReading.java          # Output data model
│   └── SensorType.java                # Sensor type enumeration
├── topology/
│   └── SensorStreamTopology.java     # Main topology (TODO: implement logic)
└── util/
    └── JsonSerde.java                 # JSON serialization utilities
```

## Quick Start

### Prerequisites
- Java 21 or higher
- Maven handled automatically via wrapper
- Kafka running on localhost:9092

### Running the Application

```bash
# Build the application
../mvnw clean compile -s ../.mvn/settings.xml

# Run the application
../mvnw spring-boot:run -s ../.mvn/settings.xml

# Or run with custom Kafka server
../mvnw spring-boot:run -s ../.mvn/settings.xml -Dspring-boot.run.arguments=--spring.kafka.bootstrap-servers=localhost:9092
```

### Configuration

Key configuration properties in `application.yml`:

```yaml
spring:
  kafka:
    bootstrap-servers: localhost:9092
    streams:
      application-id: sensor-processing-app
      
workshop:
  topics:
    input: sensor-readings
    # Exercise topics auto-created:
    # - exercise1-temperature, exercise1-building-a, exercise1-low-battery
    # - exercise2-temperature-f, exercise2-normalized, exercise2-enriched  
    # - exercise3-sensor-counts, exercise3-temp-averages, exercise3-activity-windows
    # - exercise4-comfort-analysis, exercise4-sensor-correlation
```

## Workshop TODO Tasks

The main topology class `SensorStreamTopology.java` contains TODO comments where participants will implement their stream processing logic:

### Exercise 1: Basic Filtering
Filter sensor readings by type or location

### Exercise 2: Transformations  
Transform temperature units or enrich data with additional fields

### Exercise 3: Aggregations
Calculate rolling averages or count readings by location

### Exercise 4: Joins
Join sensor readings with configuration data

## Testing

Run unit tests with:

```bash
mvn test
```

The test framework uses Kafka Streams' `TopologyTestDriver` for testing stream processing logic without requiring a running Kafka cluster.

### Writing Tests

```java
@Test
public void shouldFilterTemperatureReadings() {
    // Create test input
    SensorReading reading = new SensorReading(/*...*/);
    inputTopic.pipeInput("sensor-001", reading);
    
    // Verify output
    TestRecord<String, SensorReading> result = outputTopic.readRecord();
    assertEquals(expected, result.value());
}
```

## Monitoring

The application includes Spring Boot Actuator endpoints:

- Health: `http://localhost:8080/actuator/health`
- Kafka Streams metrics: `http://localhost:8080/actuator/kafka-streams`

## Data Models

### Input: SensorReading
```json
{
  "sensorId": "temp-001",
  "sensorType": "TEMPERATURE", 
  "location": "building-A-floor-2",
  "timestamp": "2024-01-15T10:30:00Z",
  "value": 23.5,
  "unit": "°C",
  "metadata": {
    "batteryLevel": 85,
    "signalStrength": -45
  }
}
```

### Output: ProcessedReading
```json
{
  "sensorId": "temp-001",
  "sensorType": "TEMPERATURE",
  "location": "building-A-floor-2", 
  "timestamp": "2024-01-15T10:30:00Z",
  "originalValue": 23.5,
  "processedValue": 74.3,
  "unit": "°F",
  "processingType": "celsius_to_fahrenheit"
}
```

## Next Steps

1. Start the Kafka infrastructure (`docker/`)
2. Start the sensor data producer
3. Run this streams processor
4. Implement your processing logic in `SensorStreamTopology.java`
5. Monitor results in AKHQ (http://localhost:8080)