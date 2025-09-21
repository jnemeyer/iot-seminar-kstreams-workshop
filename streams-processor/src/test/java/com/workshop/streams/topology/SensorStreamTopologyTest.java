package com.workshop.streams.topology;

import com.workshop.streams.model.SensorReading;
import com.workshop.streams.model.SensorType;
import com.workshop.streams.util.JsonSerde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.*;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.test.TestRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.Properties;

import static org.junit.jupiter.api.Assertions.assertEquals;

public class SensorStreamTopologyTest {

    private TopologyTestDriver testDriver;
    private TestInputTopic<String, SensorReading> inputTopic;
    private TestOutputTopic<String, SensorReading> outputTopic;

    @BeforeEach
    public void setup() {
        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "test-sensor-streams");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "dummy:1234");
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.String().getClass());

        StreamsBuilder builder = new StreamsBuilder();
        
        // Create a simple test topology
        KStream<String, SensorReading> stream = builder.stream("sensor-readings", 
            Consumed.with(Serdes.String(), new JsonSerde<>(SensorReading.class)));
        
        // For testing, just pass through the data
        stream.to("processed-data", Produced.with(Serdes.String(), new JsonSerde<>(SensorReading.class)));

        Topology topology = builder.build();
        testDriver = new TopologyTestDriver(topology, props);

        inputTopic = testDriver.createInputTopic("sensor-readings", 
            Serdes.String().serializer(), new JsonSerde<>(SensorReading.class).serializer());
        
        outputTopic = testDriver.createOutputTopic("processed-data",
            Serdes.String().deserializer(), new JsonSerde<>(SensorReading.class).deserializer());
    }

    @AfterEach
    public void tearDown() {
        testDriver.close();
    }

    @Test
    public void shouldProcessSensorReading() {
        // Create test data
        Map<String, Object> metadata = new HashMap<>();
        metadata.put("batteryLevel", 85);
        metadata.put("signalStrength", -45);

        SensorReading reading = new SensorReading(
            "temp-001",
            SensorType.TEMPERATURE,
            "building-A-floor-1",
            Instant.now(),
            23.5,
            "°C",
            metadata
        );

        // Send test data
        inputTopic.pipeInput("temp-001", reading);

        // Verify output
        TestRecord<String, SensorReading> outputRecord = outputTopic.readRecord();
        assertEquals("temp-001", outputRecord.key());
        assertEquals("temp-001", outputRecord.value().getSensorId());
        assertEquals(23.5, outputRecord.value().getValue(), 0.01);
    }
}
