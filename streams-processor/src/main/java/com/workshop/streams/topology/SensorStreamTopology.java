package com.workshop.streams.topology;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.KStream;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import com.workshop.streams.exercises.Exercise1Implementation;
import com.workshop.streams.model.SensorReading;
import com.workshop.streams.util.JsonSerde;

@Component
public class SensorStreamTopology {

    @Value("${workshop.topics.input}")
    private String sensorReadingsTopic;

    @Autowired
    public void buildPipeline(StreamsBuilder streamsBuilder, Exercise1Implementation exercise1Implementation) {

        final KStream<String, SensorReading> sensorReadingStream = streamsBuilder.stream(sensorReadingsTopic,
                Consumed.with(Serdes.String(), new JsonSerde<>(SensorReading.class)));

        exercise1Implementation.implementExercise1(sensorReadingStream);
    }
}
