package com.workshop.streams.model;

import com.fasterxml.jackson.annotation.JsonFormat;
import com.fasterxml.jackson.annotation.JsonProperty;

import java.time.Instant;

public class ProcessedReading {

    @JsonProperty("sensorId")
    private String sensorId;

    @JsonProperty("sensorType")
    private SensorType sensorType;

    @JsonProperty("location")
    private String location;

    @JsonProperty("timestamp")
    @JsonFormat(shape = JsonFormat.Shape.STRING)
    private Instant timestamp;

    @JsonProperty("originalValue")
    private double originalValue;

    @JsonProperty("processedValue")
    private double processedValue;

    @JsonProperty("unit")
    private String unit;

    @JsonProperty("processingType")
    private String processingType;


    public ProcessedReading() {
    }


    public ProcessedReading(
            String sensorId, SensorType sensorType, String location,
            Instant timestamp, double originalValue, double processedValue,
            String unit, String processingType
    ) {
        this.sensorId = sensorId;
        this.sensorType = sensorType;
        this.location = location;
        this.timestamp = timestamp;
        this.originalValue = originalValue;
        this.processedValue = processedValue;
        this.unit = unit;
        this.processingType = processingType;
    }


    public String getSensorId() {
        return sensorId;
    }


    public void setSensorId(String sensorId) {
        this.sensorId = sensorId;
    }


    public SensorType getSensorType() {
        return sensorType;
    }


    public void setSensorType(SensorType sensorType) {
        this.sensorType = sensorType;
    }


    public String getLocation() {
        return location;
    }


    public void setLocation(String location) {
        this.location = location;
    }


    public Instant getTimestamp() {
        return timestamp;
    }


    public void setTimestamp(Instant timestamp) {
        this.timestamp = timestamp;
    }


    public double getOriginalValue() {
        return originalValue;
    }


    public void setOriginalValue(double originalValue) {
        this.originalValue = originalValue;
    }


    public double getProcessedValue() {
        return processedValue;
    }


    public void setProcessedValue(double processedValue) {
        this.processedValue = processedValue;
    }


    public String getUnit() {
        return unit;
    }


    public void setUnit(String unit) {
        this.unit = unit;
    }


    public String getProcessingType() {
        return processingType;
    }


    public void setProcessingType(String processingType) {
        this.processingType = processingType;
    }


    @Override
    public String toString() {
        return String.format("ProcessedReading{sensorId='%s', type=%s, processed=%.2f %s (%s)}",
                sensorId, sensorType, processedValue, unit, processingType);
    }
}
