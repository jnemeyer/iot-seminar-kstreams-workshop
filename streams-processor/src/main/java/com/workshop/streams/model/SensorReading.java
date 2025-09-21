package com.workshop.streams.model;

import com.fasterxml.jackson.annotation.JsonFormat;
import com.fasterxml.jackson.annotation.JsonProperty;

import java.time.Instant;
import java.util.Map;

public class SensorReading {
    
    @JsonProperty("sensorId")
    private String sensorId;
    
    @JsonProperty("sensorType")
    private SensorType sensorType;
    
    @JsonProperty("location")
    private String location;
    
    @JsonProperty("timestamp")
    @JsonFormat(shape = JsonFormat.Shape.STRING)
    private Instant timestamp;
    
    @JsonProperty("value")
    private double value;
    
    @JsonProperty("unit")
    private String unit;
    
    @JsonProperty("metadata")
    private Map<String, Object> metadata;

    public SensorReading() {}

    public SensorReading(String sensorId, SensorType sensorType, String location, 
                        Instant timestamp, double value, String unit, Map<String, Object> metadata) {
        this.sensorId = sensorId;
        this.sensorType = sensorType;
        this.location = location;
        this.timestamp = timestamp;
        this.value = value;
        this.unit = unit;
        this.metadata = metadata;
    }

    public String getSensorId() { return sensorId; }
    public void setSensorId(String sensorId) { this.sensorId = sensorId; }

    public SensorType getSensorType() { return sensorType; }
    public void setSensorType(SensorType sensorType) { this.sensorType = sensorType; }

    public String getLocation() { return location; }
    public void setLocation(String location) { this.location = location; }

    public Instant getTimestamp() { return timestamp; }
    public void setTimestamp(Instant timestamp) { this.timestamp = timestamp; }

    public double getValue() { return value; }
    public void setValue(double value) { this.value = value; }

    public String getUnit() { return unit; }
    public void setUnit(String unit) { this.unit = unit; }

    public Map<String, Object> getMetadata() { return metadata; }
    public void setMetadata(Map<String, Object> metadata) { this.metadata = metadata; }

    public boolean hasLowBattery() {
        if (metadata != null && metadata.containsKey("batteryLevel")) {
            Object batteryObj = metadata.get("batteryLevel");
            if (batteryObj instanceof Number) {
                return ((Number) batteryObj).intValue() < 20;
            }
        }
        return false;
    }

    public boolean hasError() {
        return metadata != null && metadata.containsKey("error");
    }

    @Override
    public String toString() {
        return String.format("SensorReading{sensorId='%s', type=%s, location='%s', value=%.2f %s}", 
                           sensorId, sensorType, location, value, unit);
    }
}