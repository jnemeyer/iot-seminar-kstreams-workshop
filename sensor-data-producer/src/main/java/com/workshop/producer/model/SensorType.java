package com.workshop.producer.model;

public enum SensorType {
    TEMPERATURE("°C", -20, 50),
    HUMIDITY("%", 0, 100),
    MOTION("bool", 0, 1),
    AIR_QUALITY("ppm", 0, 500),
    PRESSURE("hPa", 950, 1050),
    LIGHT("lux", 0, 10000);

    private final String defaultUnit;
    private final double minValue;
    private final double maxValue;

    SensorType(String defaultUnit, double minValue, double maxValue) {
        this.defaultUnit = defaultUnit;
        this.minValue = minValue;
        this.maxValue = maxValue;
    }

    public String getDefaultUnit() {
        return defaultUnit;
    }

    public double getMinValue() {
        return minValue;
    }

    public double getMaxValue() {
        return maxValue;
    }
}