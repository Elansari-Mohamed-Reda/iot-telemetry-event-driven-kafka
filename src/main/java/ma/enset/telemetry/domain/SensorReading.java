package ma.enset.telemetry.domain;

import com.fasterxml.jackson.annotation.JsonProperty;

import java.time.Instant;

public record SensorReading(
        @JsonProperty("sensorId") String sensorId,
        @JsonProperty("location") String location,
        @JsonProperty("temperature") double temperature,
        @JsonProperty("humidity") double humidity,
        @JsonProperty("timestamp") Instant timestamp
) {
    public SensorReading {
        if (sensorId == null || sensorId.isBlank()) {
            throw new IllegalArgumentException("sensorId is required");
        }
        if (location == null || location.isBlank()) {
            throw new IllegalArgumentException("location is required");
        }
        if (humidity < 0 || humidity > 100) {
            throw new IllegalArgumentException("humidity must be between 0 and 100");
        }
        if (timestamp == null) {
            timestamp = Instant.now();
        }
    }
}
