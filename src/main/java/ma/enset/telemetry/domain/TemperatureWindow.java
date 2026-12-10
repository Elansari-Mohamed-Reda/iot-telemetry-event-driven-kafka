package ma.enset.telemetry.domain;

import com.fasterxml.jackson.annotation.JsonProperty;

import java.time.Instant;

public record TemperatureWindow(
        @JsonProperty("location") String location,
        @JsonProperty("averageTemperature") double averageTemperature,
        @JsonProperty("sampleCount") long sampleCount,
        @JsonProperty("windowStart") Instant windowStart,
        @JsonProperty("windowEnd") Instant windowEnd
) {
}
