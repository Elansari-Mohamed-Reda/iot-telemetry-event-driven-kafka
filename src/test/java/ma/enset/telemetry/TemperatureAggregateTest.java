package ma.enset.telemetry;

import ma.enset.telemetry.domain.SensorReading;
import ma.enset.telemetry.domain.TemperatureAggregate;
import org.junit.jupiter.api.Test;

import java.time.Instant;

import static org.junit.jupiter.api.Assertions.assertEquals;

class TemperatureAggregateTest {

    @Test
    void accumulatesSumAndCount() {
        TemperatureAggregate aggregate = TemperatureAggregate.empty()
                .add(new SensorReading("s1", "north", 20.0, 40.0, Instant.now()))
                .add(new SensorReading("s2", "north", 24.0, 50.0, Instant.now()));

        assertEquals(44.0, aggregate.getSum(), 0.0001);
        assertEquals(2, aggregate.getCount());
        assertEquals(22.0, aggregate.average(), 0.0001);
    }

    @Test
    void emptyAggregateHasZeroAverage() {
        assertEquals(0.0, TemperatureAggregate.empty().average(), 0.0001);
    }

    @Test
    void readingRequiresSensorAndLocation() {
        org.junit.jupiter.api.Assertions.assertThrows(IllegalArgumentException.class,
                () -> new SensorReading("", "north", 20, 40, Instant.now()));
        org.junit.jupiter.api.Assertions.assertThrows(IllegalArgumentException.class,
                () -> new SensorReading("s1", "", 20, 40, Instant.now()));
    }

    @Test
    void humidityMustBeAPercentage() {
        org.junit.jupiter.api.Assertions.assertThrows(IllegalArgumentException.class,
                () -> new SensorReading("s1", "north", 20, -1, Instant.now()));
        org.junit.jupiter.api.Assertions.assertThrows(IllegalArgumentException.class,
                () -> new SensorReading("s1", "north", 20, 101, Instant.now()));
    }
}
