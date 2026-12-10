package ma.enset.telemetry.function;

import ma.enset.telemetry.domain.SensorReading;
import ma.enset.telemetry.domain.TemperatureAggregate;
import ma.enset.telemetry.domain.TemperatureWindow;
import ma.enset.telemetry.service.LatestReadingStore;
import ma.enset.telemetry.service.TelemetryStreamService;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.kstream.Grouped;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.TimeWindows;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.support.serializer.JsonSerde;

import java.time.Duration;
import java.time.Instant;
import java.util.Random;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;

@Configuration
public class TelemetryFunctions {

    private static final String[] LOCATIONS = {"warehouse-north", "warehouse-south", "cold-room"};
    private static final Random RANDOM = new Random();

    private final LatestReadingStore latestReadingStore;
    private final TelemetryStreamService streamService;

    public TelemetryFunctions(LatestReadingStore latestReadingStore, TelemetryStreamService streamService) {
        this.latestReadingStore = latestReadingStore;
        this.streamService = streamService;
    }

    @Bean
    public Supplier<SensorReading> sensorReadingSupplier() {
        return () -> {
            String location = LOCATIONS[RANDOM.nextInt(LOCATIONS.length)];
            return new SensorReading(
                    "sensor-" + (RANDOM.nextInt(5) + 1),
                    location,
                    15.0 + RANDOM.nextDouble() * 15.0,
                    35.0 + RANDOM.nextDouble() * 40.0,
                    Instant.now());
        };
    }

    @Bean
    public Consumer<SensorReading> sensorReadingConsumer() {
        return reading -> {
            latestReadingStore.put(reading);
            System.out.printf("[telemetry] %s @ %s -> %.2f C, %.2f %% RH%n",
                    reading.sensorId(), reading.location(), reading.temperature(), reading.humidity());
        };
    }

    @Bean
    public Function<KStream<String, SensorReading>, KStream<String, TemperatureWindow>> temperatureAnalytics() {
        JsonSerde<SensorReading> readingSerde = new JsonSerde<>(SensorReading.class);
        JsonSerde<TemperatureAggregate> aggregateSerde = new JsonSerde<>(TemperatureAggregate.class);

        return input -> input
                .selectKey((key, reading) -> reading.location())
                .groupByKey(Grouped.with(Serdes.String(), readingSerde))
                .windowedBy(TimeWindows.ofSizeAndGrace(Duration.ofSeconds(10), Duration.ZERO))
                .aggregate(
                        TemperatureAggregate::empty,
                        (location, reading, aggregate) -> aggregate.add(reading),
                        Materialized.with(Serdes.String(), aggregateSerde))
                .toStream()
                .map((windowedKey, aggregate) -> KeyValue.pair(
                        windowedKey.key(),
                        new TemperatureWindow(
                                windowedKey.key(),
                                Math.round(aggregate.average() * 100.0) / 100.0,
                                aggregate.getCount(),
                                windowedKey.window().startTime(),
                                windowedKey.window().endTime())));
    }

    @Bean
    public Consumer<TemperatureWindow> analyticsSink() {
        return streamService::publish;
    }
}
