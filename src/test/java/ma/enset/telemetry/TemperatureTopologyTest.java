package ma.enset.telemetry;

import ma.enset.telemetry.domain.SensorReading;
import ma.enset.telemetry.domain.TemperatureWindow;
import ma.enset.telemetry.function.TelemetryFunctions;
import ma.enset.telemetry.service.LatestReadingStore;
import ma.enset.telemetry.service.TelemetryStreamService;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.TestInputTopic;
import org.apache.kafka.streams.TestOutputTopic;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.TopologyTestDriver;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Produced;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.support.serializer.JsonSerde;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Properties;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

class TemperatureTopologyTest {

    @Test
    void aggregatesAverageTemperaturePerLocationInWindow() {
        JsonSerde<SensorReading> readingSerde = new JsonSerde<>(SensorReading.class);
        JsonSerde<TemperatureWindow> windowSerde = new JsonSerde<>(TemperatureWindow.class);

        StreamsBuilder builder = new StreamsBuilder();
        KStream<String, SensorReading> input = builder.stream(
                "telemetry-in", Consumed.with(Serdes.String(), readingSerde));
        TelemetryFunctions functions = new TelemetryFunctions(
                new LatestReadingStore(), new TelemetryStreamService());
        functions.temperatureAnalytics().apply(input)
                .to("telemetry-analytics", Produced.with(Serdes.String(), windowSerde));

        Topology topology = builder.build();
        Properties properties = new Properties();
        properties.put(StreamsConfig.APPLICATION_ID_CONFIG, "temperature-topology-test");
        properties.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "dummy:9092");

        Instant start = Instant.parse("2026-12-08T10:00:00Z");
        try (TopologyTestDriver driver = new TopologyTestDriver(topology, properties, start)) {
            TestInputTopic<String, SensorReading> inputTopic = driver.createInputTopic(
                    "telemetry-in", new StringSerializer(), readingSerde.serializer());
            TestOutputTopic<String, TemperatureWindow> outputTopic = driver.createOutputTopic(
                    "telemetry-analytics", new StringDeserializer(), windowSerde.deserializer());

            inputTopic.pipeInput("sensor-1", new SensorReading("sensor-1", "north", 20.0, 40.0, start), start);
            inputTopic.pipeInput("sensor-2", new SensorReading("sensor-2", "north", 30.0, 45.0, start.plusSeconds(1)),
                    start.plusSeconds(1));
            inputTopic.advanceTime(Duration.ofSeconds(12));

            List<org.apache.kafka.streams.KeyValue<String, TemperatureWindow>> values =
                    outputTopic.readKeyValuesToList();
            assertFalse(values.isEmpty());
            TemperatureWindow last = values.get(values.size() - 1).value;
            assertEquals("north", last.location());
            assertEquals(25.0, last.averageTemperature(), 0.01);
            assertEquals(2, last.sampleCount());
        }
    }
}
