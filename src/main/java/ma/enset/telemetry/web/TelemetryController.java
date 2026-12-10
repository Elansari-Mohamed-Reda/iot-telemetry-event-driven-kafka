package ma.enset.telemetry.web;

import ma.enset.telemetry.domain.SensorReading;
import ma.enset.telemetry.domain.TemperatureWindow;
import ma.enset.telemetry.service.LatestReadingStore;
import ma.enset.telemetry.service.TelemetryStreamService;
import org.springframework.cloud.stream.function.StreamBridge;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Flux;

import java.time.Instant;
import java.util.Map;
import java.util.concurrent.ThreadLocalRandom;

@RestController
@RequestMapping("/api/telemetry")
public class TelemetryController {

    private final StreamBridge streamBridge;
    private final LatestReadingStore latestReadingStore;
    private final TelemetryStreamService streamService;

    public TelemetryController(StreamBridge streamBridge,
                               LatestReadingStore latestReadingStore,
                               TelemetryStreamService streamService) {
        this.streamBridge = streamBridge;
        this.latestReadingStore = latestReadingStore;
        this.streamService = streamService;
    }

    @PostMapping
    public SensorReading publish(@RequestBody SensorReading reading) {
        streamBridge.send("telemetry-in", reading);
        return reading;
    }

    @GetMapping("/generate")
    public SensorReading generate(@RequestParam(defaultValue = "sensor-demo") String sensorId,
                                  @RequestParam(defaultValue = "warehouse-north") String location) {
        SensorReading reading = new SensorReading(
                sensorId,
                location,
                18.0 + ThreadLocalRandom.current().nextDouble() * 10.0,
                40.0 + ThreadLocalRandom.current().nextDouble() * 30.0,
                Instant.now());
        streamBridge.send("telemetry-in", reading);
        return reading;
    }

    @GetMapping(value = "/analytics", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public Flux<TemperatureWindow> analytics() {
        return streamService.stream();
    }

    @GetMapping("/latest")
    public Map<String, SensorReading> latest() {
        return latestReadingStore.snapshot();
    }
}
