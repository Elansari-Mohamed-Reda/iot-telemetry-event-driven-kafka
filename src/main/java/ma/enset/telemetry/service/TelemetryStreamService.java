package ma.enset.telemetry.service;

import ma.enset.telemetry.domain.TemperatureWindow;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Sinks;

@Service
public class TelemetryStreamService {

    private final Sinks.Many<TemperatureWindow> sink =
            Sinks.many().multicast().onBackpressureBuffer();

    public void publish(TemperatureWindow window) {
        sink.tryEmitNext(window);
    }

    public Flux<TemperatureWindow> stream() {
        return sink.asFlux();
    }
}
