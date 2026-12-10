package ma.enset.telemetry.service;

import ma.enset.telemetry.domain.SensorReading;
import org.springframework.stereotype.Component;

import java.util.Comparator;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

@Component
public class LatestReadingStore {

    private final Map<String, SensorReading> readings = new ConcurrentHashMap<>();

    public void put(SensorReading reading) {
        readings.put(reading.sensorId(), reading);
    }

    public Map<String, SensorReading> snapshot() {
        return readings.entrySet().stream()
                .sorted(Map.Entry.comparingByKey(Comparator.naturalOrder()))
                .collect(java.util.stream.Collectors.toMap(
                        Map.Entry::getKey,
                        Map.Entry::getValue,
                        (left, right) -> right,
                        java.util.LinkedHashMap::new));
    }
}
