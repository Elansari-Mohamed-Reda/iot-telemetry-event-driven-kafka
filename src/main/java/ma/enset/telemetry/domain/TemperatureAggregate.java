package ma.enset.telemetry.domain;

import java.util.Objects;

/**
 * Mutable aggregate used by Kafka Streams. A no-argument constructor is required
 * for JSON state-store serialization.
 */
public class TemperatureAggregate {

    private double sum;
    private long count;

    public TemperatureAggregate() {
    }

    public TemperatureAggregate(double sum, long count) {
        this.sum = sum;
        this.count = count;
    }

    public static TemperatureAggregate empty() {
        return new TemperatureAggregate();
    }

    public TemperatureAggregate add(SensorReading reading) {
        return new TemperatureAggregate(sum + reading.temperature(), count + 1);
    }

    public double getSum() {
        return sum;
    }

    public void setSum(double sum) {
        this.sum = sum;
    }

    public long getCount() {
        return count;
    }

    public void setCount(long count) {
        this.count = count;
    }

    public double average() {
        return count == 0 ? 0.0 : sum / count;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof TemperatureAggregate that)) {
            return false;
        }
        return Double.compare(that.sum, sum) == 0 && count == that.count;
    }

    @Override
    public int hashCode() {
        return Objects.hash(sum, count);
    }
}
