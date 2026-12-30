package io.simcompare.starter;

import io.simcompare.pool.PoolSpec;
import java.time.Duration;
import java.util.Map;
import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties("simcompare.pool")
public record PoolProperties(Map<String, Settings> specs) {
    public PoolProperties {
        specs = specs == null ? Map.of() : Map.copyOf(specs);
    }

    public record Settings(int core, int max, Duration keepAlive, int queueCapacity,
                           String threadNamePrefix, Duration shutdownTimeout) {}

    public PoolSpec spec(String id) {
        var s = specs.get(id);
        if (s == null) throw new IllegalArgumentException("Missing simcompare.pool.specs." + id);
        return new PoolSpec(id, s.core, s.max, s.keepAlive, s.queueCapacity, s.threadNamePrefix, s.shutdownTimeout);
    }
}
