package dev.simcompare.domain;

import java.math.BigDecimal;
import java.util.Objects;

/** The absent side is null. Status and error cannot drift from the two observations. */
public record AlignedPoint(PointKey key, BigDecimal reference, BigDecimal simulation) {
    public enum Status { MATCHED, MISSING, EXTRA }

    public AlignedPoint {
        Objects.requireNonNull(key);
        if (reference == null && simulation == null) {
            throw new IllegalArgumentException("[POINT] both values absent at " + key);
        }
    }

    public Status status() {
        if (reference == null) return Status.EXTRA;
        if (simulation == null) return Status.MISSING;
        return Status.MATCHED;
    }

    public BigDecimal absError() {
        return status() == Status.MATCHED ? reference.subtract(simulation).abs() : null;
    }
}
