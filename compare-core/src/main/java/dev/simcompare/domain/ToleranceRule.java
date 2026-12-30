package dev.simcompare.domain;

import java.math.BigDecimal;
import java.util.Objects;

/** Equality with the tolerance is a pass. No rounding is permitted here. */
public record ToleranceRule(BigDecimal tolerance) {
    public ToleranceRule {
        if (Objects.requireNonNull(tolerance).signum() < 0) {
            throw new IllegalArgumentException("[TOLERANCE] tolerance must be non-negative");
        }
    }

    public boolean exceededBy(BigDecimal absoluteError) {
        return absoluteError.compareTo(tolerance) > 0;
    }
}
