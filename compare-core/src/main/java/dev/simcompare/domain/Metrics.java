package dev.simcompare.domain;

import java.math.BigDecimal;
import java.math.RoundingMode;

/** Keep exact totals. Only the two ratios are rounded, once, at the boundary. */
public record Metrics(long matched, long missing, long extra, long over,
                      BigDecimal sumError, BigDecimal maxError) {
    public Metrics {
        if (matched < 0 || missing < 0 || extra < 0 || over < 0 || over > matched
                || sumError.signum() < 0 || (matched == 0) != (maxError == null)
                || (matched == 0 && sumError.signum() != 0)
                || (maxError != null && (maxError.signum() < 0 || maxError.compareTo(sumError) > 0))) {
            throw new IllegalArgumentException("[METRICS] inconsistent error totals");
        }
    }

    public long referenceCount() {
        return matched + missing;
    }

    public long simulationCount() {
        return matched + extra;
    }

    public BigDecimal coverage() {
        return ratio(BigDecimal.valueOf(matched), referenceCount());
    }

    public BigDecimal mae() {
        return ratio(sumError, matched);
    }

    private static BigDecimal ratio(BigDecimal numerator, long denominator) {
        return denominator == 0 ? null
                : numerator.divide(BigDecimal.valueOf(denominator), 6, RoundingMode.HALF_UP);
    }
}
