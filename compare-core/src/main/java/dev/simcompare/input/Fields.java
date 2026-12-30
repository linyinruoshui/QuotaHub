package dev.simcompare.input;

import dev.simcompare.domain.PointKey;
import dev.simcompare.domain.ToleranceRule;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.regex.Pattern;

/** Shared grammar for raw observations, persisted data and command-line values. */
public final class Fields {
    private static final Pattern FRAME = Pattern.compile("[0-9]{1,18}");
    private static final Pattern DECIMAL = Pattern.compile("[+-]?[0-9]{1,30}(?:\\.[0-9]{1,15})?");
    // Subtracting two legal observations of opposite signs may need a 31st digit.
    private static final Pattern ERROR = Pattern.compile("[0-9]{1,31}(?:\\.[0-9]{1,15})?");

    private Fields() {}

    public static PointKey key(String channel, String frame) {
        if (!FRAME.matcher(frame).matches()) {
            throw new IllegalArgumentException("[FRAME] expected 1-18 non-negative decimal digits");
        }
        return new PointKey(channel, Long.parseLong(frame));
    }

    public static BigDecimal value(String raw) {
        if (!DECIMAL.matcher(raw).matches()) {
            throw new IllegalArgumentException("[VALUE] expected a signed or unsigned decimal "
                    + "(1-30 integer and optionally 1-15 fractional digits)");
        }
        return new BigDecimal(raw);
    }

    public static BigDecimal error(String raw) {
        if (!ERROR.matcher(raw).matches()) {
            throw new IllegalArgumentException("[ABS_ERROR] invalid non-negative absolute error");
        }
        return new BigDecimal(raw);
    }

    public static ToleranceRule tolerance(String raw) {
        if (!DECIMAL.matcher(raw).matches()) {
            throw new IllegalArgumentException("[TOLERANCE] expected a non-negative plain decimal");
        }
        return new ToleranceRule(new BigDecimal(raw));
    }

    public static BigInteger radius(String raw) {
        if (!raw.matches("[0-9]+")) {
            throw new IllegalArgumentException("[RADIUS] expected a non-negative integer");
        }
        return new BigInteger(raw);
    }
}
