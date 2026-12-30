package dev.simcompare.domain;

import java.util.regex.Pattern;

/** A key is local to exactly one pair of input files. */
public record PointKey(String channel, long frame) implements Comparable<PointKey> {
    public static final long MAX_FRAME = 999_999_999_999_999_999L;
    private static final Pattern CHANNEL = Pattern.compile("[A-Za-z0-9_-]{1,64}");

    public PointKey {
        if (channel == null || !CHANNEL.matcher(channel).matches()) {
            throw new IllegalArgumentException("[CHANNEL] expected 1-64 ASCII letters, digits, _ or -");
        }
        if (frame < 0 || frame > MAX_FRAME) {
            throw new IllegalArgumentException("[FRAME] outside 0.." + MAX_FRAME);
        }
    }

    @Override
    public int compareTo(PointKey other) {
        int byChannel = channel.compareTo(other.channel);
        return byChannel != 0 ? byChannel : Long.compare(frame, other.frame);
    }

    @Override
    public String toString() {
        return "(" + channel + "," + frame + ")";
    }
}
