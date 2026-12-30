package dev.simcompare.replay;

import dev.simcompare.domain.AlignedPoint;
import dev.simcompare.domain.AlignmentSnapshot;
import dev.simcompare.domain.PointKey;

import java.math.BigInteger;
import java.util.List;

public final class Replay {
    private Replay() {}

    public static List<AlignedPoint> window(AlignmentSnapshot snapshot, PointKey center, BigInteger radius) {
        if (radius.signum() < 0) {
            throw new IllegalArgumentException("[RADIUS] radius must be non-negative");
        }
        var points = snapshot.points();
        int pivot = lowerBound(points, center);
        if (pivot == points.size() || !points.get(pivot).key().equals(center)) {
            throw new IllegalArgumentException("[UNKNOWN_KEY] center " + center + " not in snapshot");
        }
        // No two legal frames can be farther apart. Both bounds now fit in long.
        long span = radius.min(BigInteger.valueOf(PointKey.MAX_FRAME)).longValueExact();
        long first = Math.max(0, center.frame() - span);
        long last = Math.min(PointKey.MAX_FRAME, center.frame() + span);
        int start = lowerBound(points, new PointKey(center.channel(), first));
        int end = pivot + 1;
        while (end < points.size()) {
            var key = points.get(end).key();
            if (!key.channel().equals(center.channel()) || key.frame() > last) break;
            end++;
        }
        return List.copyOf(points.subList(start, end));
    }

    private static int lowerBound(List<AlignedPoint> points, PointKey key) {
        int lo = 0, hi = points.size();
        while (lo < hi) {
            int mid = lo + (hi - lo) / 2;
            if (points.get(mid).key().compareTo(key) < 0) lo = mid + 1;
            else hi = mid;
        }
        return lo;
    }
}
