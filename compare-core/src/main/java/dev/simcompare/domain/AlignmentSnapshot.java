package dev.simcompare.domain;

import java.util.List;

/** Ordered union, independent of all scoring rules and source file locations. */
public record AlignmentSnapshot(List<AlignedPoint> points) {
    public AlignmentSnapshot {
        points = List.copyOf(points);
        if (points.isEmpty()) {
            throw new IllegalArgumentException("[EMPTY] reference and simulation contain no data");
        }
        PointKey previous = null;
        for (AlignedPoint point : points) {
            int order = previous == null ? -1 : previous.compareTo(point.key());
            if (order == 0) {
                throw new IllegalArgumentException("[DUPLICATE] snapshot key=" + point.key());
            }
            if (order > 0) {
                throw new IllegalArgumentException("[ORDER] snapshot key=" + point.key() + " after " + previous);
            }
            previous = point.key();
        }
    }

    public long referenceCount() {
        return points.stream().filter(p -> p.reference() != null).count();
    }

    public long simulationCount() {
        return points.stream().filter(p -> p.simulation() != null).count();
    }
}
