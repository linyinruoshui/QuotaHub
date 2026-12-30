package dev.simcompare.alignment;

import dev.simcompare.domain.AlignedPoint;
import dev.simcompare.domain.AlignmentSnapshot;
import dev.simcompare.domain.PointKey;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;

public final class Aligner {
    private Aligner() {}

    public static AlignmentSnapshot align(Map<String, Map<Long, BigDecimal>> reference,
                                          Map<String, Map<Long, BigDecimal>> simulation) {
        var channels = new TreeSet<>(reference.keySet());
        channels.addAll(simulation.keySet());
        var points = new ArrayList<AlignedPoint>();
        for (String channel : channels) {
            points.addAll(alignChannel(channel, reference.getOrDefault(channel, Map.of()),
                    simulation.getOrDefault(channel, Map.of())));
        }
        return new AlignmentSnapshot(points);
    }

    public static List<AlignedPoint> alignChannel(String channel, Map<Long, BigDecimal> reference,
                                                   Map<Long, BigDecimal> simulation) {
        var frames = new TreeSet<>(reference.keySet());
        frames.addAll(simulation.keySet());
        var result = new ArrayList<AlignedPoint>(frames.size());
        for (long frame : frames) {
            result.add(new AlignedPoint(new PointKey(channel, frame),
                    reference.get(frame), simulation.get(frame)));
        }
        return List.copyOf(result);
    }
}
