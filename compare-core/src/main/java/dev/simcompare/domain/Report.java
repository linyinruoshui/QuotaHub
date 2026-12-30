package dev.simcompare.domain;

import java.util.Collections;
import java.util.List;
import java.util.NavigableMap;
import java.util.TreeMap;

public record Report(ToleranceRule rule, Metrics total, NavigableMap<String, Metrics> channels,
                     List<AlignedPoint> issues) {
    public Report {
        channels = Collections.unmodifiableNavigableMap(new TreeMap<>(channels));
        issues = List.copyOf(issues);
        if (issues.size() != total.missing() + total.extra() + total.over()) {
            throw new IllegalArgumentException("[REPORT] issue count differs from totals");
        }
    }
}
