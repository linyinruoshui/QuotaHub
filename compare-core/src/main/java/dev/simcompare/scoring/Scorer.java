package dev.simcompare.scoring;

import dev.simcompare.domain.AlignedPoint;
import dev.simcompare.domain.AlignmentSnapshot;
import dev.simcompare.domain.Metrics;
import dev.simcompare.domain.Report;
import dev.simcompare.domain.ToleranceRule;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.TreeMap;

public final class Scorer {
    private Scorer() {}

    public static Report score(AlignmentSnapshot snapshot, ToleranceRule rule) {
        var total = new Counter();
        var byChannel = new TreeMap<String, Counter>();
        var issues = new ArrayList<AlignedPoint>();
        for (var point : snapshot.points()) {
            var status = point.status();
            BigDecimal error = point.absError();
            boolean over = error != null && rule.exceededBy(error);
            total.add(status, error, over);
            byChannel.computeIfAbsent(point.key().channel(), k -> new Counter()).add(status, error, over);
            if (status != AlignedPoint.Status.MATCHED || over) issues.add(point);
        }
        var channels = new TreeMap<String, Metrics>();
        byChannel.forEach((name, counter) -> channels.put(name, counter.finish()));
        return new Report(rule, total.finish(), channels, issues);
    }

    private static final class Counter {
        private long matched, missing, extra, over;
        private BigDecimal sum = BigDecimal.ZERO;
        private BigDecimal max;

        void add(AlignedPoint.Status status, BigDecimal error, boolean exceeded) {
            switch (status) {
                case MISSING -> missing++;
                case EXTRA -> extra++;
                case MATCHED -> {
                    matched++;
                    if (exceeded) over++;
                    sum = sum.add(error);
                    max = max == null ? error : max.max(error);
                }
            }
        }

        Metrics finish() {
            return new Metrics(matched, missing, extra, over, sum, max);
        }
    }
}
