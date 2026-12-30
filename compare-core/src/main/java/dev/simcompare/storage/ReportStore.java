package dev.simcompare.storage;

import dev.simcompare.domain.AlignedPoint;
import dev.simcompare.domain.Metrics;
import dev.simcompare.domain.Report;

import java.io.IOException;
import java.math.BigDecimal;
import java.nio.file.Path;
import java.util.List;

public final class ReportStore {
    private static final String SUMMARY = "reference_count,simulation_count,matched,missing,extra,over,coverage,mae,max_error";

    private ReportStore() {}

    public static void save(Path output, SnapshotStore.Verified source, Report report) throws IOException {
        Publisher.directory(output, source.directory(), stage -> {
            String summary = stage.write("summary.csv", out -> out.write(SUMMARY + "\n" + row(report.total())));
            String channels = stage.write("channels.csv", out -> {
                out.write("channel," + SUMMARY + "\n");
                for (var entry : report.channels().entrySet()) {
                    out.write(entry.getKey() + "," + row(entry.getValue()));
                }
            });
            String issues = stage.write("issues.csv", out -> DetailCsv.write(out, report.issues(), true));
            stage.write("report.properties", out -> out.write(
                    "schema.version=1\nrule.version=1\nscoring.version=1\n"
                    + "tolerance=" + report.rule().tolerance().toPlainString() + "\n"
                    + "aligned.sha256=" + source.alignedHash() + "\n"
                    + "ref.sha256=" + source.refHash() + "\nsim.sha256=" + source.simHash() + "\n"
                    + "sum_error=" + DetailCsv.decimal(report.total().sumError()) + "\n"
                    + "summary.sha256=" + summary + "\nchannels.sha256=" + channels
                    + "\nissues.sha256=" + issues + "\n"));
        });
    }

    public static void replay(Path output, SnapshotStore.Verified source, List<AlignedPoint> rows)
            throws IOException {
        Publisher.file(output, source.directory(), out -> DetailCsv.write(out, rows, false));
    }

    private static String row(Metrics m) {
        return m.referenceCount() + "," + m.simulationCount() + "," + m.matched() + "," + m.missing() + ","
                + m.extra() + "," + m.over() + "," + ratio(m.coverage()) + "," + ratio(m.mae()) + ","
                + (m.maxError() == null ? "NA" : DetailCsv.decimal(m.maxError())) + "\n";
    }

    private static String ratio(BigDecimal value) {
        return value == null ? "NA" : value.toPlainString();
    }
}
