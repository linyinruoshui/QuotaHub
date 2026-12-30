package dev.simcompare.storage;

import dev.simcompare.domain.AlignedPoint;
import dev.simcompare.input.Fields;

import java.io.BufferedWriter;
import java.io.IOException;
import java.math.BigDecimal;
import java.util.List;

final class DetailCsv {
    static final String HEADER = "channel,frame,reference,simulation,abs_error,status";

    private DetailCsv() {}

    static void write(BufferedWriter out, List<AlignedPoint> rows, boolean issues) throws IOException {
        out.write(HEADER + "\n");
        for (var p : rows) {
            String status = issues && p.status() == AlignedPoint.Status.MATCHED ? "OVER" : p.status().name();
            out.write(p.key().channel() + "," + p.key().frame() + "," + decimal(p.reference()) + ","
                    + decimal(p.simulation()) + "," + decimal(p.absError()) + "," + status + "\n");
        }
    }

    static String decimal(BigDecimal value) {
        return value == null ? "" : value.stripTrailingZeros().toPlainString();
    }

    static AlignedPoint parse(String line) {
        String[] cells = line.split(",", -1);
        if (cells.length != 6) throw new IllegalArgumentException("[COLUMNS] expected 6 aligned fields");
        var key = Fields.key(cells[0], cells[1]);
        var p = new AlignedPoint(key, cells[2].isEmpty() ? null : Fields.value(cells[2]),
                cells[3].isEmpty() ? null : Fields.value(cells[3]));
        if (!p.status().name().equals(cells[5])) {
            throw new IllegalArgumentException("[STATUS] inconsistent with values at " + key);
        }
        BigDecimal expected = p.absError();
        if (expected == null ? !cells[4].isEmpty()
                : cells[4].isEmpty() || Fields.error(cells[4]).compareTo(expected) != 0) {
            throw new IllegalArgumentException("[ABS_ERROR] inconsistent with values at " + key);
        }
        return p;
    }
}
