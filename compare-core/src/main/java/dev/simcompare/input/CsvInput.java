package dev.simcompare.input;

import dev.simcompare.domain.PointKey;

import java.io.IOException;
import java.math.BigDecimal;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;

public final class CsvInput {
    private static final String HEADER = "channel,frame,value";

    private CsvInput() {}

    public record Series(Map<String, Map<Long, BigDecimal>> channels, String sha256) {
        public Series {
            var immutable = new HashMap<String, Map<Long, BigDecimal>>();
            channels.forEach((name, frames) -> immutable.put(name, Map.copyOf(frames)));
            channels = Map.copyOf(immutable);
        }
    }

    public static Series read(Path file, String side) throws IOException {
        var rows = new HashMap<String, Map<Long, BigDecimal>>();
        var firstLines = new HashMap<PointKey, Long>();
        String hash = StrictText.read(file, side, (line, text) -> {
            if (line == 1) {
                if (!HEADER.equals(text)) throw new IllegalArgumentException("[HEADER] expected " + HEADER);
                return;
            }
            String[] parts = text.split(",", -1);
            if (parts.length != 3) throw new IllegalArgumentException("[COLUMNS] expected 3 fields");
            PointKey key = Fields.key(parts[0], parts[1]);
            Long previous = firstLines.putIfAbsent(key, line);
            if (previous != null) {
                throw new IllegalArgumentException("[DUPLICATE] " + side + " key=" + key
                        + " first line=" + previous + " duplicate line=" + line);
            }
            BigDecimal value = Fields.value(parts[2]);
            rows.computeIfAbsent(key.channel(), name -> new HashMap<>()).put(key.frame(), value);
        });
        return new Series(rows, hash);
    }
}
