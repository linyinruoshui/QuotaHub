package dev.simcompare.storage;

import dev.simcompare.domain.AlignedPoint;
import dev.simcompare.domain.AlignmentSnapshot;
import dev.simcompare.input.StrictText;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;

import static java.nio.file.LinkOption.NOFOLLOW_LINKS;

public final class SnapshotStore {
    private static final String SCHEMA = "1";
    private static final String ALIGNMENT = "1";
    private static final String MANIFEST = "manifest.properties";
    private static final String ALIGNED = "aligned.csv";
    private static final Pattern HASH = Pattern.compile("[0-9a-f]{64}");
    private static final List<String> KEYS = List.of("schema.version", "alignment.version",
            "ref.sha256", "sim.sha256", "aligned.sha256", "reference.count", "simulation.count",
            "aligned.count", "metadata.sha256");

    private SnapshotStore() {}

    public record Verified(Path directory, AlignmentSnapshot snapshot, String refHash,
                           String simHash, String alignedHash) {}

    public static void save(Path output, AlignmentSnapshot snapshot,
                            String refHash, String simHash) throws IOException {
        requireHash("ref.sha256", refHash);
        requireHash("sim.sha256", simHash);
        Publisher.directory(output, null, stage -> {
            String hash = stage.write(ALIGNED, out -> DetailCsv.write(out, snapshot.points(), false));
            String metadata = metadata(snapshot, refHash, simHash, hash);
            stage.write(MANIFEST, out -> out.write(metadata + "metadata.sha256=" + hashText(metadata) + "\n"));
        });
    }

    public static Verified load(Path path) throws IOException {
        if (!Files.isDirectory(path)) {
            throw new IllegalArgumentException("[SNAPSHOT] snapshot directory missing");
        }
        Path dir = path.toRealPath();
        Path manifest = member(dir, MANIFEST);
        Path csv = member(dir, ALIGNED);
        var fields = new LinkedHashMap<String, String>();
        String manifestHash = StrictText.read(manifest, MANIFEST, (line, text) -> {
            int i = text.indexOf('=');
            if (i < 1 || !KEYS.contains(text.substring(0, i)) || i == text.length() - 1
                    || fields.putIfAbsent(text.substring(0, i), text.substring(i + 1)) != null) {
                throw new IllegalArgumentException("[MANIFEST] invalid or duplicate property");
            }
        });
        for (String key : KEYS) {
            if (!fields.containsKey(key)) throw new IllegalArgumentException("[MANIFEST] missing " + key);
            if (key.endsWith(".sha256")) requireHash(key, fields.get(key));
        }
        if (!SCHEMA.equals(fields.get("schema.version")) || !ALIGNMENT.equals(fields.get("alignment.version"))) {
            throw new IllegalArgumentException("[VERSION] unsupported snapshot schema or alignment version");
        }

        var rows = new ArrayList<AlignedPoint>();
        String alignedHash = StrictText.read(csv, ALIGNED, (line, text) -> {
            if (line == 1) {
                if (!DetailCsv.HEADER.equals(text)) throw new IllegalArgumentException("[HEADER] invalid aligned header");
            } else {
                rows.add(DetailCsv.parse(text));
            }
        });
        if (!alignedHash.equals(fields.get("aligned.sha256"))) {
            throw new IllegalArgumentException("[DIGEST] aligned.csv SHA-256 mismatch");
        }
        var snapshot = new AlignmentSnapshot(rows);
        checkCount(fields, "aligned.count", rows.size());
        checkCount(fields, "reference.count", snapshot.referenceCount());
        checkCount(fields, "simulation.count", snapshot.simulationCount());

        String refHash = fields.get("ref.sha256");
        String simHash = fields.get("sim.sha256");
        String body = metadata(snapshot, refHash, simHash, alignedHash);
        // The self-check detects accidental changes to provenance even when the inputs are offline.
        if (!hashText(body + "metadata.sha256=" + hashText(body) + "\n").equals(manifestHash)) {
            throw new IllegalArgumentException("[METADATA_DIGEST] manifest contents or encoding changed");
        }
        return new Verified(dir, snapshot, refHash, simHash, alignedHash);
    }

    private static Path member(Path directory, String name) {
        Path member = directory.resolve(name);
        if (!Files.isRegularFile(member, NOFOLLOW_LINKS)) {
            throw new IllegalArgumentException("[SNAPSHOT_FILE] missing or invalid " + name);
        }
        return member;
    }

    private static void checkCount(Map<String, String> fields, String key, long actual) {
        if (!Long.toString(actual).equals(fields.get(key))) {
            throw new IllegalArgumentException("[COUNT] " + key + " differs from data, actual=" + actual);
        }
    }

    private static void requireHash(String key, String hash) {
        if (!HASH.matcher(hash).matches()) {
            throw new IllegalArgumentException("[HASH_FORMAT] invalid SHA-256 for " + key);
        }
    }

    private static String metadata(AlignmentSnapshot snapshot, String ref, String sim, String aligned) {
        return "schema.version=" + SCHEMA + "\nalignment.version=" + ALIGNMENT
                + "\nref.sha256=" + ref + "\nsim.sha256=" + sim + "\naligned.sha256=" + aligned
                + "\nreference.count=" + snapshot.referenceCount()
                + "\nsimulation.count=" + snapshot.simulationCount()
                + "\naligned.count=" + snapshot.points().size() + "\n";
    }

    private static String hashText(String body) {
        return HexFormat.of().formatHex(StrictText.sha256().digest(body.getBytes(StandardCharsets.UTF_8)));
    }
}
