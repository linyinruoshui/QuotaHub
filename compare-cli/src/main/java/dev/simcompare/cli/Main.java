package dev.simcompare.cli;

import dev.simcompare.alignment.Aligner;
import dev.simcompare.input.CsvInput;
import dev.simcompare.input.Fields;
import dev.simcompare.replay.Replay;
import dev.simcompare.scoring.Scorer;
import dev.simcompare.storage.ReportStore;
import dev.simcompare.storage.SnapshotStore;

import java.io.IOException;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public final class Main {
    private static final String USAGE = """
            Usage: java -jar simcompare.jar <command> ...
              align  --ref FILE --sim FILE --out NEW_DIRECTORY
              score  --snapshot DIR --tolerance DECIMAL --out NEW_DIRECTORY
              replay --snapshot DIR --channel NAME --frame INTEGER --radius INTEGER --out NEW_FILE
            """;

    private Main() {}

    public static void main(String[] args) {
        try {
            execute(args);
        } catch (IllegalArgumentException e) {
            System.err.println("ERROR " + e.getMessage());
            System.exit(2);
        } catch (FileAlreadyExistsException e) {
            System.err.println("ERROR [OUTPUT_EXISTS] output already exists, use a new path");
            System.exit(3);
        } catch (IOException | SecurityException e) {
            System.err.println("ERROR [IO] " + e.getClass().getSimpleName() + " " + e.getMessage());
            System.exit(4);
        }
    }

    private static void execute(String[] args) throws IOException {
        if (args.length == 1 && args[0].equals("--help")) {
            System.out.print(USAGE);
            return;
        }
        if (args.length == 0) throw usage("missing command");
        var options = options(args);
        Path output = Path.of(options.get("--out"));
        switch (args[0]) {
            case "align" -> {
                var ref = CsvInput.read(Path.of(options.get("--ref")), "ref");
                var sim = CsvInput.read(Path.of(options.get("--sim")), "sim");
                var snapshot = Aligner.align(ref.channels(), sim.channels());
                SnapshotStore.save(output, snapshot, ref.sha256(), sim.sha256());
                System.out.println("ALIGN_OK aligned=" + snapshot.points().size());
            }
            case "score" -> {
                var rule = Fields.tolerance(options.get("--tolerance"));
                var source = SnapshotStore.load(Path.of(options.get("--snapshot")));
                var report = Scorer.score(source.snapshot(), rule);
                ReportStore.save(output, source, report);
                System.out.println("SCORE_OK matched=" + report.total().matched() + " over=" + report.total().over()
                        + " missing=" + report.total().missing() + " extra=" + report.total().extra());
            }
            case "replay" -> {
                var center = Fields.key(options.get("--channel"), options.get("--frame"));
                var radius = Fields.radius(options.get("--radius"));
                var source = SnapshotStore.load(Path.of(options.get("--snapshot")));
                var rows = Replay.window(source.snapshot(), center, radius);
                ReportStore.replay(output, source, rows);
                System.out.println("REPLAY_OK rows=" + rows.size());
            }
            default -> throw usage("unknown command");
        }
    }

    private static Map<String, String> options(String[] args) {
        List<String> required = switch (args[0]) {
            case "align" -> List.of("--ref", "--sim", "--out");
            case "score" -> List.of("--snapshot", "--tolerance", "--out");
            case "replay" -> List.of("--snapshot", "--channel", "--frame", "--radius", "--out");
            default -> throw usage("unknown command");
        };
        var options = new HashMap<String, String>();
        for (int i = 1; i < args.length; i += 2) {
            if (!required.contains(args[i])) throw usage("unknown option " + args[i]);
            if (i + 1 >= args.length || args[i + 1].isBlank()) throw usage("missing value for " + args[i]);
            if (options.putIfAbsent(args[i], args[i + 1]) != null) throw usage("duplicate option " + args[i]);
        }
        for (String name : required) {
            if (!options.containsKey(name)) throw usage("missing option " + name);
        }
        return options;
    }

    private static IllegalArgumentException usage(String message) {
        return new IllegalArgumentException("[ARGUMENT] " + message + "\n" + USAGE);
    }
}
