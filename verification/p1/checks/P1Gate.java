import java.math.BigDecimal;
import java.nio.file.*;
import java.security.MessageDigest;
import java.util.*;
import java.util.concurrent.TimeUnit;

import static java.nio.file.LinkOption.NOFOLLOW_LINKS;

/**
 * JDK 21 black-box check. Run only with the local P1 jar you built and reviewed.
 * java P1Gate.java <absolute jar> <absolute fixtures dir> <absolute NEW work dir>
 * The work directory's parent must exist. All subprocess logs remain in the work directory.
 */
public class P1Gate {
    static final String DETAIL = "channel,frame,reference,simulation,abs_error,status";
    static final String SUMMARY = "reference_count,simulation_count,matched,missing,extra,over,coverage,mae,max_error";
    static final String[] ALIGNED = {
        "A,0,10,10,0,MATCHED", "A,1,12,,,MISSING", "A,2,14,14,0,MATCHED", "A,3,16,16,0,MATCHED",
        "B,1,20,20.10,0.10,MATCHED", "B,2,30,30.11,0.11,MATCHED",
        "C,0,0,0,0,MATCHED", "C,1,1,1,0,MATCHED", "C,2,,2,,EXTRA", "D,0,100,,,MISSING"
    };
    static final String B1 = "B,1,20,20.10,0.10,OVER";
    static final String B2 = "B,2,30,30.11,0.11,OVER";

    final Path jar, work;
    P1Gate(Path jar, Path work) { this.jar = jar; this.work = work; }

    static void check(boolean condition, String message) {
        if (!condition) throw new AssertionError(message);
    }

    static void csv(Path file, String header, String... expected) throws Exception {
        check(Files.isRegularFile(file, NOFOLLOW_LINKS), "Missing file: " + file);
        var lines = Files.readAllLines(file);
        check(lines.size() == expected.length + 1, "Wrong row count: " + file + " (" + lines.size() + " lines)");
        check(header.equals(lines.getFirst()), "Wrong header: " + file);
        for (int i = 0; i < expected.length; i++) {
            String[] want = expected[i].split(",", -1), got = lines.get(i + 1).split(",", -1);
            String context = file + " line " + (i + 2) + ": expected " + expected[i] + ", got " + lines.get(i + 1);
            check(got.length == want.length, context);
            for (int j = 0; j < want.length; j++) {
                if (want[j].equals(got[j])) continue;
                boolean decimal = header.equals(SUMMARY) ? j >= 6 : j >= 2 && j <= 4;
                check(decimal && !want[j].isEmpty() && !got[j].isEmpty(), context);
                check(new BigDecimal(want[j]).compareTo(new BigDecimal(got[j])) == 0, context);
            }
        }
    }

    static Map<String,String> digestTree(Path root) throws Exception {
        check(Files.isDirectory(root, NOFOLLOW_LINKS), "Expected directory: " + root);
        Map<String,String> tree = new TreeMap<>();
        try (var entries = Files.walk(root)) {
            for (Path p : entries.toList()) {
                String key = root.relativize(p).toString();
                if (Files.isDirectory(p, NOFOLLOW_LINKS)) tree.put(key, "DIR");
                else {
                    check(Files.isRegularFile(p, NOFOLLOW_LINKS), "Not a regular file: " + p);
                    byte[] hash = MessageDigest.getInstance("SHA-256").digest(Files.readAllBytes(p));
                    tree.put(key, HexFormat.of().formatHex(hash));
                }
            }
        }
        return tree;
    }

    void run(String name, boolean expectSuccess, Object... args) throws Exception {
        String program = System.getProperty("os.name").startsWith("Windows") ? "java.exe" : "java";
        Path java = Path.of(System.getProperty("java.home"), "bin", program);
        List<String> command = new ArrayList<>(List.of(java.toString(), "-jar", jar.toString()));
        for (Object arg : args) command.add(arg.toString());
        Path log = work.resolve(name + ".log");
        Process process = new ProcessBuilder(command).directory(work.toFile()).redirectErrorStream(true)
            .redirectOutput(log.toFile()).start();
        process.getOutputStream().close();
        if (!process.waitFor(30, TimeUnit.SECONDS)) {
            process.destroyForcibly().waitFor(5, TimeUnit.SECONDS);
            throw new AssertionError(name + " timed out. See " + log);
        }
        check((process.exitValue() == 0) == expectSuccess, name + " exit=" + process.exitValue() + ". See " + log);
        System.out.println(name + " exit=" + process.exitValue());
    }

    void verify(Path fixtures) throws Exception {
        Path basic = fixtures.resolve("basic");
        Path local = Files.createDirectory(work.resolve("inputs"));
        Path ref = Files.copy(basic.resolve("ref.csv"), local.resolve("ref.csv"));
        Path sim = Files.copy(basic.resolve("sim.csv"), local.resolve("sim.csv"));
        Path snap = work.resolve("snapshot"), old = work.resolve("r010"), next = work.resolve("r009");
        Path replay = work.resolve("replay.csv");
        run("01-align", true, "align", "--ref", ref, "--sim", sim, "--out", snap);
        csv(snap.resolve("aligned.csv"), DETAIL, ALIGNED);
        var frozenSnap = digestTree(snap);

        run("02-score", true, "score", "--snapshot", snap, "--tolerance", "0.10", "--out", old);
        csv(old.resolve("summary.csv"), SUMMARY, "9,8,7,2,1,1,0.777778,0.030000,0.11");
        csv(old.resolve("issues.csv"), DETAIL, ALIGNED[1], B2, ALIGNED[8], ALIGNED[9]);
        var frozenOld = digestTree(old);

        Path moved = Files.move(local, work.resolve("moved-inputs"));
        check(Files.notExists(ref) && Files.notExists(sim), "Input paths should no longer exist");
        run("03-rescore", true, "score", "--snapshot", snap, "--tolerance", "0.09", "--out", next);
        csv(next.resolve("summary.csv"), SUMMARY, "9,8,7,2,1,2,0.777778,0.030000,0.11");
        csv(next.resolve("issues.csv"), DETAIL, ALIGNED[1], B1, B2, ALIGNED[8], ALIGNED[9]);
        var frozenNext = digestTree(next);
        run("04-replay", true, "replay", "--snapshot", snap, "--channel", "A", "--frame", "1",
            "--radius", "1", "--out", replay);
        csv(replay, DETAIL, ALIGNED[0], ALIGNED[1], ALIGNED[2]);

        ref = moved.resolve("ref.csv");
        sim = moved.resolve("sim.csv");
        run("05-report-conflict", false, "score", "--snapshot", snap, "--tolerance", "0.09", "--out", old);
        run("06-snapshot-conflict", false, "align", "--ref", sim, "--sim", ref, "--out", snap);
        run("07-replay-conflict", false, "replay", "--snapshot", snap, "--channel", "B", "--frame", "1",
            "--radius", "1", "--out", replay);
        csv(replay, DETAIL, ALIGNED[0], ALIGNED[1], ALIGNED[2]);
        Path dup = moved.resolve("duplicate.csv");
        Files.writeString(dup, Files.readString(ref).stripTrailing() + "\nA,1,999\n");
        run("08-duplicate-key", false, "align", "--ref", dup, "--sim", sim, "--out", work.resolve("bad-align"));
        run("09-negative-tolerance", false, "score", "--snapshot", snap, "--tolerance", "-0.01",
            "--out", work.resolve("bad-score"));
        check(frozenSnap.equals(digestTree(snap)), "Snapshot mutated");
        check(frozenOld.equals(digestTree(old)), "Original report mutated");
        check(frozenNext.equals(digestTree(next)), "New report mutated");
        System.out.println("P1_GATE_PASS basic fixture only. Logs: " + work);
    }

    public static void main(String[] args) throws Exception {
        if (args.length != 3 || Arrays.stream(args).anyMatch(a -> !Path.of(a).isAbsolute()))
            throw new IllegalArgumentException("java P1Gate.java <absolute jar> <absolute fixtures> <absolute NEW workDir>");
        Path jar = Path.of(args[0]).toRealPath(), fixtures = Path.of(args[1]).toRealPath();
        check(Files.isRegularFile(jar), "Missing jar");
        check(Files.isRegularFile(fixtures.resolve("basic/ref.csv"))
           && Files.isRegularFile(fixtures.resolve("basic/sim.csv")), "Missing basic fixtures");
        Path requested = Path.of(args[2]).normalize();
        check(requested.getParent() != null, "Cannot use a filesystem root");
        Path work = requested.getParent().toRealPath().resolve(requested.getFileName());
        check(!work.startsWith(fixtures), "Choose a workDir outside fixtures");
        new P1Gate(jar, Files.createDirectory(work)).verify(fixtures);
    }
}
