import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;
import static java.nio.file.StandardOpenOption.APPEND;
import static java.nio.file.StandardOpenOption.CREATE_NEW;

/** Process-level regression comparisons. This source is never compiled into a product JAR. */
public class Compatibility {
    private static final String FROZEN = "5c8b17c1c52fde069a6d6b27ce7704bf3a31f31b14e6705782e1df85e2eb5ac6";
    private final Path p1, cli, kit, root, runs, comparisons;
    private int calls;

    public static void main(String[] args) throws Exception {
        if (args.length != 5 && args.length != 7) {
            throw new IllegalArgumentException("cli|service P1_JAR CLI_JAR KIT NEW_DIR [SERVICE_JAR GATE_DIR]");
        }
        var c = new Compatibility(args);
        if ("cli".equals(args[0])) c.matrix();
        else if ("service".equals(args[0])) c.batch(Path.of(args[5]).toRealPath(), Path.of(args[6]).toRealPath());
        else throw new IllegalArgumentException("unknown operation");
        System.out.println("DIFFERENTIAL_PASS mode=" + args[0] + " calls=" + c.calls);
    }

    Compatibility(String[] args) throws Exception {
        p1 = Path.of(args[1]).toRealPath();
        cli = Path.of(args[2]).toRealPath();
        kit = Path.of(args[3]).toRealPath();
        require(hash(p1).equals(FROZEN) && !hash(cli).equals(FROZEN), "Expected frozen and newly built JARs");
        root = Files.createDirectory(Path.of(args[4]).toAbsolutePath());
        runs = Files.createDirectory(root.resolve("calls"));
        comparisons = root.resolve("file-diff.csv");
        Files.writeString(comparisons, "group,file,expected_sha256,actual_sha256,result\n", CREATE_NEW);
        Files.writeString(root.resolve("processes.csv"), "call,jar,operation,exit,diagnostic\n", CREATE_NEW);
    }

    private static void require(boolean valid, String why) {
        if (!valid) throw new AssertionError(why);
    }

    private static String hash(Path file) throws Exception {
        return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(Files.readAllBytes(file)));
    }

    private static Map<String,String> tree(Path dir) throws Exception {
        var m = new TreeMap<String,String>();
        try (var paths = Files.walk(dir)) {
            for (var p : paths.toList()) {
                require(!Files.isSymbolicLink(p), "unexpected link");
                if (Files.isRegularFile(p)) m.put(dir.relativize(p).toString().replace('\\','/'),hash(p));
            }
        }
        return m;
    }

    private void compare(String group, Map<String,String> expected, Map<String,String> actual) throws IOException {
        var keys = new java.util.TreeSet<>(expected.keySet());
        keys.addAll(actual.keySet());
        int bad = 0;
        var table = new StringBuilder();
        for (var key : keys) {
            boolean same = java.util.Objects.equals(expected.get(key), actual.get(key));
            if (!same) bad++;
            table.append(group).append(',').append(key).append(',').append(expected.get(key)).append(',')
                    .append(actual.get(key)).append(',').append(same ? "MATCH" : "DIFFERENT").append('\n');
        }
        Files.writeString(comparisons, table, APPEND);
        require(bad == 0, "file differences " + group + " = " + bad);
    }

    private String run(Path jar, int expected, Object... args) throws Exception {
        var log = runs.resolve((++calls) + ".log");
        var javaExe = Path.of(System.getProperty("java.home"), "bin",
                System.getProperty("os.name").contains("Windows") ? "java.exe" : "java");
        var command = new ArrayList<>(List.of(javaExe.toString(), "-XX:-UsePerfData", "-Dfile.encoding=UTF-8",
                "-Dstdout.encoding=UTF-8", "-Dstderr.encoding=UTF-8", "-Djava.io.tmpdir=" + root, "-jar", jar.toString()));
        for (Object v : args) command.add(v.toString());
        var process = new ProcessBuilder(command).directory(root.toFile()).redirectErrorStream(true)
                .redirectOutput(log.toFile()).start();
        process.getOutputStream().close();
        if (!process.waitFor(90, TimeUnit.SECONDS)) {
            process.destroyForcibly().waitFor();
            throw new AssertionError("process timeout " + log);
        }
        String text = Files.readString(log);
        var tag = Pattern.compile("\\[([A-Z_0-9]+)]").matcher(text);
        String category = tag.find() ? tag.group(1) : "";
        String label = jar.equals(p1) ? "frozen" : jar.equals(cli) ? "cli" : "boot";
        Files.writeString(root.resolve("processes.csv"), calls + "," + label + ","
                + (label.equals("boot") ? "batch" : args[0]) + "," + process.exitValue() + "," + category + "\n", APPEND);
        require(process.exitValue() == expected, "exit expected " + expected + " got " + process.exitValue() + " " + log);
        if (expected != 0 && !label.equals("boot")) require(!category.isBlank(), "No diagnostic " + log);
        return category;
    }

    private String serial(Path jar, Path data, String tolerance, String code, Path out) throws Exception {
        Files.createDirectories(out);
        Path snap = out.resolve("snap");
        boolean alignError = code.equals("ALIGN_ERROR"), scoreError = code.equals("SCORE_ERROR");
        String category = run(jar, alignError ? 2 : 0, "align", "--ref", data.resolve("ref.csv"), "--sim",
                data.resolve("sim.csv"), "--out", snap);
        if (alignError) {
            require(Files.notExists(snap), "bad alignment published");
            return category;
        }
        category = run(jar, scoreError ? 2 : 0, "score", "--snapshot", snap, "--tolerance", tolerance,
                "--out", out.resolve("report"));
        if (scoreError) require(Files.notExists(out.resolve("report")), "bad report published");
        return category;
    }

    void matrix() throws Exception {
        var statuses = new TreeMap<String,String>();
        for (var row : Files.readAllLines(kit.resolve("checks/expected-status.csv")).subList(1,19)) {
            var cells = row.split(",");
            statuses.put(cells[0]+"/"+cells[1],cells[3]);
        }
        var summary = new StringBuilder("case_id,phase,baseline_tag,cli_tag,files,result\n");
        int count = 0;
        for (String row : Files.readAllLines(kit.resolve("cases/mixed.csv"))) {
            String[] v = row.split(",");
            if (!v[0].equals("fixed")) continue;
            String id = v[1], code = statuses.get(v[0]+"/"+id);
            Path data = kit.resolve("cases").resolve(v[2]).getParent();
            Path expected = root.resolve("original").resolve(id), actual = root.resolve("migrated").resolve(id);
            String oldTag = serial(p1, data, v[4], code, expected);
            String newTag = serial(cli, data, v[4], code, actual);
            require(oldTag.equals(newTag), "diagnostic mismatch " + id);
            var files = tree(expected);
            compare(id, files, tree(actual));
            summary.append(id + "," + code + "," + oldTag + "," + newTag + "," + files.size() + ",PASS\n");
            count++;
        }
        require(count == 14, "incomplete P1 matrix");
        Files.writeString(root.resolve("cli-matrix.csv"), summary, CREATE_NEW);
        System.out.println("MIGRATED_CLI_PASS cases=" + count + " exit codes, categories and all bytes");
    }

    void batch(Path service, Path gate) throws Exception {
        for (String plan : List.of("positive","mixed")) {
            var expected = new TreeMap<String,String>();
            var ids = new java.util.HashSet<String>();
            Files.readAllLines(kit.resolve("cases/" + plan + ".csv")).stream().skip(1).forEach(s -> {
                var v = s.split(","); ids.add(v[0] + "/" + v[1]);
            });
            for (String row : Files.readAllLines(kit.resolve("checks/expected-files.csv")).stream().skip(1).toList()) {
                var v = row.split(",");
                if (ids.contains(v[0]+"/"+v[1])) expected.put(v[0]+"/"+v[1]+"/"+v[2],v[3]);
            }
            compare(plan, expected, tree(gate.resolve(plan + " result/results")));
        }
        Path fixed = gate.resolve("mixed result/results/fixed");
        for (String rel : List.of("snap/aligned.csv","report/issues.csv","report/channels.csv","report/summary.csv")) {
            require(Files.mismatch(fixed.resolve("basic/"+rel),fixed.resolve("permuted/"+rel)) == -1,
                    "permutation changed " + rel);
        }
        Path raw = Files.createDirectory(root.resolve("raw"));
        for (String name : List.of("ref.csv","sim.csv")) {
            Files.copy(kit.resolve("cases/data/basic").resolve(name), raw.resolve(name));
        }
        String header = "batch_id,experiment_id,ref,sim,tolerance\n";
        Path plan = Files.writeString(root.resolve("one.csv"), header + "sample,offline,raw/ref.csv,raw/sim.csv,0.10\n");
        Path work = root.resolve("new boot");
        run(service, 0, "--plan="+plan, "--out="+work, "--shard-keys=1");
        Path result = work.resolve("results/sample/offline");
        Path snap = result.resolve("snap");
        var before = tree(result);
        require(before.size() == 6, "expected snap and report");
        Files.move(raw, root.resolve("relocated"));
        require(Files.notExists(raw), "original paths still present");
        Path revised = result.resolve("report009"), replay = result.resolve("replay.csv");
        run(cli, 0,"score","--snapshot",snap,"--tolerance","0.09","--out",revised);
        run(cli, 0,"replay","--snapshot",snap,"--channel","A","--frame","1","--radius","1","--out",replay);
        for (var v : before.entrySet()) require(hash(result.resolve(v.getKey())).equals(v.getValue()),"old file changed");
        var reference = root.resolve("serial");
        Path moved = root.resolve("relocated");
        serial(p1, moved, "0.10", "OK", reference);
        run(p1,0,"score","--snapshot",reference.resolve("snap"),"--tolerance","0.09","--out",reference.resolve("report009"));
        run(p1,0,"replay","--snapshot",reference.resolve("snap"),"--channel","A","--frame","1","--radius","1",
                "--out",reference.resolve("replay.csv"));
        require(tree(result).size()==11 && Files.notExists(raw), "incomplete offline demonstration");
        compare("offline",tree(reference),tree(result));
        var beforeOver=over(result.resolve("report/issues.csv"));
        var afterOver=over(revised.resolve("issues.csv"));
        require(beforeOver.equals(List.of("B/2")), "unexpected issues at 0.10");
        require(afterOver.equals(List.of("B/1","B/2")), "unexpected issues at 0.09");
        var keys=Files.readAllLines(replay).stream().skip(1).map(s->s.split(","))
                .map(c->c[0]+"/"+c[1]).toList();
        require(keys.equals(List.of("A/0","A/1","A/2")), "cross-shard replay");
        Files.writeString(root.resolve("offline.txt"),"frozen_files=6 unchanged=true originals_moved=true\n"
                +"0.10 OVER="+beforeOver+"\n0.09 OVER="+afterOver+"\nreplay="+keys+"\n",CREATE_NEW);
        System.out.println("T03_PASS frozen_files=6 offline=11 permutation_csv=4");
        seeded(service, header);
    }

    private static List<String> over(Path file) throws IOException {
        return Files.readAllLines(file).stream().skip(1).map(line->line.split(",",-1))
                .filter(c->c[5].equals("OVER")).map(c->c[0]+"/"+c[1]).toList();
    }

    private void seeded(Path service, String header) throws Exception {
        long seed = 20261226L;
        var rnd = new Random(seed);
        var dir = Files.createDirectory(root.resolve("seed"));
        StringBuilder plan = new StringBuilder(header);
        for (int i=0; i<3; i++) {
            var sample = Files.createDirectory(dir.resolve("pair"+i));
            var a = new ArrayList<String>();
            var b = new ArrayList<String>();
            for (String channel : List.of("Z", "a", "t-1", "_9")) {
                for (int n=0; n<35; n++) {
                    long frame = n == 34 ? 999_999_999_999_999_999L : n * 271L;
                    int use = rnd.nextInt(1,4);
                    String key = channel + "," + frame + ",";
                    long number = rnd.nextLong(-5000,5001);
                    if ((use&1)!=0) a.add(key + number + ".130000000000001");
                    if ((use&2)!=0) b.add(key + (number+rnd.nextInt(-2,3)) + ".04");
                }
            }
            Collections.shuffle(a,rnd); Collections.shuffle(b,rnd);
            Files.writeString(sample.resolve("ref.csv"),"channel,frame,value\r\n"+String.join("\r\n",a)+"\r\n");
            Files.writeString(sample.resolve("sim.csv"),"channel,frame,value\n"+String.join("\n",b));
            plan.append("r"+i+",same,pair"+i+"/ref.csv,pair"+i+"/sim.csv,0.09\n");
            serial(p1,sample,"0.09","OK",dir.resolve("expected/r"+i+"/same"));
        }
        Path batch = Files.writeString(dir.resolve("plan.csv"),plan);
        var expected = tree(dir.resolve("expected"));
        require(expected.size()==18,"random baseline file set");
        for (int k : List.of(1,3,1000)) {
            Path out = dir.resolve("k"+k);
            run(service,0,"--plan="+batch,"--out="+out,"--shard-keys="+k);
            compare("seed-"+seed+"-k"+k,expected,tree(out.resolve("results")));
            System.out.println("T04_DIFFERENTIAL_PASS seed="+seed+" K="+k+" files="+expected.size());
        }
    }
}
