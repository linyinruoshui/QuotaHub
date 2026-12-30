package dev.simcompare.service;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.*;
import java.util.regex.Pattern;

import static java.nio.file.LinkOption.NOFOLLOW_LINKS;

/** The plan contains metadata and file sizes only. CSV content is opened by admitted READ tasks. */
public final class BatchPlan {
    private static final String HEADER = "batch_id,experiment_id,ref,sim,tolerance";
    private static final Pattern ID = Pattern.compile("[a-zA-Z0-9_-]{1,64}");
    private static final Pattern DEVICE = Pattern.compile("(?i)CON|PRN|AUX|NUL|COM[0-9]|LPT[0-9]");
    private BatchPlan() {}

    public record Key(String batch, String experiment) {
        public Key { checkId(batch); checkId(experiment); }
        @Override public String toString() { return batch + "/" + experiment; }
    }

    public record Job(Key key, Path reference, Path simulation, String tolerance, long bytes) {
        public Job {
            Objects.requireNonNull(key);
            Objects.requireNonNull(reference);
            Objects.requireNonNull(simulation);
            Objects.requireNonNull(tolerance);
            if (bytes < 0) throw new IllegalArgumentException("Invalid estimate");
        }
    }

    static final class Ids {
        private final Set<String> keys = new HashSet<>();
        private final Map<String,String> batches = new HashMap<>();

        void reserve(List<Job> jobs, int limit) {
            if (jobs.isEmpty() || jobs.size() > limit-keys.size()) throw invalid("empty or oversized plan");
            var next = new HashSet<String>();
            var names = new HashMap<String,String>();
            for (Job job : jobs) {
                String batch = job.key.batch;
                String base = batch.toLowerCase(Locale.ROOT);
                String id = job.key.toString().toLowerCase(Locale.ROOT);
                if (keys.contains(id) || !next.add(id)) throw invalid("duplicate or colliding experiment " + job.key);
                String first = names.computeIfAbsent(base,k -> batches.getOrDefault(k,batch));
                if (!batch.equals(first)) throw invalid("colliding batch " + batch);
            }
            keys.addAll(next);
            batches.putAll(names);
        }
    }

    public static List<Job> read(Path file, int limit) throws IOException {
        if (Files.isSymbolicLink(file) || !Files.isRegularFile(file, NOFOLLOW_LINKS)) throw invalid("expected a regular plan file");
        Path plan = file.toRealPath();
        Path base = plan.getParent();
        var jobs = new ArrayList<Job>();
        try (var reader = new BufferedReader(new InputStreamReader(Files.newInputStream(plan),
                StandardCharsets.UTF_8.newDecoder()))) {
            if (!HEADER.equals(line(reader))) throw invalid("invalid header or BOM");
            for (String row; (row = line(reader)) != null;) {
                if (jobs.size() >= limit) throw invalid("row budget exceeded");
                String[] v = row.split(",",-1);
                if (v.length != 5 || row.indexOf('"') >= 0 || row.indexOf('\uFEFF') >= 0 || row.indexOf('\0') >= 0) {
                    throw invalid("malformed row " + (jobs.size()+2));
                }
                Key key = new Key(v[0],v[1]);
                Path a = input(base,v[2]), b = input(base,v[3]);
                long size;
                try { size = Math.addExact(Files.size(a),Files.size(b)); }
                catch (ArithmeticException e) { throw invalid("size overflow"); }
                jobs.add(new Job(key,a,b,v[4],size));
            }
        } catch (CharacterCodingException malformed) { throw invalid("invalid UTF-8"); }
        new Ids().reserve(jobs,limit);
        return List.copyOf(jobs);
    }

    private static String line(BufferedReader reader) throws IOException {
        StringBuilder s = new StringBuilder();
        for (int c; (c=reader.read())!=-1;) {
            if (c=='\n') return s.toString();
            if (c=='\r') {
                if (reader.read()!='\n') throw invalid("bare CR");
                return s.toString();
            }
            if (s.length()>=4096) throw invalid("row too long");
            s.append((char)c);
        }
        return s.isEmpty() ? null : s.toString();
    }

    private static void checkId(String id) {
        if (id==null || !ID.matcher(id).matches() || DEVICE.matcher(id).matches()) throw invalid("unsafe ID " + id);
    }

    private static Path input(Path base, String raw) throws IOException {
        String name = raw.replace('\\','/');
        if (name.isBlank() || !name.equals(name.strip()) || name.startsWith("/") || name.contains(":")) {
            throw invalid("unsafe input reference");
        }
        Path path = base;
        for (String part : name.split("/",-1)) {
            if (part.equals("..") || part.isEmpty() || part.endsWith(" ") || (part.endsWith(".")&&!part.equals("."))) {
                throw invalid("unsafe input component");
            }
            if (part.equals(".")) continue;
            path = path.resolve(part);
            if (!Files.exists(path,NOFOLLOW_LINKS) || linked(path)) throw invalid("missing input or link");
            Path real = path.toRealPath();
            if (!real.startsWith(base) || !real.equals(path)) throw invalid("path escapes plan directory or is a link");
        }
        if (!Files.isRegularFile(path,NOFOLLOW_LINKS)) throw invalid("expected a regular input file");
        return path;
    }

    private static boolean linked(Path path) throws IOException {
        var attrs=Files.readAttributes(path,BasicFileAttributes.class,NOFOLLOW_LINKS);
        return attrs.isSymbolicLink() || attrs.isOther();
    }

    /** Recheck the already resolved input at READ in case it changed while waiting for admission. */
    static long currentSize(Path input) throws IOException {
        if (!Files.isRegularFile(input,NOFOLLOW_LINKS) || !input.toRealPath().equals(input)) {
            throw invalid("input was replaced or redirected");
        }
        for (Path part=input;part!=null;part=part.getParent()) {
            if (linked(part)) throw invalid("linked input component");
        }
        return Files.size(input);
    }

    public static Path createOutput(Path requested) throws IOException {
        Path path = requested.toAbsolutePath();
        if (Files.exists(path,NOFOLLOW_LINKS) || path.getFileName()==null) throw new FileAlreadyExistsException(path.toString());
        Path parent = path.getParent();
        for (Path p=parent; p!=null; p=p.getParent()) {
            if (Files.exists(p,NOFOLLOW_LINKS) && linked(p)) throw invalid("linked output parent");
            if (Files.exists(p,NOFOLLOW_LINKS)) {
                if (!p.toRealPath().equals(p.normalize())) throw invalid("redirected output parent");
                if (Files.exists(p.resolve("manifest.properties")) || Files.exists(p.resolve("report.properties"))) {
                    throw invalid("output inside existing snapshot or report");
                }
            }
        }
        Files.createDirectories(parent);
        return Files.createDirectory(path).toRealPath();
    }

    private static IllegalArgumentException invalid(String reason) {
        return new IllegalArgumentException("[PLAN] " + reason);
    }
}
