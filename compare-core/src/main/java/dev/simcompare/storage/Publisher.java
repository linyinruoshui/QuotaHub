package dev.simcompare.storage;

import dev.simcompare.input.StrictText;

import java.io.BufferedWriter;
import java.io.IOException;
import java.io.OutputStreamWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.DigestOutputStream;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;

import static java.nio.file.LinkOption.NOFOLLOW_LINKS;
import static java.nio.file.StandardOpenOption.CREATE_NEW;
import static java.nio.file.StandardOpenOption.WRITE;

/** Only invoked after all domain validation. A completed manifest is the directory commit marker. */
final class Publisher {
    private Publisher() {}

    @FunctionalInterface
    interface TextWriter {
        void write(BufferedWriter out) throws IOException;
    }

    @FunctionalInterface
    interface DirectoryWriter {
        void write(Stage stage) throws IOException;
    }

    static final class Stage implements AutoCloseable {
        private final Path staging;
        private final List<Path> owned = new ArrayList<>();

        Stage(Path parent) throws IOException {
            staging = Files.createTempDirectory(parent, ".simcompare-");
        }

        String write(String name, TextWriter writer) throws IOException {
            Path path = staging.resolve(name);
            var digest = StrictText.sha256();
            try (var bytes = Files.newOutputStream(path, CREATE_NEW, WRITE);
                 var stream = new DigestOutputStream(bytes, digest);
                 var out = new BufferedWriter(new OutputStreamWriter(stream, StandardCharsets.UTF_8))) {
                owned.add(path);
                writer.write(out);
            }
            return HexFormat.of().formatHex(digest.digest());
        }

        void commit(Path target) throws IOException {
            // An exclusive mkdir cannot replace another writer's empty directory.
            Files.createDirectory(target);
            var published = new ArrayList<Path>();
            try {
                // Called in insertion order: all data first, the completed properties file last.
                for (var path : owned) {
                    Path dest = target.resolve(path.getFileName());
                    Files.move(path, dest);
                    published.add(dest);
                }
                owned.clear();
            } catch (IOException | RuntimeException failure) {
                for (Path path : published.reversed()) discard(path, failure);
                discard(target, failure);
                throw failure;
            }
        }

        @Override
        public void close() throws IOException {
            for (Path path : owned) Files.deleteIfExists(path);
            Files.delete(staging);
        }

        private static void discard(Path path, Exception failure) {
            try {
                Files.deleteIfExists(path);
            } catch (IOException cleanup) {
                failure.addSuppressed(cleanup);
            }
        }
    }

    static void directory(Path output, Path snapshot, DirectoryWriter writer) throws IOException {
        Path target = destination(output, snapshot);
        try (var stage = new Stage(target.getParent())) {
            writer.write(stage);
            stage.commit(target);
        }
    }

    static void file(Path output, Path snapshot, TextWriter writer) throws IOException {
        Path target = destination(output, snapshot);
        Path temp = Files.createTempFile(target.getParent(), ".simcompare-", ".tmp");
        try {
            try (var out = Files.newBufferedWriter(temp, StandardCharsets.UTF_8)) {
                writer.write(out);
            }
            // Link only this newly created, closed temporary file. This is an exclusive
            // single-file publish on NTFS/POSIX, including when another writer wins the race.
            Files.createLink(target, temp);
        } catch (UnsupportedOperationException e) {
            throw new IOException("[OUTPUT_FILESYSTEM] exclusive file publication unsupported", e);
        } finally {
            Files.deleteIfExists(temp);
        }
    }

    private static Path destination(Path output, Path snapshot) throws IOException {
        Path absolute = output.toAbsolutePath();
        Path name = absolute.getFileName();
        if (name == null || name.toString().isBlank() || name.toString().equals(".")
                || name.toString().equals("..") || Files.exists(absolute, NOFOLLOW_LINKS)) {
            throw new FileAlreadyExistsException(output.toString());
        }
        // Resolve actual ancestors before any write, so a symbolic alias cannot enter the snapshot.
        Path parent = absolute.getParent();
        Path ancestor = parent;
        while (ancestor != null && Files.notExists(ancestor, NOFOLLOW_LINKS)) {
            if (ancestor.endsWith("..") || ancestor.endsWith(".")) {
                throw new IllegalArgumentException("[OUTPUT_PARENT] unresolved relative parent");
            }
            ancestor = ancestor.getParent();
        }
        if (ancestor == null || !Files.isDirectory(ancestor)) {
            throw new IllegalArgumentException("[OUTPUT_PARENT] expected an accessible parent directory");
        }
        protect(ancestor.toRealPath(), snapshot);
        if (!parent.equals(ancestor)) Files.createDirectories(parent);
        Path realParent = parent.toRealPath();
        protect(realParent, snapshot);
        Path target = realParent.resolve(name);
        if (Files.exists(target, NOFOLLOW_LINKS)) throw new FileAlreadyExistsException(target.toString());
        return target;
    }

    private static void protect(Path parent, Path snapshot) throws IOException {
        if (snapshot != null && parent.startsWith(snapshot.toRealPath())) {
            throw new IllegalArgumentException("[OUTPUT_SNAPSHOT] output cannot be inside a snapshot");
        }
        for (Path p = parent; p != null; p = p.getParent()) {
            if (Files.exists(p.resolve("manifest.properties"), NOFOLLOW_LINKS)
                    && Files.exists(p.resolve("aligned.csv"), NOFOLLOW_LINKS)) {
                throw new IllegalArgumentException("[OUTPUT_SNAPSHOT] output cannot be inside a snapshot");
            }
            if (Files.exists(p.resolve("report.properties"), NOFOLLOW_LINKS)
                    && Files.exists(p.resolve("summary.csv"), NOFOLLOW_LINKS)) {
                throw new IllegalArgumentException("[OUTPUT_REPORT] output cannot be inside a report");
            }
        }
    }
}
