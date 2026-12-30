package dev.simcompare.service;

import dev.simcompare.domain.AlignmentSnapshot;
import dev.simcompare.domain.Report;
import dev.simcompare.domain.PointKey;
import dev.simcompare.input.CsvInput;
import dev.simcompare.persistence.Model.*;
import dev.simcompare.replay.Replay;
import dev.simcompare.storage.ReportStore;
import dev.simcompare.storage.SnapshotStore;

import java.io.IOException;
import java.math.BigInteger;
import java.nio.file.*;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.*;
import java.util.concurrent.Semaphore;

import static dev.simcompare.persistence.Model.*;
import static java.nio.file.LinkOption.NOFOLLOW_LINKS;
import static java.nio.file.StandardOpenOption.CREATE_NEW;
import static java.nio.file.StandardOpenOption.WRITE;

/**
 * A key is internal, scoped to this dedicated store. A candidate is never looked up by name
 * from HTTP. Database authorization supplies the only pointer accepted by public reads.
 */
final class ObjectStore {
    static final int INPUT_LIMIT=1<<20, SNAP_LIMIT=4<<20, PART_LIMIT=12<<20, REPORT_LIMIT=12<<20;
    static final List<String> SNAP=List.of("aligned.csv","manifest.properties");
    static final List<String> REPORT=List.of("channels.csv","issues.csv","report.properties","summary.csv");
    private final Path root;
    private final Semaphore downloads=new Semaphore(4);
    static final class Corrupt extends IOException {
        Corrupt(String kind) { super(kind); }
        Corrupt(String kind,Throwable failure) { super(kind,failure); }
    }
    record Artifact(String key,String digest,long size) {}
    record WrittenSnapshot(Artifact artifact,SnapshotStore.Verified value) {}
    record Namespace(String job,long epoch,String ticket) {}

    ObjectStore(Path storage,String database) throws IOException {
        root=storage.toAbsolutePath().normalize();
        if (!root.isAbsolute() || root.getNameCount()<2 || !storage.isAbsolute())
            throw new IOException("Dedicated absolute directory required");
        for (Path p=root.getRoot();p!=null && !p.equals(root);) {
            p=p.resolve(root.getName(p.getNameCount()));
            checkDirectory(p);
        }
        if (!new String(read(root.resolve(".scope"),128),java.nio.charset.StandardCharsets.US_ASCII)
                .strip().equals(database)) throw new IOException("Store/database scope mismatch");
        dir(root,"in"); dir(root,"obj"); dir(root,"tmp");
    }

    private static void checkDirectory(Path path) throws IOException {
        var attr=Files.readAttributes(path,BasicFileAttributes.class,NOFOLLOW_LINKS);
        if (!attr.isDirectory() || attr.isSymbolicLink() || attr.isOther()
                || !path.toRealPath().equals(path.toRealPath(NOFOLLOW_LINKS)))
            throw new Corrupt("UNSAFE_DIRECTORY");
    }

    private static Path dir(Path parent,String component) throws IOException {
        if (!component.matches("[A-Za-z0-9_-]{1,96}")) throw new Corrupt("INVALID_KEY");
        Path child=parent.resolve(component);
        try { Files.createDirectory(child); }
        catch (FileAlreadyExistsException exists) { checkDirectory(child); }
        return child;
    }

    private Path resolve(String key) throws IOException {
        if (key==null || !key.matches("(in|obj)/[A-Za-z0-9_.\\-/]{1,235}")) throw new Corrupt("INVALID_KEY");
        Path path=root;
        for (var component:key.split("/",-1)) {
            if (component.isBlank() || component.startsWith(".") || component.endsWith("."))
                throw new Corrupt("INVALID_KEY");
            checkDirectory(path);
            path=path.resolve(component);
        }
        if (!path.normalize().startsWith(root)) throw new Corrupt("INVALID_KEY");
        return path;
    }

    private String key(Path p) { return root.relativize(p).toString().replace('\\','/'); }

    private static byte[] read(Path path,int cap) throws IOException {
        var attr=Files.readAttributes(path,BasicFileAttributes.class,NOFOLLOW_LINKS);
        if (!attr.isRegularFile() || attr.isOther() || attr.isSymbolicLink() || attr.size()>cap)
            throw new Corrupt("UNSAFE_OBJECT");
        try (var in=Files.newInputStream(path,NOFOLLOW_LINKS)) {
            var bytes=in.readNBytes(cap+1);
            if (bytes.length!=attr.size() || bytes.length>cap) throw new Corrupt("SIZE_MISMATCH");
            return bytes;
        }
    }

    FileRef upload(byte[] bytes) throws IOException {
        String file=id("f");
        if (bytes.length>INPUT_LIMIT) throw tooLarge();
        Path path=dir(root,"in").resolve(file+".csv");
        Files.write(path,bytes,CREATE_NEW,WRITE);
        if (!Arrays.equals(bytes,read(path,INPUT_LIMIT))) throw new Corrupt("INPUT_WRITE");
        return new FileRef(file,key(path),sha(bytes),bytes.length);
    }

    CsvInput.Series input(FileRef file,String role) throws IOException {
        Path path=resolve(file.key());
        try {
            byte[] bytes=read(path,INPUT_LIMIT);
            if (bytes.length!=file.bytes() || !sha(bytes).equals(file.sha())) throw new Corrupt("INPUT_INTEGRITY");
            int lines=0;
            for (byte b:bytes) if (b=='\n' && ++lines>60002) throw new IllegalArgumentException("Record limit");
            var value=CsvInput.read(path,role);
            if (!value.sha256().equals(file.sha())) throw new Corrupt("INPUT_INTEGRITY");
            return value;
        } catch (NoSuchFileException missing) { throw new Corrupt("INPUT_INTEGRITY",missing); }
    }

    private Path candidate(Namespace ns) throws IOException {
        Path job=dir(dir(root,"obj"),ns.job());
        Path epoch=dir(job,"e"+ns.epoch());
        Path ticket=dir(epoch,ns.ticket());
        return Files.createDirectory(ticket.resolve(id("c")));
    }

    Artifact writePart(Namespace ns,byte[] bytes) throws IOException {
        if (bytes.length>PART_LIMIT) throw new Corrupt("PART_LIMIT");
        var target=candidate(ns).resolve("part.bin");
        Files.write(target,bytes,CREATE_NEW,WRITE);
        if (!Arrays.equals(bytes,read(target,PART_LIMIT))) throw new Corrupt("PART_WRITE");
        return new Artifact(key(target),sha(bytes),bytes.length);
    }

    byte[] part(String key,String digest) throws IOException {
        try {
            var bytes=read(resolve(key),PART_LIMIT);
            if (!sha(bytes).equals(digest)) throw new Corrupt("PART_INTEGRITY");
            return bytes;
        } catch (NoSuchFileException missing) { throw new Corrupt("PART_INTEGRITY",missing); }
    }

    private record Content(Artifact artifact,byte[] wanted) {}
    private Content inspect(Path folder,List<String> names,String requested,int max) throws IOException {
        checkDirectory(folder);
        try (var stream=Files.list(folder)) {
            if (!stream.limit(names.size()+1L).map(p->p.getFileName().toString()).sorted().toList().equals(names))
                throw new Corrupt("MEMBER_SET");
        }
        var hash=new Hash();
        long size=0;
        byte[] result=null;
        for (var name:names) {
            byte[] bytes=read(folder.resolve(name),Math.toIntExact(max-size));
            hash.field(name).field(sha(bytes));
            size=Math.addExact(size,bytes.length);
            if (name.equals(requested)) result=bytes;
        }
        return new Content(new Artifact(key(folder),hash.hex(),size),result);
    }

    WrittenSnapshot snapshot(Namespace ns,AlignmentSnapshot snapshot,String ref,String sim) throws IOException {
        Path path=candidate(ns).resolve("snap");
        SnapshotStore.save(path,snapshot,ref,sim);
        Artifact artifact=inspect(path,SNAP,null,SNAP_LIMIT).artifact();
        return new WrittenSnapshot(artifact,SnapshotStore.load(path));
    }

    Artifact report(Namespace ns,SnapshotStore.Verified snapshot,Report report) throws IOException {
        Path path=candidate(ns).resolve("report");
        ReportStore.save(path,snapshot,report);
        Artifact artifact=inspect(path,REPORT,null,REPORT_LIMIT).artifact();
        var props=new Properties();
        try (var reader=Files.newBufferedReader(path.resolve("report.properties"))) { props.load(reader); }
        if (!snapshot.alignedHash().equals(props.getProperty("aligned.sha256"))
                || !report.rule().tolerance().toPlainString().equals(props.getProperty("tolerance")))
            throw new Corrupt("REPORT_SOURCE");
        for (var name:REPORT) {
            if (!name.endsWith(".csv")) continue;
            String field=name.substring(0,name.length()-4)+".sha256";
            if (!sha(read(path.resolve(name),REPORT_LIMIT)).equals(props.getProperty(field)))
                throw new Corrupt("REPORT_HASH");
        }
        return artifact;
    }

    private Content checked(Pointer pointer,List<String> names,String name) throws IOException {
        var value=inspect(resolve(pointer.key()),names,name,names.equals(SNAP)?SNAP_LIMIT:REPORT_LIMIT);
        if (!value.artifact.digest().equals(pointer.digest()) ||
                (pointer.size()>=0 && value.artifact.size()!=pointer.size())) throw new Corrupt("OBJECT_HASH");
        return value;
    }

    SnapshotStore.Verified load(Pointer pointer) throws IOException {
        try {
            checked(pointer,SNAP,null);
            return SnapshotStore.load(resolve(pointer.key()));
        } catch (NoSuchFileException | IllegalArgumentException | Corrupt damaged) {
            throw new Corrupt("SNAPSHOT_INTEGRITY",damaged);
        }
    }

    byte[] download(Pointer pointer,List<String> names,String name) throws IOException {
        if (!names.contains(name)) throw missing();
        if (!downloads.tryAcquire()) throw new Fault(503,"READ_BUSY");
        try { return checked(pointer,names,name).wanted(); }
        finally { downloads.release(); }
    }

    byte[] replay(Pointer pointer,PointKey center,BigInteger radius) throws IOException {
        if (radius.compareTo(BigInteger.valueOf(1000))>0) throw tooLarge();
        if (!downloads.tryAcquire()) throw new Fault(503,"READ_BUSY");
        try {
            var source=load(pointer);
            var points=Replay.window(source.snapshot(),center,radius);
            Path tmp=Files.createTempDirectory(dir(root,"tmp"),"replay-");
            Path result=tmp.resolve("window.csv");
            try {
                ReportStore.replay(result,source,points);
                return read(result,1<<20);
            } finally { Files.deleteIfExists(result); Files.deleteIfExists(tmp); }
        } finally { downloads.release(); }
    }
}
