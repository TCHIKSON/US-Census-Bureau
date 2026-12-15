package org.census.hdfs;

import java.io.InputStream;
import java.io.OutputStream;
import java.io.IOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.StandardCopyOption;
import java.nio.file.attribute.BasicFileAttributes;
import java.security.MessageDigest;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.Iterator;
import java.util.Locale;
import java.util.Properties;
import java.util.UUID;
import java.util.stream.Stream;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.Path;

/** Archive les originaux du volume census_data, sans extraction ni conversion. */
public final class RawFilesArchiver {
    private static String env(String name, String fallback) {
        String value = System.getenv(name);
        return value == null || value.isEmpty() ? fallback : value;
    }
    private static String quote(String text) {
        StringBuilder out = new StringBuilder("\"");
        for (char c : text.toCharArray()) {
            if (c == '\\' || c == '"') out.append('\\').append(c);
            else if (c < 32) out.append(String.format("\\u%04x", (int) c));
            else out.append(c);
        }
        return out.append('"').toString();
    }
    private static String hex(byte[] bytes) {
        StringBuilder out = new StringBuilder();
        for (byte b : bytes) out.append(String.format("%02x", b & 255));
        return out.toString();
    }
    private static String digest(InputStream input, OutputStream output) throws Exception {
        MessageDigest sha = MessageDigest.getInstance("SHA-256");
        byte[] buffer = new byte[1024 * 1024];
        for (int n; (n = input.read(buffer)) != -1;) {
            sha.update(buffer, 0, n);
            if (output != null) output.write(buffer, 0, n);
        }
        return hex(sha.digest());
    }
    private static String fingerprint(java.nio.file.Path file) throws IOException {
        BasicFileAttributes attrs = Files.readAttributes(file, BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
        return attrs.size() + ":" + attrs.lastModifiedTime() + ":" + attrs.fileKey();
    }
    private static void checkpoint(java.nio.file.Path file, Properties state) throws IOException {
        Files.createDirectories(file.getParent());
        java.nio.file.Path temporary = Files.createTempFile(file.getParent(), "raw-sync-", ".tmp");
        try {
            try (OutputStream out = Files.newOutputStream(temporary)) { state.store(out, "HDFS raw archives"); }
            Files.move(temporary, file, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        } finally { Files.deleteIfExists(temporary); }
    }
    private static void saveJson(FileSystem fs, Path target, String json) throws IOException {
        if (fs.exists(target)) return;
        fs.mkdirs(target.getParent());
        Path temporary = new Path(target.getParent(), ".pending-" + UUID.randomUUID());
        try {
            try (FSDataOutputStream out = fs.create(temporary, false)) {
                out.write((json + "\n").getBytes(StandardCharsets.UTF_8));
                out.hsync();
            }
            if (!fs.rename(temporary, target)) throw new IOException("Publication du manifeste refusée : " + target);
        } finally { if (fs.exists(temporary)) fs.delete(temporary, false); }
    }
    private static boolean archive(FileSystem fs, java.nio.file.Path sourceRoot, java.nio.file.Path file,
                                   String lake, Properties state, java.nio.file.Path stateFile) throws Exception {
        String relative = sourceRoot.relativize(file).toString().replace('\\', '/');
        String before = fingerprint(file);
        String previous = state.getProperty(relative + ".target");
        if (before.equals(state.getProperty(relative + ".fingerprint")) && previous != null && fs.exists(new Path(previous))) return false;
        Path staging = new Path(lake + "/bronze/_staging/raw-" + UUID.randomUUID());
        fs.mkdirs(staging.getParent());
        try {
            String sha;
            try (InputStream in = Files.newInputStream(file); FSDataOutputStream out = fs.create(staging, false)) {
                sha = digest(in, out);
                out.hsync();
            }
            if (!before.equals(fingerprint(file))) throw new IOException("Source modifiée pendant la copie : " + relative);
            try (InputStream in = fs.open(staging)) {
                if (!sha.equals(digest(in, null))) throw new IOException("SHA-256 HDFS différent : " + relative);
            }
            String family = relative.contains("/") ? relative.substring(0, relative.indexOf('/')) : "misc";
            family = family.replaceAll("[^A-Za-z0-9._-]", "_");
            String name = file.getFileName().toString();
            String format = name.contains(".") ? name.substring(name.lastIndexOf('.') + 1).toLowerCase(Locale.ROOT) : "bin";
            format = format.replaceAll("[^A-Za-z0-9_-]", "_");
            boolean sourceManifest = relative.equals("_manifest.tsv");
            String directory = sourceManifest ? lake + "/bronze/_source_manifests" : lake + "/bronze/files/source=census/dataset=" + family
                + "/ingestion_date=" + LocalDate.now(ZoneOffset.UTC) + "/format=" + format;
            Path target = new Path(directory + "/sha256=" + sha + "/" + relative);
            fs.mkdirs(target.getParent());
            if (!fs.exists(target)) {
                if (!fs.rename(staging, target)) throw new IOException("Publication de l'original refusée : " + target);
            } else {
                try (InputStream in = fs.open(target)) {
                    if (!sha.equals(digest(in, null))) throw new IOException("Original existant corrompu : " + target);
                }
            }
            String pathId = hex(MessageDigest.getInstance("SHA-256").digest(relative.getBytes(StandardCharsets.UTF_8)));
            String metadata = "{\"source_path\":" + quote(file.toString()) + ",\"relative_path\":" + quote(relative)
                + ",\"hdfs_path\":" + quote(target.toString()) + ",\"sha256\":" + quote(sha)
                + ",\"bytes\":" + fs.getFileStatus(target).getLen() + ",\"ingested_at\":" + quote(Instant.now().toString()) + "}";
            saveJson(fs, new Path(lake + "/bronze/_manifests/source=census/file=" + pathId + "/" + sha + ".json"), metadata);
            state.setProperty(relative + ".fingerprint", before);
            state.setProperty(relative + ".target", target.toString());
            checkpoint(stateFile, state);
            System.out.println("ARCHIVED " + relative + " SHA256=" + sha + " TARGET=" + target);
            return true;
        } finally { if (fs.exists(staging)) fs.delete(staging, false); }
    }
    public static void main(String[] args) throws Exception {
        java.nio.file.Path raw = java.nio.file.Paths.get(env("RAW_DIR", "/data/raw")).toAbsolutePath().normalize();
        java.nio.file.Path stateFile = java.nio.file.Paths.get(env("RAW_SYNC_STATE", "/state/raw-sync.properties"));
        String lake = env("HDFS_LAKE_ROOT", "/datalake");
        if (!lake.startsWith("/") || lake.contains("..")) throw new IllegalArgumentException("Racine HDFS invalide");
        boolean once = Boolean.parseBoolean(env("RAW_SYNC_ONCE", "false"));
        long interval = Long.parseLong(env("RAW_SYNC_INTERVAL_SECONDS", "60"));
        if (interval <= 0) throw new IllegalArgumentException("Intervalle positif obligatoire");
        Properties state = new Properties();
        if (Files.exists(stateFile)) try (InputStream in = Files.newInputStream(stateFile)) { state.load(in); }
        URI uri = URI.create(env("HDFS_URI", "hdfs://namenode:9000"));
        if (!"hdfs".equals(uri.getScheme())) throw new IllegalArgumentException("Un vrai système HDFS est obligatoire");
        try (FileSystem fs = FileSystem.get(uri, new Configuration())) {
            do {
                int archived = 0, scanned = 0, errors = 0;
                if (!Files.isDirectory(raw)) throw new IOException("Dossier brut absent : " + raw);
                try (Stream<java.nio.file.Path> paths = Files.walk(raw)) {
                    Iterator<java.nio.file.Path> iterator = paths.iterator();
                    while (iterator.hasNext()) {
                        java.nio.file.Path file = iterator.next();
                        String name = file.getFileName().toString();
                        if (!Files.isRegularFile(file, LinkOption.NOFOLLOW_LINKS) || name.endsWith(".part")
                            || name.endsWith(".tmp") || name.equals("_SUCCESS") || name.startsWith(".")) continue;
                        scanned++;
                        try { if (archive(fs, raw, file, lake, state, stateFile)) archived++; }
                        catch (Exception error) { errors++; System.err.println("ARCHIVE_ERROR " + file + " : " + error); }
                    }
                }
                System.out.println("RAW_SYNC scanned=" + scanned + " archived=" + archived + " errors=" + errors);
                if (once) {
                    if (errors > 0) throw new IOException("Archivage incomplet : " + errors + " fichier(s)");
                    break;
                }
                Thread.sleep(interval * 1000);
            } while (true);
        }
    }
}
