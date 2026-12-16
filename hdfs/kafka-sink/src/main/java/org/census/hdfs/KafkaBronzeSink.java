package org.census.hdfs;

import java.io.IOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;

/** Bronze sans transformation métier : conserve les octets, les headers et les offsets. */
public final class KafkaBronzeSink {
    private KafkaBronzeSink() { }

    private static String env(String name, String fallback) {
        String value = System.getenv(name);
        return value == null || value.trim().isEmpty() ? fallback : value;
    }

    private static String quote(String text) {
        if (text == null) return "null";
        StringBuilder json = new StringBuilder("\"");
        for (char c : text.toCharArray()) {
            if (c == '"' || c == '\\') json.append('\\').append(c);
            else if (c < 32) json.append(String.format("\\u%04x", (int) c));
            else json.append(c);
        }
        return json.append('"').toString();
    }

    private static String base64(byte[] bytes) {
        return bytes == null ? "null" : quote(Base64.getEncoder().encodeToString(bytes));
    }

    private static String envelope(ConsumerRecord<byte[], byte[]> record) {
        StringBuilder json = new StringBuilder("{");
        json.append("\"topic\":").append(quote(record.topic()))
            .append(",\"partition\":").append(record.partition())
            .append(",\"offset\":").append(record.offset())
            .append(",\"kafka_timestamp_ms\":").append(record.timestamp())
            .append(",\"key_base64\":").append(base64(record.key()))
            .append(",\"value_base64\":").append(base64(record.value()))
            .append(",\"headers\":[");
        boolean first = true;
        for (Header header : record.headers()) {
            if (!first) json.append(',');
            first = false;
            json.append("{\"key\":").append(quote(header.key()))
                .append(",\"value_base64\":").append(base64(header.value())).append('}');
        }
        return json.append("]}\n").toString();
    }

    private static void store(FileSystem fs, String root, TopicPartition partition,
                              List<ConsumerRecord<byte[], byte[]>> records) throws IOException {
        long start = records.get(0).offset();
        long end = records.get(records.size() - 1).offset();
        String day = LocalDate.now(ZoneOffset.UTC).toString();
        Path directory = new Path(root + "/topic=" + partition.topic()
                                  + "/ingestion_date=" + day + "/partition=" + partition.partition());
        fs.mkdirs(directory);
        Path target = new Path(directory, String.format("offset-%020d-%020d.jsonl", start, end));
        if (fs.exists(target)) {
            System.out.println("Segment déjà présent : " + target);
            return;
        }
        Path staging = new Path(directory, ".pending-" + UUID.randomUUID());
        boolean published = false;
        try {
            try (FSDataOutputStream stream = fs.create(staging, false)) {
                for (ConsumerRecord<byte[], byte[]> record : records) {
                    stream.write(envelope(record).getBytes(StandardCharsets.UTF_8));
                }
                stream.hsync();
            }
            // Le fichier n'est visible par les lecteurs qu'après fermeture et renommage.
            if (!fs.rename(staging, target)) {
                throw new IOException("Échec du renommage atomique : " + target);
            }
            published = true;
            System.out.println("BRONZE " + target + " records=" + records.size());
        } finally {
            if (!published && fs.exists(staging)) fs.delete(staging, false);
        }
    }

    public static void main(String[] args) throws Exception {
        Properties properties = new Properties();
        properties.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, env("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"));
        properties.put(ConsumerConfig.GROUP_ID_CONFIG, env("KAFKA_GROUP_ID", "census-hdfs-bronze"));
        properties.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        properties.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        properties.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        properties.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        properties.put(ConsumerConfig.ALLOW_AUTO_CREATE_TOPICS_CONFIG, "false");
        properties.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, env("KAFKA_MAX_POLL_RECORDS", "1000"));
        properties.put(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG, "900000");
        List<String> topics = new ArrayList<>();
        for (String topic : env("KAFKA_TOPICS", "census.raw").split(",")) {
            topic = topic.trim();
            if (!topic.matches("[A-Za-z0-9._-]+")) throw new IllegalArgumentException("Topic invalide : " + topic);
            topics.add(topic);
        }
        String root = env("BRONZE_KAFKA_ROOT", "/datalake/bronze/kafka");
        if (!root.startsWith("/") || root.contains("..")) throw new IllegalArgumentException("Chemin Bronze invalide");
        long maxRecords = Long.parseLong(env("MAX_RECORDS", "0"));
        long maxIdleSeconds = Long.parseLong(env("MAX_IDLE_SECONDS", "0"));
        Configuration configuration = new Configuration();
        URI uri = URI.create(env("HDFS_URI", "hdfs://namenode:9000"));
        if (!"hdfs".equals(uri.getScheme())) throw new IllegalArgumentException("Un vrai système HDFS est obligatoire.");
        AtomicBoolean running = new AtomicBoolean(true);
        try (FileSystem fs = FileSystem.get(uri, configuration);
             KafkaConsumer<byte[], byte[]> consumer = new KafkaConsumer<>(properties)) {
            Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                running.set(false);
                consumer.wakeup();
            }));
            consumer.subscribe(topics);
            long total = 0;
            long lastData = System.nanoTime();
            try {
                while (running.get() && (maxRecords == 0 || total < maxRecords)) {
                    ConsumerRecords<byte[], byte[]> batch = consumer.poll(Duration.ofSeconds(1));
                    if (batch.isEmpty()) {
                        if (maxIdleSeconds > 0 && Duration.ofNanos(System.nanoTime() - lastData).getSeconds() >= maxIdleSeconds) break;
                        continue;
                    }
                    lastData = System.nanoTime();
                    Map<TopicPartition, List<ConsumerRecord<byte[], byte[]>>> groups = new LinkedHashMap<>();
                    long selected = 0;
                    for (ConsumerRecord<byte[], byte[]> record : batch) {
                        if (maxRecords > 0 && total + selected >= maxRecords) break;
                        TopicPartition key = new TopicPartition(record.topic(), record.partition());
                        groups.computeIfAbsent(key, k -> new ArrayList<>()).add(record);
                        selected++;
                    }
                    Map<TopicPartition, OffsetAndMetadata> commits = new LinkedHashMap<>();
                    for (Map.Entry<TopicPartition, List<ConsumerRecord<byte[], byte[]>>> group : groups.entrySet()) {
                        store(fs, root, group.getKey(), group.getValue());
                        long lastOffset = group.getValue().get(group.getValue().size() - 1).offset();
                        commits.put(group.getKey(), new OffsetAndMetadata(lastOffset + 1));
                    }
                    // Aucun offset n'est validé avant la fermeture ET publication des fichiers.
                    consumer.commitSync(commits);
                    total += selected;
                }
            } catch (WakeupException interrupted) {
                if (running.get()) throw interrupted;
            }
            System.out.println("TOTAL_RECORDS=" + total);
            if (maxRecords > 0 && total < maxRecords) throw new IOException("Lecture incomplète : " + total + "/" + maxRecords);
        }
    }
}
