package org.census.hdfs;

import java.nio.charset.StandardCharsets;
import java.util.Properties;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArraySerializer;

/** Fixtures uniquement : JSON, CSV, binaire, valeur vide et tombstone. */
public final class KafkaFixtureProducer {
    public static void main(String[] args) throws Exception {
        Properties config = new Properties();
        config.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, args[0]);
        config.put(ProducerConfig.ACKS_CONFIG, "all");
        config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        byte[][] values = new byte[][] {
            "{\"city\":\"Paris\",\"source\":\"test\"}".getBytes(StandardCharsets.UTF_8),
            "id,name\n1,échantillon\n".getBytes(StandardCharsets.UTF_8),
            new byte[] {0, 1, 2, 3, (byte) 255}, new byte[0], null
        };
        try (KafkaProducer<byte[], byte[]> producer = new KafkaProducer<>(config)) {
            for (byte[] value : values) {
                ProducerRecord<byte[], byte[]> record = new ProducerRecord<>(args[1], 0, "fixture".getBytes(StandardCharsets.UTF_8), value);
                record.headers().add("source", "fixture".getBytes(StandardCharsets.UTF_8));
                producer.send(record).get();
            }
        }
        System.out.println("FIXTURES_SENT=5");
    }
}
