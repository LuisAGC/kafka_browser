package info.softendium.kafkabrowser.service;

import info.softendium.kafkabrowser.model.KafkaRecord;
import lombok.RequiredArgsConstructor;
import org.apache.avro.generic.GenericRecord;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.ListTopicsResult;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.common.TopicPartition;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.util.*;
import java.util.concurrent.ExecutionException;
import java.util.stream.Collectors;

@Service
@RequiredArgsConstructor
public class KafkaBrowserService {

    private final ConsumerFactory<Object, Object> consumerFactory;
    private final KafkaAdmin kafkaAdmin;

    public Set<String> listTopics() throws ExecutionException, InterruptedException {
        try (AdminClient adminClient = AdminClient.create(kafkaAdmin.getConfigurationProperties())) {
            ListTopicsResult listTopicsResult = adminClient.listTopics();
            return listTopicsResult.names().get();
        }
    }

    public List<KafkaRecord> getRecordsBefore(String topic, Map<Integer, Long> startOffsetsPerPartition, int limit) {
        try (Consumer<Object, Object> consumer = consumerFactory.createConsumer()) {
            List<TopicPartition> partitions = consumer.partitionsFor(topic).stream()
                    .map(p -> new TopicPartition(topic, p.partition()))
                    .collect(Collectors.toList());

            consumer.assign(partitions);
            Map<TopicPartition, Long> currentEndOffsets = consumer.endOffsets(partitions);

            List<KafkaRecord> allRecords = new ArrayList<>();
            for (TopicPartition partition : partitions) {
                long currentMax = currentEndOffsets.get(partition);
                Long startAt = startOffsetsPerPartition != null ? startOffsetsPerPartition.get(partition.partition()) : null;

                // We want to fetch records ending at 'startAt' if provided, or 'currentMax' if not.
                // We'll read up to 'limit' before that point.
                long effectiveEnd = (startAt != null) ? startAt : currentMax;
                long startOffset = Math.max(0, effectiveEnd - limit);

                if (startOffset < effectiveEnd) {
                    consumer.seek(partition, startOffset);
                    ConsumerRecords<Object, Object> records = consumer.poll(Duration.ofSeconds(2));
                    for (ConsumerRecord<Object, Object> record : records) {
                        if (record.offset() < effectiveEnd) {
                            allRecords.add(mapToKafkaRecord(record));
                        }
                    }
                }
            }

            return allRecords.stream()
                    .sorted(Comparator.comparingLong(KafkaRecord::getTimestamp).reversed())
                    .limit(limit)
                    .collect(Collectors.toList());
        }
    }

    public List<KafkaRecord> getPreviousRecords(String topic, int limit) {
        return getRecordsBefore(topic, null, limit);
    }

    public Optional<KafkaRecord> getRecordAt(String topic, int partition, long offset) {
        try (Consumer<Object, Object> consumer = consumerFactory.createConsumer()) {
            TopicPartition tp = new TopicPartition(topic, partition);
            consumer.assign(Collections.singletonList(tp));
            consumer.seek(tp, offset);

            ConsumerRecords<Object, Object> records = consumer.poll(Duration.ofSeconds(2));
            for (ConsumerRecord<Object, Object> record : records) {
                if (record.offset() == offset) {
                    return Optional.of(mapToKafkaRecord(record));
                }
            }
        }
        return Optional.empty();
    }

    private KafkaRecord mapToKafkaRecord(ConsumerRecord<Object, Object> record) {
        String valueStr;
        if (record.value() instanceof GenericRecord) {
            valueStr = record.value().toString();
        } else {
            valueStr = String.valueOf(record.value());
        }

        return KafkaRecord.builder()
                .partition(record.partition())
                .offset(record.offset())
                .key(record.key())
                .value(valueStr)
                .timestamp(record.timestamp())
                .build();
    }
}
