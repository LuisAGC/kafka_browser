package info.softendium.kafkabrowser.model;

import lombok.Builder;
import lombok.Data;

@Data
@Builder
public class KafkaRecord {
    private int partition;
    private long offset;
    private Object key;
    private String value; // JSON string representation of Avro
    private long timestamp;
}
