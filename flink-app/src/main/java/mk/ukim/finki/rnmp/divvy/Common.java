package mk.ukim.finki.rnmp.divvy;

import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.formats.json.JsonDeserializationSchema;

public final class Common {
    private Common() {
    }

    public static String arg(String[] args, String name, String dflt) {
        for (int i = 0; i < args.length - 1; i++) {
            if (args[i].equals(name)) return args[i + 1];
        }
        return dflt;
    }

    public static KafkaSource<RideEvent> rideSource(String bootstrap, String groupId, String offsets) {
        return KafkaSource.<RideEvent>builder()
                .setBootstrapServers(bootstrap)
                .setTopics("divvy-events")
                .setGroupId(groupId)
                .setStartingOffsets(offsets.equals("latest")
                        ? OffsetsInitializer.latest() : OffsetsInitializer.earliest())
                .setValueOnlyDeserializer(new JsonDeserializationSchema<>(RideEvent.class))
                .build();
    }

    public static KafkaSink<String> stringSink(String bootstrap, String topic) {
        return KafkaSink.<String>builder()
                .setBootstrapServers(bootstrap)
                .setRecordSerializer(KafkaRecordSerializationSchema.builder()
                        .setTopic(topic)
                        .setValueSerializationSchema(new SimpleStringSchema())
                        .build())
                .build();
    }
}