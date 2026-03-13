package ru.sbrf.baikal.hbase.load.task;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.Builder;
import lombok.Getter;

import java.io.UncheckedIOException;

@Getter
@Builder
public class StatsAggregated {
    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();

    private final Long successCount;
    private final Long failureCount;
    private final Long durMinMs;
    private final Long durMaxMs;
    private final Double durAvgMs;
    private final Double durDevMs;
    private final Integer sizeMinBytes;
    private final Integer sizeMaxBytes;
    private final Long sizeTotalBytes;

    public String prettyJson() {
        try {
            return OBJECT_MAPPER.writerWithDefaultPrettyPrinter()
                    .writeValueAsString(this);
        } catch (JsonProcessingException e) {
            throw new UncheckedIOException(e);
        }
    }
}