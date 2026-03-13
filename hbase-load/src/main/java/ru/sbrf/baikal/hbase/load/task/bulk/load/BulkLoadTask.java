package ru.sbrf.baikal.hbase.load.task.bulk.load;

import lombok.*;
import ru.sbrf.baikal.hbase.load.api.Task;

import java.io.Serializable;
import java.net.URI;

@Getter
@Builder
@RequiredArgsConstructor(access = AccessLevel.PRIVATE)
public class BulkLoadTask implements Task, Serializable {
    @NonNull
    private final String hBaseTable;
    @NonNull
    private final String hBaseColumnFamily;
    @NonNull
    private final String hBaseColumnName;
    @NonNull
    private final String hiveTable;
    private final int partitionsCount;
    @NonNull
    private final URI hFilePath;

    public static class BulkLoadTaskBuilder {
        public BulkLoadTaskBuilder partitionsCount(int partitionsCount) {
            if (partitionsCount < 1) {
                throw new IllegalArgumentException("Error: partitionsCount should be a natural number");
            }
            this.partitionsCount = partitionsCount;
            return this;
        }
    }
}