package ru.sbrf.baikal.hbase.load.task.write.hbase.rows;

import lombok.*;
import ru.sbrf.baikal.hbase.load.api.Task;

import java.net.URI;

@Getter
@Builder
@RequiredArgsConstructor(access = AccessLevel.PRIVATE)
public class WriteHBaseRowsTask implements Task {
    @NonNull
    private final String hBaseTable;
    @NonNull
    private final String hBaseColumnFamily;
    @NonNull
    private final String hBaseColumnName;
    @NonNull
    private final String hiveTable;
    /**
     * Number of parallel executions.
     */
    private final int partitionsCount;
    /**
     * Path for saving execution statistics.
     */
    @NonNull
    private final URI statsPath;

    public static class WriteHBaseRowsTaskBuilder {
        public WriteHBaseRowsTaskBuilder partitionsCount(int partitionsCount) {
            if (partitionsCount < 1) {
                throw new IllegalArgumentException("Error: partitionsCount should be a natural number");
            }
            this.partitionsCount = partitionsCount;
            return this;
        }
    }
}