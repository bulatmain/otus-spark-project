package ru.sbrf.baikal.hbase.load.task.read.hbase.rows;

import lombok.Builder;
import lombok.Getter;
import lombok.NonNull;
import ru.sbrf.baikal.hbase.load.api.Task;

import java.io.Serializable;
import java.net.URI;

/**
 * This is one of HBase load test scenarios. <br/>
 * Task is about reading rows of HBase table with given keys from Hive table one-by-one in parallel. <br/>
 * Some statistics as duration of each request, size of each requested row, etc. could be saved at the given path. <br/>
 * Aggregated statistic printed to stdout of a driver at the end of execution. <br/>
 */
@Getter
public class ReadHBaseRowsTask implements Task, Serializable {
    @NonNull
    private final String hBaseTable;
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

    @Builder
    public ReadHBaseRowsTask(@NonNull String hBaseTable,
                             @NonNull String hiveTable,
                             int partitionsCount,
                             @NonNull URI statsPath) {
        this.hBaseTable = hBaseTable;
        this.hiveTable = hiveTable;
        if (partitionsCount < 1) {
            throw new IllegalArgumentException("Error: partitionsCount should be a natural number");
        }
        this.partitionsCount = partitionsCount;
        this.statsPath = statsPath;
    }
}