package ru.sbrf.baikal.hbase.load.task;

import lombok.AccessLevel;
import lombok.NoArgsConstructor;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;

import static org.apache.spark.sql.functions.*;
import static org.apache.spark.sql.functions.sum;

@NoArgsConstructor(access = AccessLevel.PRIVATE)
public class StatsAggregationUtil {
    // RequestMeta fields
    private static final String TABLE_CN = "table";
    private static final String KEY_CN = "key";
    private static final String SUCCESS_CN = "success";
    private static final String TIMESTAMP_CN = "timestamp";
    private static final String DUR_CN = "requestDurationMs";
    private static final String SIZE_CN = "recordSize";

    // StatsAggregated fields
    public static final String SUCCESS_COUNT = "successCount";
    public static final String FAILURE_COUNT = "failureCount";
    public static final String DUR_MIN_CN = "durMinMs";
    public static final String DUR_MAX_CN = "durMaxMs";
    public static final String DUR_AVG_CN = "durAvgMs";
    public static final String DUR_DEV_CN = "durDevMs";
    public static final String SIZE_MIN_CN = "sizeMinBytes";
    public static final String SIZE_MAX_CN = "sizeMaxBytes";
    public static final String SIZE_TOTAL_CN = "sizeTotalBytes";

    public static StatsAggregated aggregateStats(Dataset<RequestMeta> requestMeta) {
        Row row = requestMeta
                .select(expr("sum(cast(" + SUCCESS_CN + " as int))").as(SUCCESS_COUNT),
                        expr("sum(cast(not " + SUCCESS_CN + " as int))").as(FAILURE_COUNT),
                        min(DUR_CN).as(DUR_MIN_CN),
                        max(DUR_CN).as(DUR_MAX_CN),
                        avg(DUR_CN).as(DUR_AVG_CN),
                        stddev(DUR_CN).as(DUR_DEV_CN),
                        min(SIZE_CN).as(SIZE_MIN_CN),
                        max(SIZE_CN).as(SIZE_MAX_CN),
                        sum(SIZE_CN).as(SIZE_TOTAL_CN))
                .first();
        return StatsAggregated.builder()
                .successCount(row.getAs(SUCCESS_COUNT))
                .failureCount(row.getAs(FAILURE_COUNT))
                .durMinMs(row.getAs(DUR_MIN_CN))
                .durMaxMs(row.getAs(DUR_MAX_CN))
                .durAvgMs(row.getAs(DUR_AVG_CN))
                .durDevMs(row.getAs(DUR_DEV_CN))
                .sizeMinBytes(row.getAs(SIZE_MIN_CN))
                .sizeMaxBytes(row.getAs(SIZE_MAX_CN))
                .sizeTotalBytes(row.getAs(SIZE_TOTAL_CN))
                .build();
    }
}