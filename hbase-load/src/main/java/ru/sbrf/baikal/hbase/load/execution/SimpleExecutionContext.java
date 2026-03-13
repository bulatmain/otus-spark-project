package ru.sbrf.baikal.hbase.load.execution;

import lombok.Builder;
import lombok.Getter;
import lombok.NonNull;
import lombok.RequiredArgsConstructor;
import lombok.experimental.Accessors;
import org.apache.spark.SparkContext;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.sql.SparkSession;

@Getter
@Accessors(fluent = true)
@Builder
@RequiredArgsConstructor
public class SimpleExecutionContext implements ExecutionContext {
    @NonNull
    private final SparkContext sparkContext;
    @NonNull
    private final JavaSparkContext javaSparkContext;
    @NonNull
    private final SparkSession sparkSession;
}