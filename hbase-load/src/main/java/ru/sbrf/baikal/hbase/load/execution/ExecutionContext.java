package ru.sbrf.baikal.hbase.load.execution;

import org.apache.spark.SparkContext;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.sql.SparkSession;

public interface ExecutionContext {
    SparkContext sparkContext();

    JavaSparkContext javaSparkContext();

    SparkSession sparkSession();
}