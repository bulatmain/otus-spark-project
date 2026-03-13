package ru.sbrf.baikal.hbase.load.task.read.hbase.rows;

import org.apache.spark.api.java.function.MapPartitionsFunction;

public interface KVReader<T> extends MapPartitionsFunction<String, T> {
}