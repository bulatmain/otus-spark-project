package ru.sbrf.baikal.hbase.load.task.write.hbase.rows;

import org.apache.spark.api.java.function.MapPartitionsFunction;
import org.apache.spark.sql.Row;

public interface KVWriter<T> extends MapPartitionsFunction<Row, T> {
}
