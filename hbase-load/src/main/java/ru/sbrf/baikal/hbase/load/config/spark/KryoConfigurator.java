package ru.sbrf.baikal.hbase.load.config.spark;

import org.apache.hadoop.hbase.KeyValue;
import org.apache.hadoop.hbase.io.ImmutableBytesWritable;
import org.apache.spark.SparkConf;
import ru.sbrf.baikal.hbase.load.task.RequestMeta;

public class KryoConfigurator implements SparkConfConfigurator {
    @Override
    public SparkConf configure(SparkConf sparkConf) {
        sparkConf.registerKryoClasses(toArray(RequestMeta.class,
                ImmutableBytesWritable.class,
                KeyValue.class));
        return sparkConf;
    }

    private static Class<?>[] toArray(Class<?>... classes) {
        return classes;
    }
}
