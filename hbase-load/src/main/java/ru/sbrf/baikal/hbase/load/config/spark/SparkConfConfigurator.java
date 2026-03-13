package ru.sbrf.baikal.hbase.load.config.spark;

import org.apache.spark.SparkConf;

public interface SparkConfConfigurator {
    SparkConf configure(SparkConf sparkConf);
}