package ru.sbrf.baikal.hbase.load.config.spark;

import org.apache.spark.SparkConf;

public class HiveCatalogConfigurator implements SparkConfConfigurator {
    private static final String SPARK_CATALOG_IMPL = "spark.sql.catalogImplementation";

    @Override
    public SparkConf configure(SparkConf sparkConf) {
        sparkConf.set(SPARK_CATALOG_IMPL, "hive");
        return sparkConf;
    }
}