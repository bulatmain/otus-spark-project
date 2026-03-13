package ru.sbrf.baikal.hbase.load.config.spark;

import org.apache.spark.SparkConf;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.List;

@Configuration(proxyBeanMethods = false)
public class SparkConfConfiguration {
    @Bean
    public SparkConf sparkConf(List<SparkConfConfigurator> configurators) {
        SparkConf sparkConf = new SparkConf();
        for (SparkConfConfigurator configurator : configurators) {
            sparkConf = configurator.configure(sparkConf);
        }
        return sparkConf;
    }

    @Bean
    public KryoConfigurator kryoConfigurator() {
        return new KryoConfigurator();
    }

    @Bean
    public HiveCatalogConfigurator hiveCatalogConfigurator() {
        return new HiveCatalogConfigurator();
    }
}