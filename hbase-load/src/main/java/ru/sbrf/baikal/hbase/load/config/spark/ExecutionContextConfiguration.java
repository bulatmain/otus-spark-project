package ru.sbrf.baikal.hbase.load.config.spark;

import org.apache.spark.SparkConf;
import org.apache.spark.SparkContext;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.sql.SparkSession;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import ru.sbrf.baikal.hbase.load.execution.ExecutionContext;
import ru.sbrf.baikal.hbase.load.execution.SimpleExecutionContext;

@Configuration(proxyBeanMethods = false)
public class ExecutionContextConfiguration {
    @Bean
    public ExecutionContext executionContext(SparkSession sparkSession) {
        SparkContext sparkContext = sparkSession.sparkContext();
        JavaSparkContext javaSparkContext = JavaSparkContext.fromSparkContext(sparkContext);
        return SimpleExecutionContext.builder()
                .sparkSession(sparkSession)
                .sparkContext(sparkContext)
                .javaSparkContext(javaSparkContext)
                .build();
    }

    /**
     * Spark context stopped outside of spring context (see submit method {@link org.apache.spark.deploy.SparkSubmit})
     */
    @Bean(destroyMethod = "")
    public SparkSession sparkSession(SparkConf sparkConf) {
        return SparkSession.builder()
                .config(sparkConf)
                .getOrCreate();
    }
}