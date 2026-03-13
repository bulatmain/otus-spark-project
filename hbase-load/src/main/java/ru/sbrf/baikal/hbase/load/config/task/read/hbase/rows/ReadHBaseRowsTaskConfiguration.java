package ru.sbrf.baikal.hbase.load.config.task.read.hbase.rows;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import ru.sbrf.baikal.hbase.load.common.ClockSupplier;
import ru.sbrf.baikal.hbase.load.config.PropToTaskMapConfigurator;
import ru.sbrf.baikal.hbase.load.execution.ExecutionContext;
import ru.sbrf.baikal.hbase.load.task.RequestMeta;
import ru.sbrf.baikal.hbase.load.task.read.hbase.rows.HBaseReader;
import ru.sbrf.baikal.hbase.load.task.read.hbase.rows.KVReaderProvider;
import ru.sbrf.baikal.hbase.load.task.read.hbase.rows.ReadHBaseRowsTask;
import ru.sbrf.baikal.hbase.load.task.read.hbase.rows.ReadHBaseRowsTaskExecutor;

import java.net.URI;

@Configuration(proxyBeanMethods = false)
@EnableConfigurationProperties(ReadHBaseRowsTaskProperties.class)
@ConditionalOnProperty(value = "plan.tasks.read-hbase-rows.enabled", havingValue = "true")
public class ReadHBaseRowsTaskConfiguration {
    @Bean
    public PropToTaskMapConfigurator readHBaseRowsTaskMapEntry() {
        return map -> {
            map.put("read-hbase-rows", ReadHBaseRowsTask.class);
            return map;
        };
    }

    @Bean
    public ReadHBaseRowsTask readHBaseRowsTask(ReadHBaseRowsTaskProperties properties) {
        URI statsPath = URI.create(properties.getStatsPath());
        return ReadHBaseRowsTask.builder()
                .hBaseTable(properties.getHbaseTable())
                .hiveTable(properties.getHiveTable())
                .partitionsCount(properties.getPartitionsCount())
                .statsPath(statsPath)
                .build();
    }

    @Bean
    @ConditionalOnProperty(value = "plan.tasks.read-hbase-rows.enabled", havingValue = "true")
    public ReadHBaseRowsTaskExecutor readHBaseRowsTaskExecutor(ClockSupplier clockSupplier,
                                                               ExecutionContext executionContext,
                                                               KVReaderProvider<RequestMeta> kvReaderProvider) {
        return new ReadHBaseRowsTaskExecutor(clockSupplier, executionContext, kvReaderProvider);
    }

    @Bean
    public KVReaderProvider<RequestMeta> kvReaderProvider(ClockSupplier clockSupplier) {
        return table -> new HBaseReader(clockSupplier, table);
    }
}