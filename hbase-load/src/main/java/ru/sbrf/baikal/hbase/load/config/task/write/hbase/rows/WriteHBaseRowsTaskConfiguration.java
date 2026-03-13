package ru.sbrf.baikal.hbase.load.config.task.write.hbase.rows;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import ru.sbrf.baikal.hbase.load.common.ClockSupplier;
import ru.sbrf.baikal.hbase.load.config.PropToTaskMapConfigurator;
import ru.sbrf.baikal.hbase.load.execution.ExecutionContext;
import ru.sbrf.baikal.hbase.load.task.RequestMeta;
import ru.sbrf.baikal.hbase.load.task.write.hbase.rows.HBaseWriter;
import ru.sbrf.baikal.hbase.load.task.write.hbase.rows.KVWriterProvider;
import ru.sbrf.baikal.hbase.load.task.write.hbase.rows.WriteHBaseRowsTask;
import ru.sbrf.baikal.hbase.load.task.write.hbase.rows.WriteHBaseRowsTaskExecutor;

import java.net.URI;

@Configuration(proxyBeanMethods = false)
@EnableConfigurationProperties(WriteHBaseRowsTaskProperties.class)
@ConditionalOnProperty(value = "plan.tasks.write-hbase-rows.enabled", havingValue = "true")
public class WriteHBaseRowsTaskConfiguration {
    @Bean
    public PropToTaskMapConfigurator writeHBaseRowsTaskMapEntry() {
        return map -> {
            map.put("write-hbase-rows", WriteHBaseRowsTask.class);
            return map;
        };
    }

    @Bean
    public WriteHBaseRowsTask writeHBaseRowsTask(WriteHBaseRowsTaskProperties properties) {
        URI statsPath = URI.create(properties.getStatsPath());
        return WriteHBaseRowsTask.builder()
                .hBaseTable(properties.getHbaseTable())
                .hBaseColumnFamily(properties.getHbaseColumnFamily())
                .hBaseColumnName(properties.getHbaseColumnName())
                .hiveTable(properties.getHiveTable())
                .partitionsCount(properties.getPartitionsCount())
                .statsPath(statsPath)
                .build();
    }

    @Bean
    public WriteHBaseRowsTaskExecutor writeHBaseRowsTaskExecutor(ClockSupplier clockSupplier,
                                                                 ExecutionContext executionContext,
                                                                 KVWriterProvider<RequestMeta> kvWriterProvider) {
        return new WriteHBaseRowsTaskExecutor(clockSupplier, executionContext, kvWriterProvider);
    }

    @Bean
    public KVWriterProvider<RequestMeta> kvWriterProvider(ClockSupplier clockSupplier) {
        return (table, columnFamily, column) -> new HBaseWriter(clockSupplier, table, columnFamily, column);
    }
}