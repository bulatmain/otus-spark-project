package ru.sbrf.baikal.hbase.load.config;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import ru.sbrf.baikal.hbase.load.common.ClockSupplier;

import java.time.Clock;

@Configuration(proxyBeanMethods = false)
public class ClockConfiguration {
    @Bean
    public ClockSupplier clockSupplier() {
        return Clock::systemUTC;
    }
}