package ru.sbrf.baikal.hbase.load.config;

import lombok.Data;
import org.springframework.boot.context.properties.ConfigurationProperties;

import java.util.ArrayList;
import java.util.List;

@Data
@ConfigurationProperties("plan")
public class OrderProperties {
    private List<String> order = new ArrayList<>();
}
