package ru.sbrf.baikal.hbase.load.config;

import ru.sbrf.baikal.hbase.load.api.Task;

import java.util.Map;

public interface PropToTaskMapConfigurator {
    Map<String, Class<? extends Task>> configure(Map<String, Class<? extends Task>> map);
}