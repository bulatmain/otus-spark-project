package ru.sbrf.baikal.hbase.load.task.parallel;

import lombok.experimental.SuperBuilder;
import ru.sbrf.baikal.hbase.load.api.ParallelTasksExecutor;

@SuperBuilder
public class MultiTaskExecutor extends ParallelTasksExecutor<MultiTask> {
    @Override
    public Class<MultiTask> getTaskClass() {
        return MultiTask.class;
    }
}