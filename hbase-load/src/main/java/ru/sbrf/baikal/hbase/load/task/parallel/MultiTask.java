package ru.sbrf.baikal.hbase.load.task.parallel;

import lombok.Builder;
import ru.sbrf.baikal.hbase.load.api.ParallelTasks;
import ru.sbrf.baikal.hbase.load.api.Task;

import java.util.Collection;

public class MultiTask extends ParallelTasks {
    public MultiTask(Collection<Task> tasks) {
        super(tasks);
    }
}