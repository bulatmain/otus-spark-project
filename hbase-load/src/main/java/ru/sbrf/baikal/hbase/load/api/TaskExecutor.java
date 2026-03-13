package ru.sbrf.baikal.hbase.load.api;

public interface TaskExecutor<T extends Task> {
    /**
     * Executes given task.
     * @param task executable task
     */
    void execute(T task);

    /**
     * @return class of tasks that this executor can execute.
     */
    Class<T> getTaskClass();
}