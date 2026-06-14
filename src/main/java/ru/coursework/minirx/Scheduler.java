package ru.coursework.minirx;

public interface Scheduler {
    void execute(Runnable task);

    void shutdown();
}
