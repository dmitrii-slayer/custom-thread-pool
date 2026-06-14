package ru.mephi.sf.core;

public interface RejectedExecutionHandler {
    void rejectedExecution(Runnable task, CustomThreadPool executor);
}
