package ru.mephi.sf.demo.task;

import java.util.concurrent.Callable;

public class CallableTask implements Callable<String> {
    private final int taskId;

    public CallableTask(int taskId) {
        this.taskId = taskId;
    }

    @Override
    public String call() throws Exception {
        System.out.printf("[Callable %d] Started on %s%n", taskId, Thread.currentThread().getName());
        Thread.sleep(1000);
        String result = "Result from Callable-" + taskId;
        System.out.printf("[Callable %d] Completed%n", taskId);
        return result;
    }

    @Override
    public String toString() {
        return "Callable-" + taskId;
    }
}
