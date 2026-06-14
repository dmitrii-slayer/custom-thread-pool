package ru.mephi.sf.demo.task;

public class SimulatedTask implements Runnable {
    private final long durationMs;
    private final String name;

    public SimulatedTask(long durationMs, String name) {
        this.durationMs = durationMs;
        this.name = name;
    }

    public SimulatedTask(int number, long durationMs) {
        this.name = "Task-" + number;
        this.durationMs = durationMs;
    }

    @Override
    public void run() {
        System.out.printf("[Task %s] Started on %s%n", name, Thread.currentThread().getName());
        try {
            Thread.sleep(durationMs);
            System.out.printf("[Task %s] Completed%n", name);
        } catch (InterruptedException e) {
            System.out.printf("[Task %s] Interrupted!%n", name);
            Thread.currentThread().interrupt();
        }
    }

    @Override
    public String toString() {
        return name;
    }
}
