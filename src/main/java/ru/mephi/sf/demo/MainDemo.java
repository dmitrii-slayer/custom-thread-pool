package ru.mephi.sf.demo;

import ru.mephi.sf.core.CustomRejectedExecutionException;
import ru.mephi.sf.core.CustomThreadFactory;
import ru.mephi.sf.core.CustomThreadPool;
import ru.mephi.sf.core.rejectionhandler.AbortRejectionHandler;
import ru.mephi.sf.demo.task.CallableTask;
import ru.mephi.sf.demo.task.SimulatedTask;

import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;

import static ru.mephi.sf.demo.util.DemoUtil.printSeparatedBlock;

public class MainDemo {

    private static final AtomicInteger TASK_COUNTER = new AtomicInteger(0);

    public static void main(String[] args) throws InterruptedException, ExecutionException, TimeoutException {
        printSeparatedBlock("Демо CustomThreadPool");

        CustomThreadPool pool = new CustomThreadPool(
                2, 4, 2, TimeUnit.SECONDS, 2, 2,
                new CustomThreadFactory(),
                new AbortRejectionHandler()
        );

        Thread.sleep(500);

        // тест 1: execute
        printSeparatedBlock("[Test 1] Normal execution...");
        for (int i = 0; i < 4; i++) {
            pool.execute(new SimulatedTask(TASK_COUNTER.incrementAndGet(), 300));
            Thread.sleep(100);
        }

        Thread.sleep(2000);

        // тест 2: submit
        printSeparatedBlock("[Test 2] Callable tasks...");
        Future<String> f1 = pool.submit(new CallableTask(1));
        Future<String> f2 = pool.submit(new CallableTask(2));

        System.out.println("Result 1: " + f1.get(3, TimeUnit.SECONDS));
        System.out.println("Result 2: " + f2.get(3, TimeUnit.SECONDS));

        // тест 3: shutdown - не принимаем новые задачи
        printSeparatedBlock("[Test 3] Shutdown test...");
        pool.shutdown();
        System.out.println("shutdown() called");

        // эта задача должна быть отклонена
        try {
            pool.execute(new SimulatedTask(TASK_COUNTER.incrementAndGet(), 100));
            System.out.println("ERROR: Task was accepted after shutdown!");
        } catch (CustomRejectedExecutionException e) {
            System.out.println("SUCCESS: Task correctly rejected after shutdown");
        }

        Thread.sleep(2000);
        System.out.printf("Final: Workers=%d, Queued=%d%n",
                pool.getTotalWorkers(), pool.getTotalQueueSize());

        // тест 4: shutdownNow
        printSeparatedBlock("[Test 4] shutdownNow test...");
        CustomThreadPool pool2 = new CustomThreadPool(
                1, 2, 1, TimeUnit.SECONDS, 1, 1,
                new CustomThreadFactory(),
                new AbortRejectionHandler()
        );

        for (int i = 0; i < 3; i++) {
            final int id = i;
            pool2.execute(() -> {
                System.out.printf("[Long %d] Started%n", id);
                try {
                    Thread.sleep(3000);
                    System.out.printf("[Long %d] Completed%n", id);
                } catch (InterruptedException e) {
                    System.out.printf("[Long %d] Interrupted%n", id);
                }
            });
        }

        Thread.sleep(500);
        System.out.println("Calling shutdownNow()...");
        pool2.shutdownNow();

        Thread.sleep(1000);
        System.out.printf("After shutdownNow: Workers=%d, Queued=%d%n",
                pool2.getTotalWorkers(), pool2.getTotalQueueSize());

        System.out.println();
        printSeparatedBlock("Демо завершено");
    }
}
