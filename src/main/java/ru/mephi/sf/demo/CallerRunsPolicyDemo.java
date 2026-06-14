package ru.mephi.sf.demo;

import ru.mephi.sf.core.CustomRejectedExecutionException;
import ru.mephi.sf.core.CustomThreadFactory;
import ru.mephi.sf.core.CustomThreadPool;
import ru.mephi.sf.core.rejectionhandler.CallerRunsRejectionHandler;
import ru.mephi.sf.demo.task.SimulatedTask;

import java.util.concurrent.TimeUnit;

import static ru.mephi.sf.demo.util.DemoUtil.printLineSeparator;
import static ru.mephi.sf.demo.util.DemoUtil.printSeparatedBlock;

public class CallerRunsPolicyDemo {

    public static void main(String[] args) throws InterruptedException {
        printSeparatedBlock("Демонстрация политики CALLER_RUNS - выполнение в вызывающем потоке");

        System.out.print("""
                Поведение: При переполнении задача выполняется в том потоке,
                который вызвал execute() (например, в main потоке)
                Использование: Когда задача критически важна и не должна
                быть потеряна, даже ценой замедления отправителя
                """);
        printLineSeparator();

        CustomThreadPool callerRunsPool = new CustomThreadPool(
                1,          // corePoolSize
                2,                     // maxPoolSize
                1,                     // keepAliveTime
                TimeUnit.SECONDS,
                1,            // queueSize per queue
                1,                     // minSpareThreads
                new CustomThreadFactory("CallerRunsPool"),
                new CallerRunsRejectionHandler()
        );

        Thread.sleep(500);
        System.out.println();
        System.out.println("Отправляем 5 задач в пул (core=1, max=2, queueSize=1)");
        System.out.println("Ожидаем: 2 задачи в пуле, 2 в очередях (по 1 на воркера), 1 будет выполнена в MAIN потоке");
        System.out.println();
        System.out.println("--- Результат ---");

        int rejectedByCallerRuns = 0;
        int acceptedByCallerRuns = 0;

        for (int i = 1; i <= 5; i++) {
            try {
                callerRunsPool.execute(new SimulatedTask(500, "CALLER_RUNS-Task-" + i));
                acceptedByCallerRuns++;
                System.out.printf("Задача %d ПРИНЯТА (в пул или выполняется в caller)%n", i);
            } catch (CustomRejectedExecutionException e) {
                rejectedByCallerRuns++;
                System.out.printf("Задача %d ОТКЛОНЕНА (не должно случиться с CALLER_RUNS)%n", i);
            }
            Thread.sleep(50);
        }

        Thread.sleep(2500);
        System.out.printf("""
                ИТОГ: Принято/выполнено=%d, Отклонено=%d%n
                Вывод: Ни одна задача не потеряна - переполненные задачи
                выполняются в потоке отправителя (видно по имени потока 'main')
                """, acceptedByCallerRuns, rejectedByCallerRuns
        );

        System.out.println();
        System.out.println("Закрываю пул...");
        callerRunsPool.shutdown();
    }
}
