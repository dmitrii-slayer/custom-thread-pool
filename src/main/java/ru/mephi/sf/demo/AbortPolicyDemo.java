package ru.mephi.sf.demo;

import ru.mephi.sf.core.CustomRejectedExecutionException;
import ru.mephi.sf.core.CustomThreadFactory;
import ru.mephi.sf.core.CustomThreadPool;
import ru.mephi.sf.core.rejectionhandler.AbortRejectionHandler;
import ru.mephi.sf.demo.task.SimulatedTask;

import java.util.concurrent.TimeUnit;

import static ru.mephi.sf.demo.util.DemoUtil.printLineSeparator;
import static ru.mephi.sf.demo.util.DemoUtil.printSeparatedBlock;

public class AbortPolicyDemo {

    public static void main(String[] args) throws InterruptedException {
        printSeparatedBlock("Демонстрация политики ABORT - бросает исключение");

        System.out.print("""
                Поведение: При переполнении бросает исключение
                Использование: Когда задача не должна быть потеряна,
                но отправитель должен знать о проблеме и решать её сам
                """);
        printLineSeparator();

        CustomThreadPool abortPool = new CustomThreadPool(
                1,           // corePoolSize
                2,                      // maxPoolSize
                1,                      // keepAliveTime
                TimeUnit.SECONDS,
                1,             // queueSize per queue (ОЧЕНЬ МАЛЕНЬКАЯ)
                1,                      // minSpareThreads
                new CustomThreadFactory("AbortPool"),
                new AbortRejectionHandler()
        );

        Thread.sleep(500);
        System.out.println();
        System.out.println("Отправляем 5 задач в пул (core=1, max=2, queueSize=1)");
        System.out.println("Ожидаем: 2 задачи выполняются, 2 в очередях (по 1 на воркера), 1 будет отклонена");
        System.out.println();
        System.out.println("--- Результат ---");

        int rejectedByAbort = 0;
        int acceptedByAbort = 0;

        for (int i = 1; i <= 5; i++) {
            try {
                abortPool.execute(new SimulatedTask(500, "ABORT-Task-" + i));
                acceptedByAbort++;
                System.out.printf("Задача %d ПРИНЯТА%n", i);
            } catch (CustomRejectedExecutionException e) {
                rejectedByAbort++;
                System.out.printf("Задача %d ОТКЛОНЕНА: %s%n", i, e.getMessage());
            }
            Thread.sleep(50);
        }

        Thread.sleep(2000);
        System.out.printf("""
                ИТОГ: Принято=%d, Отклонено=%d%n
                Вывод: При переполнении клиент получает исключение и может
                реализовать свою стратегию (повторить, сохранить, игнорировать)
                """, acceptedByAbort, rejectedByAbort);

        System.out.println("Закрываю пул...");
        abortPool.shutdown();
    }
}
