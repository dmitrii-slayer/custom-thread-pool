package ru.mephi.sf.demo;

import ru.mephi.sf.core.CustomThreadFactory;
import ru.mephi.sf.core.CustomThreadPool;
import ru.mephi.sf.core.rejectionhandler.DiscardRejectionHandler;
import ru.mephi.sf.demo.task.SimulatedTask;

import java.util.concurrent.TimeUnit;

import static ru.mephi.sf.demo.util.DemoUtil.printLineSeparator;
import static ru.mephi.sf.demo.util.DemoUtil.printSeparatedBlock;

public class DiscardPolicyDemo {

    public static void main(String[] args) throws InterruptedException {
        printSeparatedBlock("Демонстрация политики DISCARD - просто игнорирует задачу");

        System.out.print("""
                Поведение: При переполнении задача просто игнорируется
                Использование: Когда потеря задачи допустима (логи, метрики, не критичные уведомления)
                и важна максимальная производительность
                """);
        printLineSeparator();

        CustomThreadPool discardPool = new CustomThreadPool(
                1,           // corePoolSize
                2,                      // maxPoolSize
                1,                      // keepAliveTime
                TimeUnit.SECONDS,
                1,             // queueSize per queue
                1,                      // minSpareThreads
                new CustomThreadFactory("DiscardPool"),
                new DiscardRejectionHandler()
        );

        Thread.sleep(500);
        System.out.println();
        System.out.println("Отправляем 5 задач в пул (core=1, max=2, queueSize=1)");
        System.out.println("Ожидаем: 2 задачи выполняются, 2 в очередях (по 1 на воркера), 1 будет проигнорирована");
        System.out.println("--- Результат ---");

        for (int i = 1; i <= 5; i++) {
            discardPool.execute(new SimulatedTask(500, "DISCARD-Task-" + i));
            System.out.printf("Задача %d отправлена (могла быть проигнорирована без уведомления)%n", i);
            Thread.sleep(50);
        }

        Thread.sleep(2500);
        System.out.println("""
                Вывод: Задачи, которые не поместились, были просто проигнорированы.
                Из логов видно, что выполнено ~4 задачи (2 очереди по 1 + 2 в пуле)
                """);

        System.out.println("Закрываю пул...");
        discardPool.shutdown();
    }
}
