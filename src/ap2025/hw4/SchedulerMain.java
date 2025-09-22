package ap2025.hw4;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class SchedulerMain {
    public static final Object globalTaskNotificationLock = new Object();

    public static void main(String[] args) {
        Map<Priority, BlockingTaskQueue> queues = new HashMap<>();
        for (Priority p : Priority.values()) {
            queues.put(p, new BlockingTaskQueue(5));
        }

        List<Thread> threads = new ArrayList<>();
        List<TaskProducer> producers = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            TaskProducer p = new TaskProducer(queues, i, 5);
            Thread pt = new Thread(p, "Producer-" + i);
            producers.add(p);
            threads.add(pt);
        }

        List<TaskConsumer> consumers = new ArrayList<>();
        for (int i = 0; i < 3; i++) {
            TaskConsumer c = new TaskConsumer(queues, i);
            Thread ct = new Thread(c, "Consumer-" + i);
            consumers.add(c);
            threads.add(ct);
        }

        for (Thread t : threads) {
            t.start();
        }

        try {
            Thread.sleep(100);
        } catch (InterruptedException e) {
            throw new RuntimeException(e);
        }

        for (TaskProducer p : producers) {
            p.requestShutdown();
        }

        for (TaskConsumer c : consumers) {
            c.signalShutdown();
        }

        synchronized (globalTaskNotificationLock) {
            globalTaskNotificationLock.notifyAll();
        }

        for (Thread t : threads) {
            try {
                t.join();
            } catch (InterruptedException e) {
                throw new RuntimeException(e);
            }
        }

        System.out.println("All threads have finished. Shutting down.");
    }
}
