package ap2025.hw4;

import java.util.LinkedList;

public class BlockingTaskQueue {
    private final int capacity;

    private final LinkedList<Task> queue = new LinkedList<>();
    private final LinkedList<Waiter> putWaiters = new LinkedList<>();
    private final LinkedList<Waiter> takeWaiters = new LinkedList<>();

    private static final class Waiter {
        final Object lock = new Object();
        boolean signalled = false;
    }


    public BlockingTaskQueue(int capacity) {
        if (capacity <= 0) {
            throw new IllegalArgumentException("Capacity must be positive for the queue.");
        }
        this.capacity = capacity;
    }

    private void signalFirst(LinkedList<Waiter> q) {
        Waiter waiter = null;
        synchronized (this) {
            if (!q.isEmpty()) {
                waiter = q.removeFirst();
            }
        }
        if (waiter != null) {
            synchronized (waiter.lock) {
                waiter.signalled = true;
                waiter.lock.notify();
            }
        } else {
            synchronized (this) {
                this.notifyAll();
            }
        }
    }


    public void put(Task task) throws InterruptedException {
        Waiter waiter = null;
        while (true) {
            synchronized (this) {
                if (queue.size() < capacity) {
                    queue.addLast(task);
                    signalFirst(takeWaiters);
                    return;
                }
                if (waiter == null) {
                    waiter = new Waiter();
                    putWaiters.addLast(waiter);
                }
            }
            synchronized (waiter.lock) {
                while (!waiter.signalled) {
                    waiter.lock.wait();
                }
                waiter.signalled = false;
            }
        }
    }

    public Task take() throws InterruptedException {
        Waiter waiter = null;
        while (true) {
            Task t = null;
            synchronized (this) {
                if (!queue.isEmpty()) {
                    t = queue.removeFirst();
                    signalFirst(putWaiters);
                } else {
                    if (waiter == null) {
                        waiter = new Waiter();
                        takeWaiters.addLast(waiter); // FIFO
                    }
                }
            }
            if (t != null) {
                return t;
            }
            synchronized (waiter.lock) {
                while (!waiter.signalled) {
                    waiter.lock.wait();
                }
                waiter.signalled = false;
            }
        }
    }

    public synchronized Task poll() {
        synchronized (this) {
            if (queue.isEmpty()) {
                return null;
            }
            Task t = queue.removeFirst();
            signalFirst(putWaiters);
            return t;
        }
    }

    public synchronized boolean isEmpty() {
        return queue.isEmpty();
    }

    public synchronized int size() {
        return queue.size();
    }
}
