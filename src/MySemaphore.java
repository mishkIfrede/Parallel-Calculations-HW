import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.LockSupport;

public class MySemaphore {
    private final AtomicInteger permits;
    private final ConcurrentLinkedQueue<Thread> waiters = new ConcurrentLinkedQueue<>(); // добавила очеред для ожидающих

    public MySemaphore(int initialPermits) {
        this.permits = new AtomicInteger(initialPermits);
    }

    public void acquire(int n) {
        if (n <= 0) throw new IllegalArgumentException();

        while (true) {
            int p = permits.get(); // запрашивае разрешение
            if (p - n >= 0 && permits.compareAndSet(p, p - n)) {
                return;
            }
            Thread current = Thread.currentThread();
            waiters.add(current); // добавляем поток в очеред
            try {
                p = permits.get(); // повторно запрашиваем разрешение
                if (p - n >= 0 && permits.compareAndSet(p, p - n)) {
                    return;
                }
                LockSupport.park(this);
            } finally {
                waiters.remove(current); // удаляем регистрацию
            }
        }
    }

    public void release(int n) {
        if (n <= 0) throw new IllegalArgumentException();

        while (true) {
            int p = permits.get();
            if (permits.compareAndSet(p, p + n)) {
                break;
            }
        }
        for (Thread t : waiters) { // будим всех ожидающих
            LockSupport.unpark(t);
        }
    }
    // пример реализации
    public static void main(String[] args) throws InterruptedException {
        MySemaphore sem = new MySemaphore(2); // 2 разрешения
        int threads = 5;
        CountDownLatch done = new CountDownLatch(threads); // задаём отчёт

        for (int i = 1; i <= threads; i++) {
            final int id = i;
            new Thread(() -> {
                try {
                    System.out.println("Поток" + id + " ждёт разрешение...");
                    sem.acquire(1);
                    try {
                        System.out.println("Поток" + id + " вошёл  [" + now() + "]");
                        Thread.sleep(1000); // имитация работы
                        System.out.println("Поток" + id + " вышел  [" + now() + "]");
                    } finally {
                        sem.release(1);
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                } finally {
                    done.countDown();
                }
            }, "Поток" + id).start();
        }

        done.await();
        System.out.println("Все потоки завершились");
    }

    static String now() {
        return java.time.LocalTime.now().toString().substring(0, 12);
    }
}
