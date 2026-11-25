public class CyclicBarrier {
    private final int parties; // кол-во потококв, которым необходимо достичь барер
    private int count; // счётчик до ломания барьера
    private final Runnable barrierAction; // действие при ломании барьера

    private static class Generation { // объектпоколение для восстановления барьера
        boolean broken = false;
    }
    private Generation generation = new Generation();

    public CyclicBarrier(int parties, Runnable barrierAction) {
        if (parties <= 0) {
            throw new IllegalArgumentException("Parties must be > 0");
        }
        this.parties = parties;
        this.count = parties;
        this.barrierAction = barrierAction;
    }

    public CyclicBarrier(int parties) {
        this(parties, null);
    }

    public synchronized void await() throws InterruptedException { // sync-секция для ожидания потоков
        final Generation g = generation;
        if (g.broken) {
            throw new IllegalStateException("Barrier is broken");
        }
        // Если поток был прерван до входа в ожидание — ломаем барьер
        if (Thread.interrupted()) {
            breakBarrier();
            throw new InterruptedException();
        }
        count--;
        // если текущий поток пришел последним
        if (count == 0) {
            try {
                if (barrierAction != null) {
                    barrierAction.run();
                }
                nextGeneration(); // сбрасываем барьер для нового цикла
                return;
            } catch (Throwable ex) {
                breakBarrier();
                throw ex;
            }
        }
        while (true) { // ожидаем осталные потоки в цикле
            try {
                wait();
            } catch (InterruptedException ie) {
                if (g == generation && !g.broken) {
                    breakBarrier();
                    throw ie;
                } else {
                    Thread.currentThread().interrupt();  // если барьер уже сработал или сломан другим потоком — сохраняем флаг прерывания
                }
            }
            if (g.broken) {
                throw new IllegalStateException("Barrier is broken");
            }
            // если поколение сменилось, значит последний поток пришел и разбудил всех
            if (g != generation) {
                return;
            }
        }
    }
    private void nextGeneration() {
        notifyAll(); // новый цикл - будим всехх ждущих
        count = parties;
        generation = new Generation();
    }
    private void breakBarrier() {
        generation.broken = true;
        count = parties;
        notifyAll(); // барьер сломан - будим всех ждущих
    }

    public static void main(String[] args) {
        int threadsCount = 3;
        CyclicBarrier barrier = new CyclicBarrier(threadsCount, () ->
                System.out.println("--- Все потоки достигли барьера! Переходим к следующему этапу ---")
        );

        for (int i = 0; i < threadsCount; i++) {
            final int id = i + 1;
            new Thread(() -> {
                try {
                    System.out.println("Поток " + id + " выполняет этап 1");
                    Thread.sleep(id * 500L);
                    barrier.await();

                    System.out.println("Поток " + id + " выполняет этап 2");
                    Thread.sleep(id * 500L);
                    barrier.await();

                    System.out.println("Поток " + id + " завершил работу");
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }).start();
        }
    }
}