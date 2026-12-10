import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;

public class MyPromise<T> {
    private final MyFuture<T> future = new MyFuture<>();
    private final AtomicBoolean completed = new AtomicBoolean(false);

// возвращает ручную реализацию MyFuture<T>
    public MyFuture<T> toFuture() {
        return future;
    }
// попытка записать  результат
    public boolean trySuccess(T value) {
        if (completed.compareAndSet(false, true)) {
            future.complete(value);
            return true;
        }
        return false;
    }

    public void success(T value) {
        if (!trySuccess(value)) {
            throw new IllegalStateException("promise уже завершён!");
        }
    }
// попытка завершить запись с ошибкой
    public boolean tryFailure(Throwable error) {
        if (completed.compareAndSet(false, true)) {
            future.completeExceptionally(error);
            return true;
        }
        return false;
    }

    public void failure(Throwable error) {
        if (!tryFailure(error)) {
            throw new IllegalStateException("promise уже завершён!");
        }
    }
// пример исполнения для promise
    public static void main(String[] args) throws Exception {
        MyPromise<String> promise = new MyPromise<>();
        MyFuture<String> future = promise.toFuture();

        // поток выполняет работу и кладёт результат в promise
        new Thread(() -> {
            try {
                Thread.sleep(1000);
                promise.success("promise успешно завершил работу");
            } catch (InterruptedException e) {
                promise.failure(e);
            }
        }).start();

        // основной поток ждёт появления результата через future.get()
        System.out.println("ожидание результата...");
        System.out.println(future.get());

        // попытка повторного завершения
        System.out.println("повторная запись: " + promise.trySuccess("другое значение promise")); // promise не даст записать это значение
    }
}
