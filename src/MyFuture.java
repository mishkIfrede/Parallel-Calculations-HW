import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.function.Function; // R apply(T t)

public class MyFuture<T> {
    private T result;
    private Throwable exception;
    private boolean isDone = false;

    public MyFuture() {} // конструктор (для промиса)
    // список коллбэков, ожидающих завершения
    private final List<Callback<T>> callbacks = new ArrayList<>();

    @FunctionalInterface
    private interface Callback<T> {
        void onComplete(T value, Throwable ex);
    }
// запуск задачи в новом потоке
    public static <T> MyFuture<T> submit(Callable<T> task) {
        MyFuture<T> future = new MyFuture<>();
        new Thread(() -> {
            try {
                future.complete(task.call());
            } catch (Throwable e) {
                future.completeExceptionally(e);
            }
        }).start();
        return future;
    }
// успешное завершение задачи
    public void complete(T value) {
        List<Callback<T>> toNotify;
        synchronized (this) {
            if (isDone) return;
            this.result = value;
            this.isDone = true;
            toNotify = new ArrayList<>(callbacks);
            callbacks.clear();
            notifyAll(); // пробуждение всех ждущих потоков
        }
        // вызов колбэков
        for (Callback<T> cb : toNotify) {
            cb.onComplete(value, null);
        }
    }
// завершение с ошибкой
    public void completeExceptionally(Throwable ex) {
        List<Callback<T>> toNotify;
        synchronized (this) {
            if (isDone) return;
            this.exception = ex;
            this.isDone = true;
            toNotify = new ArrayList<>(callbacks);
            callbacks.clear();
            notifyAll(); // пробуждение всех ждущих потоков
        }
        for (Callback<T> cb : toNotify) {
            cb.onComplete(null, ex);
        }
    }

    // регистрация коллбэка
    private void onComplete(Callback<T> callback) {
        boolean runNow = false;
        T res = null;
        Throwable ex = null;

        synchronized (this) {
            if (isDone) { // если future уже завершена, запускаем сразу
                runNow = true;
                res = this.result;
                ex = this.exception;
            } else { // иначе - добавляем в очередь
                callbacks.add(callback);
            }
        }

        if (runNow) {
            callback.onComplete(res, ex);
        }
    }

    // преобразование результата T -> R
    public <R> MyFuture<R> map(Function<? super T, ? extends R> mapper) {
        MyFuture<R> next = new MyFuture<>();
        this.onComplete((value, ex) -> {
            if (ex != null) {
                next.completeExceptionally(ex);
                return;
            }
            try {
                next.complete(mapper.apply(value)); //  применяем функцию
            } catch (Throwable t) {
                next.completeExceptionally(t);
            }
        });
        return next;
    }

    // преобразование результата в другую Future: T -> SimpleFuture<R>
    public <R> MyFuture<R> flatMap(Function<? super T, ? extends MyFuture<R>> mapper) {
        MyFuture<R> next = new MyFuture<>();
        this.onComplete((value, ex) -> {
            if (ex != null) {
                next.completeExceptionally(ex);
                return;
            }
            try {
                MyFuture<R> innerFuture = mapper.apply(value);
                innerFuture.onComplete((innerValue, innerEx) -> {
                    if (innerEx != null) {
                        next.completeExceptionally(innerEx);
                    } else {
                        next.complete(innerValue);
                    }
                });
            } catch (Throwable t) {
                next.completeExceptionally(t);
            }
        });
        return next;
    }
// блокирующее ожидание результата
    public synchronized T get() throws InterruptedException, ExecutionException {
        while (!isDone) {
            wait();
        }
        if (exception != null) {
            throw new ExecutionException(exception);
        }
        return result;
    }

    public synchronized boolean isDone() {
        return isDone;
    }
// пример исполнения для future
    public static void main(String[] args) throws Exception {
        MyFuture<String> future = MyFuture.submit(() -> {
            Thread.sleep(1000);
            return "future успешно исполнен";
        });

        System.out.println("ожидание результата...");
        System.out.println("результат: " + future.get());
    }

}