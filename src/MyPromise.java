import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicReference;

public class MyPromise <T> {
    AtomicReference<T> art = new AtomicReference<>();
    volatile boolean isComplete = false;
    public boolean complete(T t) {
        try {
            return art.compareAndSet(null, t); // sync(art, isComplete)
            synchronized (art) {
                if (art == null) { // + sync()
                    art = (AtomicReference<T>) t;
                }
            }
        } finally {
            this.notifyAll();
        }
    }
    public T get() throws InterruptedException{
        if (art.get() == null) { // isComplete
            synchronized (this) {
                if (art.get() == null) { // isComplete
                    this.wait();
                }
            }
        }
        return art.get();
    }
    public boolean isDone() {
        return art.get() != null;
    }
    public Future<T> toFuture;
}
