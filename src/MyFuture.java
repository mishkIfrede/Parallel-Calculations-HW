import java.util.Optional;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;

case class MyFuture <+T>(futureValue: () => T) {
    fv = () -> (return T);
    private ExecutorService executor;
    public Optional<T> get() {}
    public Future<T> map () { // apply
        return Future(f(fv));
    }
    public Future<T> flatMap () {} // then compose async
}
/* 
              *
   /\  *  /\
   /\     /\
   /\     /\  *
 * ||     ||
________________
 */
