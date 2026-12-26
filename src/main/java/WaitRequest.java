import java.nio.channels.SelectionKey;

public class WaitRequest {
    SelectionKey key;
    int requiredReplicas;
    long targetOffset;
    long deadline;

    WaitRequest(SelectionKey key, int requiredReplicas,
            long targetOffset, long timeout) {

        this.key = key;
        this.requiredReplicas = requiredReplicas;
        this.targetOffset = targetOffset;

        this.deadline = timeout == 0
                ? Long.MAX_VALUE
                : System.nanoTime() + timeout * 1_000_000L;
    }
}
