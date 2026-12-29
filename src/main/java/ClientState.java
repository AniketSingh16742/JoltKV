import java.nio.ByteBuffer;
import java.util.*;

public class ClientState {

    boolean fromMaster = false;
    boolean inTransaction = false;
    boolean waitingForAck = false;

    Deque<String[]> transactionQueue = new ArrayDeque<>();
    HashSet<String> watchedKeys = new HashSet<>();

    boolean watchDirty = false;

    ByteBuffer readBuffer = ByteBuffer.allocate(1024);
    ByteBuffer writeBuffer;

    String blockedOn = null;
    long blockedAtNanos = 0;
    long timeoutNanos = 0;

    boolean authenticated = true;
}