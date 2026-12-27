import java.nio.channels.SelectionKey;
import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;

public class BlockingManager {

    private static final byte[] NULL_ARRAY_BYTES = "*-1\r\n".getBytes(StandardCharsets.UTF_8);

    private final CommandHandler commandHandler;
    private final ReplicationManager replicationManager;

    final Map<String, Deque<SelectionKey>> blockedClients = new HashMap<>();
    final List<WaitRequest> waitingClients = new ArrayList<>();// to store waiting clinents for wait command

    public BlockingManager(CommandHandler commandHandler, ReplicationManager replicationManager) {
        this.commandHandler = commandHandler;
        this.replicationManager = replicationManager;
    }

    // blockedClient method
    public void blockClient(SelectionKey key, String listName, double timeout) {
        ClientState state = (ClientState) key.attachment();
        state.blockedOn = listName;
        state.blockedAtNanos = System.nanoTime();
        state.timeoutNanos = timeout == 0 ? 0 : (long) Math.ceil(timeout * 1_000_000_000.0);
        blockedClients.computeIfAbsent(listName, ignored -> new ArrayDeque<>()).addLast(key);
    }

    // blockWaitClient()
    // We can keep reading incoming data into the buffer while preventing
    // command execution, just like your existing BLPOP implementation.
    // This also allows the server to detect client disconnections.
    public void blockWaitClient(SelectionKey key, int required, long timeout) {
        ClientState state = (ClientState) key.attachment();
        state.waitingForAck = true;
        WaitRequest request = new WaitRequest(
                key, required, replicationManager.lastWriteOffset, timeout);
        waitingClients.add(request);
    }

    public void removeClient(SelectionKey key) {
        ClientState state = (ClientState) key.attachment();
        if (state != null) {
            if (state.blockedOn != null) {
                Deque<SelectionKey> waiting = blockedClients.get(state.blockedOn);
                if (waiting != null) {
                    waiting.remove(key);
                    if (waiting.isEmpty()) {
                        blockedClients.remove(state.blockedOn);
                    }
                }
                state.blockedOn = null;
                state.timeoutNanos = 0;
            }
            state.waitingForAck = false;
        }
        waitingClients.removeIf(req -> req.key == key);
    }

    // checkTimeouts()
    // check timeouts
    public long checkTimeouts() {
        long now = System.nanoTime();
        long minRemaining = Long.MAX_VALUE;
        boolean hasTimedClient = false;
        Iterator<Map.Entry<String, Deque<SelectionKey>>> mapIterator = blockedClients.entrySet().iterator();

        while (mapIterator.hasNext()) {
            Map.Entry<String, Deque<SelectionKey>> entry = mapIterator.next();
            Deque<SelectionKey> waiting = entry.getValue();
            Iterator<SelectionKey> clientIterator = waiting.iterator();
            while (clientIterator.hasNext()) {
                SelectionKey key = clientIterator.next();
                // Remove disconnected clients
                if (!key.isValid()) {
                    clientIterator.remove();
                    continue;
                }
                ClientState state = (ClientState) key.attachment();
                // Ignore indefinitely blocked clients
                if (state.timeoutNanos == 0) {
                    continue;
                }
                long elapsed = now - state.blockedAtNanos;
                long remaining = state.timeoutNanos - elapsed;
                // Timeout has expired
                if (remaining <= 0) {
                    clientIterator.remove();
                    state.blockedOn = null;
                    state.timeoutNanos = 0;
                    ClientManager.queueResponse(key, NULL_ARRAY_BYTES);
                } else {
                    hasTimedClient = true;
                    minRemaining = Math.min(minRemaining, remaining);
                }
            }
            // Remove empty waiting queues
            if (waiting.isEmpty()) {
                mapIterator.remove();
            }
        }
        // No finite timeout exists
        if (!hasTimedClient) {
            return 0;
        }
        // Convert nanoseconds to milliseconds, rounding upwards
        return 1 + (minRemaining - 1) / 1_000_000;
    }

    // checkWaitingClients()
    // This method does three things.
    // - Checks whether sufficient replicas have acknowledged the write.
    // - Checks whether the timeout has expired.
    // - Returns the nearest remaining timeout for selector.select().
    public long checkWaitingClients() {
        long now = System.nanoTime();
        long minRemaining = Long.MAX_VALUE;
        Iterator<WaitRequest> iterator = waitingClients.iterator();

        while (iterator.hasNext()) {
            WaitRequest request = iterator.next();
            SelectionKey key = request.key;

            if (!key.isValid()) {
                iterator.remove();
                continue;
            }

            int count = replicationManager.countAcknowledgedReplicas(request.targetOffset);
            boolean completed = count >= request.requiredReplicas;
            boolean expired = request.deadline != Long.MAX_VALUE && now >= request.deadline;

            if (completed || expired) {
                ClientState state = (ClientState) key.attachment();
                state.waitingForAck = false;
                String response = ":" + count + "\r\n";
                ClientManager.queueResponse(key, response.getBytes(StandardCharsets.UTF_8));
                iterator.remove();
            } else if (request.deadline != Long.MAX_VALUE) {
                long remaining = request.deadline - now;
                minRemaining = Math.min(minRemaining, remaining);
            }
        }

        if (minRemaining == Long.MAX_VALUE) {
            return 0;
        }
        return Math.max(1, (minRemaining + 999_999L) / 1_000_000L);
    }

    // Methods to unblock clients after LPUSH/RPUSH
    // method for unblocking blocked clients
    public void serveBlockedClients(String listName, boolean replicateAsMaster) {
        checkTimeouts();
        Deque<SelectionKey> waiting = blockedClients.get(listName);
        if (waiting == null) {
            return;
        }
        while (!waiting.isEmpty()) {
            // Get the oldest waiting client
            SelectionKey clientKey = waiting.peekFirst();
            // Remove invalid/disconnected clients
            if (!clientKey.isValid()) {
                waiting.removeFirst();
                continue;
            }
            ClientState state = (ClientState) clientKey.attachment();
            if (!listName.equals(state.blockedOn)) {
                waiting.removeFirst();
                continue;
            }
            // Try to pop an element from the list
            String response = commandHandler.popForBlpop(listName);
            // No more elements available
            if (response == null) {
                break;
            }
            // Remove the client from the waiting queue
            waiting.removeFirst();
            // Mark the client as unblocked
            state.blockedOn = null;
            state.timeoutNanos = 0;
            // Schedule the response for this client
            ClientManager.queueResponse(clientKey, response.getBytes(StandardCharsets.UTF_8));
            if (replicateAsMaster) {
                replicationManager.propagateCommand(new String[] { "LPOP", listName });
            }
        }
        if (waiting.isEmpty()) {
            blockedClients.remove(listName);
        }
    }

    public long getNextTimeout() {
        long blpopTimeout = checkTimeouts();
        long replicaTimeout = checkWaitingClients();

        if (blpopTimeout == 0) {
            return replicaTimeout;
        }
        if (replicaTimeout == 0) {
            return blpopTimeout;
        }
        return Math.min(blpopTimeout, replicaTimeout);
    }
}
