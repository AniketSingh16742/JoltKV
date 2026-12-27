import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.SelectionKey;

public class ClientManager {

    private final ReplicationManager replicationManager;
    private final BlockingManager blockingManager;
    private final CommandHandler commandHandler;

    public ClientManager(
            ReplicationManager replicationManager,
            BlockingManager blockingManager,
            CommandHandler commandHandler) {
        this.replicationManager = replicationManager;
        this.blockingManager = blockingManager;
        this.commandHandler = commandHandler;
    }

    // Close Clients
    public void closeClient(SelectionKey key) {
        ClientState state = (ClientState) key.attachment();
        if (state != null) {
            commandHandler.clearWatchState(state);
        }
        replicationManager.removeReplica(key);
        blockingManager.removeClient(key);

        key.cancel();

        try {
            key.channel().close();
        } catch (IOException e) {
            System.err.println("Close error: " + e.getMessage());
        }

        System.out.println("Client disconnected");
    }

    // queue response for blpop command
    public static void queueResponse(SelectionKey key, byte[] response) {
        if (!key.isValid() || response.length == 0) {
            return;
        }
        ClientState state = (ClientState) key.attachment();
        if (state.writeBuffer == null || !state.writeBuffer.hasRemaining()) {
            state.writeBuffer = ByteBuffer.wrap(response);
        } else {
            // Preserve any existing unsent response
            ByteBuffer newBuffer = ByteBuffer.allocate(state.writeBuffer.remaining() + response.length);
            newBuffer.put(state.writeBuffer);
            newBuffer.put(response);
            newBuffer.flip();
            state.writeBuffer = newBuffer;
        }
        key.interestOps(SelectionKey.OP_WRITE);
    }
}
