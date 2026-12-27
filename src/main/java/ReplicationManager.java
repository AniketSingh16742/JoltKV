import java.nio.channels.SelectionKey;
import java.util.Base64;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

public class ReplicationManager {

    public static final String MASTER_REPL_ID = "8371b4fb1155b71f4a04d3e1bc3e18c4a990aeeb";
    public static final byte[] EMPTY_RDB = Base64.getDecoder().decode(
            "UkVESVMwMDEx+glyZWRpcy12ZXIFNy4yLjD6CnJlZGlzLWJpdHPAQPoFY3RpbWXCbQi8ZfoIdXNlZC1tZW3CsMQQAPoIYW9mLWJhc2XAAP/wbjv+wP9aog==");

    public long masterReplOffset = 0;
    public long replicaOffset = 0;

    long lastWriteOffset = 0;// offset immediately after the last write
    long lastGetAckOffset = -1;// write offset for which getAck was last requested

    final Set<SelectionKey> replicaKeys = new HashSet<>();
    final Map<SelectionKey, Long> replicaAckOffsets = new HashMap<>();

    public int getReplicaCount() {
        return replicaKeys.size();
    }

    public void addReplica(SelectionKey key) {
        replicaKeys.add(key);
        replicaAckOffsets.put(key, 0L);
    }

    public void removeReplica(SelectionKey key) {
        replicaKeys.remove(key);
        replicaAckOffsets.remove(key);
    }

    public boolean isReplica(SelectionKey key) {
        return replicaKeys.contains(key);
    }

    public int countAcknowledgedReplicas(long offset) {
        int count = 0;
        for (SelectionKey key : replicaKeys) {
            if (!key.isValid()) {
                continue;
            }
            long ack = replicaAckOffsets.getOrDefault(key, 0L);
            if (ack >= offset) {
                count++;
            }
        }
        return count;
    }

    // propagateCommand()
    // method to propagate commands to the slave
    public void propagateCommand(String[] tokens) {
        byte[] command = RESPEncoder.encodeCommand(tokens);
        masterReplOffset += command.length;
        lastWriteOffset = masterReplOffset;

        for (SelectionKey key : replicaKeys) {
            if (key.isValid()) {
                ClientManager.queueResponse(key, command);
            }
        }
    }

    // sendGetAck()
    // method to get acknowledgement from the slaves
    public void sendGetAck() {
        if (replicaKeys.isEmpty()) {
            return;
        }
        String[] tokens = { "REPLCONF", "GETACK", "*" };
        byte[] command = RESPEncoder.encodeCommand(tokens);

        for (SelectionKey key : replicaKeys) {
            if (key.isValid()) {
                ClientManager.queueResponse(key, command);
            }
        }
        masterReplOffset += command.length;
        lastGetAckOffset = lastWriteOffset;
    }

    // handleAck()
    // method to handle ack for wait command
    public void handleAck(SelectionKey key, String[] tokens) {
        if (!replicaKeys.contains(key)) {
            return;
        }
        try {
            long offset = Long.parseLong(tokens[2]);
            // Math::max ensures an older ACK cannot decrease a replica's recorded offset.
            replicaAckOffsets.merge(key, offset, Math::max);
        } catch (NumberFormatException ignored) {
            // Ignore malformed ACK offsets
        }
    }

    // isWriteCommand()
    // method to identify the write command we only send write commands to slave
    public static boolean isWriteCommand(String command) {
        return switch (command.toUpperCase()) {
            case "SET", "INCR", "LPUSH", "RPUSH", "LPOP" -> true;
            default -> false;
        };
    }
}
