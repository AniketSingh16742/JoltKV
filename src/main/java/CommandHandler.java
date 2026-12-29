import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.io.IOException;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.*;

public class CommandHandler {

    private static final String WRONGTYPE_ERROR = "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n";

    static class ExecutedCommand {
        final String[] tokens;
        final String response;

        ExecutedCommand(String[] tokens, String response) {
            this.tokens = tokens;
            this.response = response;
        }
    }

    static class RedisValue {
        String value;
        long expTime;

        RedisValue(String value, long expTime) {
            this.value = value;
            this.expTime = expTime;
        }

        boolean isExpired() {
            return expTime != -1 && System.currentTimeMillis() >= expTime;
        }
    }

    private final ServerConfig config;
    private final ReplicationManager replicationManager;

    private final HashMap<String, RedisValue> map = new HashMap<>();
    private final HashMap<String, Deque<String>> listkey = new HashMap<>();
    private final HashMap<String, Set<ClientState>> watchers = new HashMap<>();

    // Default user ACL properties
    private boolean defaultUserNoPass = true;

    private final Set<String> defaultUserPasswords = new LinkedHashSet<>();

    public CommandHandler(ServerConfig config, ReplicationManager replicationManager) {
        this.config = config;
        this.replicationManager = replicationManager;

        try {
            map.putAll(RDBReader.load(config));
        } catch (IOException e) {
            throw new IllegalArgumentException("Failed to load RDB file", e);
        }
    }

    // a simple getter
    public boolean isDefaultUserNoPass() {
        return defaultUserNoPass;
    }

    // authentication
    private String auth(String[] tokens, ClientState state) {

        if (tokens.length != 3) {
            return "-ERR wrong number of arguments for 'auth' command\r\n";
        }

        String username = tokens[1];
        String password = tokens[2];

        if (!username.equals("default")) {
            return "-WRONGPASS invalid username-password pair or user is disabled.\r\n";
        }

        // If nopass is enabled, any password is accepted
        if (defaultUserNoPass) {
            state.authenticated = true;
            return "+OK\r\n";
        }

        // Calculate SHA-256 hash
        String hash = sha256(password);

        // Verify password
        if (defaultUserPasswords.contains(hash)) {
            state.authenticated = true;
            return "+OK\r\n";
        }

        return "-WRONGPASS invalid username-password pair or user is disabled.\r\n";
    }

    // password hashing and saving SHA-256 hashing
    private String sha256(String password) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            byte[] hash = digest.digest(
                    password.getBytes(StandardCharsets.UTF_8));

            StringBuilder hex = new StringBuilder();
            char[] hexChars = "0123456789abcdef".toCharArray();
            for (byte b : hash) {
                int value = b & 0xFF;
                hex.append(hexChars[value >>> 4]);
                hex.append(hexChars[value & 0x0F]);
            }
            return hex.toString();

        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 not supported", e);
        }
    }

    // acl getuser command implementation
    private String aclGetUser(String username) {

        if (!username.equalsIgnoreCase("default")) {
            return "*-1\r\n";
        }
        StringBuilder response = new StringBuilder();
        // Outer array has four elements
        response.append("*4\r\n");
        // First property: flags
        response.append(bulkString("flags"));
        if (defaultUserNoPass) {
            response.append("*1\r\n");
            response.append(bulkString("nopass"));
        } else {
            response.append("*0\r\n");
        }
        // Second property: passwords
        response.append(bulkString("passwords"));
        response.append("*")
                .append(defaultUserPasswords.size())
                .append("\r\n");

        for (String password : defaultUserPasswords) {
            response.append(bulkString(password));
        }
        return response.toString();
    }

    // implementation of acl setuser command
    private String aclSetUser(String[] tokens) {

        if (tokens.length < 3) {
            return "-ERR wrong number of arguments for 'acl|setuser' command\r\n";
        }
        if (!tokens[2].equalsIgnoreCase("default")) {
            return "-ERR user not found\r\n";
        }
        for (int i = 3; i < tokens.length; i++) {
            String rule = tokens[i];
            // >password means add password
            if (rule.startsWith(">")) {
                String password = rule.substring(1);
                String hash = sha256(password);
                defaultUserPasswords.add(hash);

                // Adding a password removes nopass
                defaultUserNoPass = false;
            }
        }
        return "+OK\r\n";
    }

    private static String bulkString(String value) {
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        return "$" + bytes.length + "\r\n" + value + "\r\n";
    }

    private boolean hasLiveString(String key) {
        RedisValue existing = map.get(key);
        if (existing == null) {
            return false;
        }
        if (existing.isExpired()) {
            map.remove(key);
            return false;
        }
        return true;
    }

    public String popForBlpop(String k) {
        Deque<String> list = listkey.get(k);
        if (list == null || list.isEmpty()) {
            return null;
        }
        String element = list.removeFirst();
        markKeyModified(k);
        if (list.isEmpty()) {
            listkey.remove(k);
        }
        return "*2\r\n" + bulkString(k) + bulkString(element);
    }

    // method to mark the clients dirty
    private void markKeyModified(String key) {
        Set<ClientState> clients = watchers.get(key);
        if (clients == null) {
            return;
        }
        for (ClientState client : clients) {
            client.watchDirty = true;
        }
    }

    // method to clear watch state
    public void clearWatchState(ClientState state) {
        for (String key : state.watchedKeys) {
            Set<ClientState> clients = watchers.get(key);
            if (clients != null) {
                clients.remove(state);
                if (clients.isEmpty()) {
                    watchers.remove(key);
                }
            }
        }
        state.watchedKeys.clear();
        state.watchDirty = false;
    }

    // method to process the commands after config get command
    private String configGet(String[] tokens) {

        if (tokens.length < 3) {
            return "-ERR wrong number of arguments for 'config|get' command\r\n";
        }
        int count = 0;
        // Count the number of RESP array elements
        for (int i = 2; i < tokens.length; i++) {
            String parameter = tokens[i].toLowerCase();
            if (parameter.equals("dir")
                    || parameter.equals("dbfilename")
                    || parameter.equals("appendonly")
                    || parameter.equals("appenddirname")
                    || parameter.equals("appendfilename")
                    || parameter.equals("appendfsync")) {

                count += 2;
            }
        }
        StringBuilder response = new StringBuilder();
        response.append("*").append(count).append("\r\n");

        // Add parameter names and their values
        for (int i = 2; i < tokens.length; i++) {

            String parameter = tokens[i].toLowerCase();
            switch (parameter) {
                case "dir":
                    response.append(bulkString("dir"));
                    response.append(bulkString(config.dir));
                    break;
                case "dbfilename":
                    response.append(bulkString("dbfilename"));
                    response.append(bulkString(config.dbfilename));
                    break;
                // append only file cases
                case "appendonly":
                    response.append(bulkString("appendonly"));
                    response.append(bulkString(config.appendonly));
                    break;

                case "appenddirname":
                    response.append(bulkString("appenddirname"));
                    response.append(bulkString(config.appenddirname));
                    break;

                case "appendfilename":
                    response.append(bulkString("appendfilename"));
                    response.append(bulkString(config.appendfilename));
                    break;

                case "appendfsync":
                    response.append(bulkString("appendfsync"));
                    response.append(bulkString(config.appendfsync));
                    break;
            }
        }
        return response.toString();
    }

    public String handle(String[] tokens, ClientState state) {
        return handle(tokens, state, null);
    }

    public String handle(String[] tokens, ClientState state, List<ExecutedCommand> executedTxCommands) {
        if (tokens == null || tokens.length == 0) {
            return "-ERR empty command\r\n";
        }
        String command = tokens[0].toUpperCase();

        // Reject commands from unauthenticated clients
        if (!state.authenticated && !command.equals("AUTH")) {
            return "-NOAUTH Authentication required.\r\n";
        }

        // MULTI command
        if (command.equals("MULTI")) {
            if (state.inTransaction) {
                return "-ERR MULTI calls can not be nested\r\n";
            }
            state.inTransaction = true;
            return "+OK\r\n";
        }

        // EXEC command
        if (command.equals("EXEC")) {
            if (!state.inTransaction) {
                return "-ERR EXEC without MULTI\r\n";
            }
            state.inTransaction = false;
            // Abort transaction if a watched key was modified
            if (state.watchDirty) {
                state.transactionQueue.clear();
                clearWatchState(state);
                return "*-1\r\n";
            }
            // Transaction can proceed successfully
            clearWatchState(state);
            StringBuilder response = new StringBuilder();
            response.append("*").append(state.transactionQueue.size()).append("\r\n");

            while (!state.transactionQueue.isEmpty()) {
                String[] cmd = state.transactionQueue.pollFirst();
                String cmdResp = handle(cmd, state, null);
                if (cmdResp == null) {
                    // Blocking commands cannot block inside EXEC; resolve immediately
                    if (cmd[0].equalsIgnoreCase("BLPOP")) {
                        cmdResp = "*-1\r\n";
                    } else if (cmd[0].equalsIgnoreCase("WAIT")) {
                        int acks = replicationManager.lastWriteOffset == 0
                                ? replicationManager.getReplicaCount()
                                : replicationManager.countAcknowledgedReplicas(replicationManager.lastWriteOffset);
                        cmdResp = ":" + acks + "\r\n";
                    } else {
                        cmdResp = "-ERR command cannot be executed inside MULTI\r\n";
                    }
                } else if (executedTxCommands != null) {
                    executedTxCommands.add(new ExecutedCommand(cmd, cmdResp));
                }
                response.append(cmdResp);
            }
            return response.toString();
        }

        // DISCARD command
        if (command.equals("DISCARD")) {
            if (!state.inTransaction) {
                return "-ERR DISCARD without MULTI\r\n";
            }
            state.inTransaction = false;
            state.transactionQueue.clear();
            clearWatchState(state);
            return "+OK\r\n";
        }

        // if MULTI command is already given
        if (state.inTransaction && !command.equals("WATCH")) {
            state.transactionQueue.addLast(tokens);
            return "+QUEUED\r\n";
        }

        return switch (command) {
            // PING command
            case "PING" -> "+PONG\r\n";

            // ECHO command
            case "ECHO" -> {
                if (tokens.length != 2) {
                    yield "-ERR wrong number of arguments for 'echo' command\r\n";
                }
                yield bulkString(tokens[1]);
            }

            // SET command
            case "SET" -> {
                long expTime = -1;
                if (tokens.length == 5) {
                    long ttl;
                    try {
                        ttl = Long.parseLong(tokens[4]);
                    } catch (NumberFormatException e) {
                        yield "-ERR value is not an integer or out of range\r\n";
                    }
                    if (ttl <= 0) {
                        yield "-ERR invalid expire time in 'set' command\r\n";
                    }
                    long now = System.currentTimeMillis();
                    try {
                        if (tokens[3].equalsIgnoreCase("EX")) {
                            expTime = Math.addExact(now, Math.multiplyExact(ttl, 1000L));
                        } else if (tokens[3].equalsIgnoreCase("PX")) {
                            expTime = Math.addExact(now, ttl);
                        } else {
                            yield "-ERR this argument is not supported with 'SET' command\r\n";
                        }
                    } catch (ArithmeticException e) {
                        yield "-ERR invalid expire time in 'set' command\r\n";
                    }
                } else if (tokens.length != 3) {
                    yield "-ERR wrong number of arguments for 'SET' command\r\n";
                }
                String k = tokens[1];
                listkey.remove(k);
                map.put(k, new RedisValue(tokens[2], expTime));
                markKeyModified(k);
                yield "+OK\r\n";
            }

            // GET command
            case "GET" -> {
                if (tokens.length != 2) {
                    yield "-ERR wrong number of arguments for 'GET' command\r\n";
                }
                String k = tokens[1];
                if (listkey.containsKey(k)) {
                    yield WRONGTYPE_ERROR;
                }
                if (!hasLiveString(k)) {
                    yield "$-1\r\n";
                }
                yield bulkString(map.get(k).value);
            }

            // RPUSH command
            case "RPUSH" -> {
                if (tokens.length < 3) {
                    yield "-ERR wrong number of arguments for 'RPUSH' command\r\n";
                }
                String k = tokens[1];
                if (hasLiveString(k)) {
                    yield WRONGTYPE_ERROR;
                }
                Deque<String> list = listkey.computeIfAbsent(k, ignored -> new ArrayDeque<>());
                for (int i = 2; i < tokens.length; i++) {
                    list.add(tokens[i]);
                }
                markKeyModified(k);
                yield ":" + list.size() + "\r\n";
            }

            // Lrange command
            case "LRANGE" -> {
                if (tokens.length != 4) {
                    yield "-ERR wrong number of arguments for 'LRANGE' command\r\n";
                }
                String k = tokens[1];
                if (hasLiveString(k)) {
                    yield WRONGTYPE_ERROR;
                }
                Deque<String> list = listkey.get(k);
                if (list == null || list.isEmpty()) {
                    yield "*0\r\n";
                }
                int st;
                int end;
                try {
                    st = Integer.parseInt(tokens[2]);
                    end = Integer.parseInt(tokens[3]);
                } catch (NumberFormatException e) {
                    yield "-ERR value is not an integer or out of range\r\n";
                }
                int size = list.size();
                if (st < 0) {
                    st = Math.max(0, size + st);
                }
                if (end < 0) {
                    end = size + end;
                }
                if (st >= size || st > end) {
                    yield "*0\r\n";
                }
                int clampedEnd = Math.min(end, size - 1);
                StringBuilder resp = new StringBuilder();
                resp.append("*").append(clampedEnd - st + 1).append("\r\n");
                int i = 0;
                for (String s : list) {
                    if (i > clampedEnd) {
                        break;
                    }
                    if (i >= st) {
                        resp.append(bulkString(s));
                    }
                    i++;
                }
                yield resp.toString();
            }

            // Lpush command
            case "LPUSH" -> {
                if (tokens.length < 3) {
                    yield "-ERR wrong number of arguments for 'LPUSH' command\r\n";
                }
                String k = tokens[1];
                if (hasLiveString(k)) {
                    yield WRONGTYPE_ERROR;
                }
                Deque<String> list = listkey.computeIfAbsent(k, ignored -> new ArrayDeque<>());
                for (int i = 2; i < tokens.length; i++) {
                    list.addFirst(tokens[i]);
                }
                markKeyModified(k);
                yield ":" + list.size() + "\r\n";
            }

            // Llen command
            case "LLEN" -> {
                if (tokens.length != 2) {
                    yield "-ERR wrong number of arguments for 'LLEN' command\r\n";
                }
                String k = tokens[1];
                if (hasLiveString(k)) {
                    yield WRONGTYPE_ERROR;
                }
                Deque<String> list = listkey.get(k);
                yield ":" + (list == null ? 0 : list.size()) + "\r\n";
            }

            // Lpop command
            case "LPOP" -> {
                if (tokens.length < 2 || tokens.length > 3) {
                    yield "-ERR wrong number of arguments for 'LPOP' command\r\n";
                }
                String k = tokens[1];
                if (hasLiveString(k)) {
                    yield WRONGTYPE_ERROR;
                }
                if (tokens.length == 3) {
                    int n;
                    try {
                        n = Integer.parseInt(tokens[2]);
                    } catch (NumberFormatException e) {
                        yield "-ERR value is not an integer or out of range\r\n";
                    }
                    if (n < 0) {
                        yield "-ERR value is out of range, must be positive\r\n";
                    }
                    Deque<String> list = listkey.get(k);
                    if (list == null || list.isEmpty()) {
                        yield "*-1\r\n";
                    }
                    int count = Math.min(n, list.size());
                    StringBuilder res = new StringBuilder();
                    res.append("*").append(count).append("\r\n");
                    for (int popped = 0; popped < count; popped++) {
                        res.append(bulkString(list.removeFirst()));
                    }
                    if (count > 0) {
                        markKeyModified(k);
                    }
                    if (list.isEmpty()) {
                        listkey.remove(k);
                    }
                    yield res.toString();
                }
                Deque<String> list = listkey.get(k);
                if (list == null || list.isEmpty()) {
                    yield "$-1\r\n";
                }
                String rem = list.removeFirst();
                markKeyModified(k);
                if (list.isEmpty()) {
                    listkey.remove(k);
                }
                yield bulkString(rem);
            }

            // Blop command
            case "BLPOP" -> {
                if (tokens.length != 3) {
                    yield "-ERR wrong number of arguments for 'blpop' command\r\n";
                }
                double timeout;
                try {
                    timeout = Double.parseDouble(tokens[2]);
                } catch (NumberFormatException e) {
                    yield "-ERR timeout is not a float or out of range\r\n";
                }
                if (!Double.isFinite(timeout) || timeout < 0) {
                    yield "-ERR timeout is not a valid non-negative number\r\n";
                }
                if (hasLiveString(tokens[1])) {
                    yield WRONGTYPE_ERROR;
                }
                yield popForBlpop(tokens[1]);
            }

            // INCR command
            case "INCR" -> {
                if (tokens.length != 2) {
                    yield "-ERR wrong number of arguments for 'INCR' command\r\n";
                }
                String k = tokens[1];
                if (listkey.containsKey(k)) {
                    yield WRONGTYPE_ERROR;
                }
                if (!hasLiveString(k)) {
                    map.put(k, new RedisValue("1", -1));
                    markKeyModified(k);
                    yield ":1\r\n";
                }
                RedisValue existing = map.get(k);
                String value = existing.value;
                if (!isValidIntegerString(value)) {
                    yield "-ERR value is not an integer or out of range\r\n";
                }
                long nextVal;
                try {
                    nextVal = Math.addExact(Long.parseLong(value), 1L);
                } catch (NumberFormatException | ArithmeticException e) {
                    yield "-ERR value is not an integer or out of range\r\n";
                }
                map.put(k, new RedisValue(String.valueOf(nextVal), existing.expTime));
                markKeyModified(k);
                yield ":" + nextVal + "\r\n";
            }

            // watch command
            case "WATCH" -> {
                if (state.inTransaction) {
                    yield "-ERR WATCH inside MULTI is not allowed\r\n";
                }
                if (tokens.length < 2) {
                    yield "-ERR wrong number of arguments for 'WATCH' command\r\n";
                }
                for (int i = 1; i < tokens.length; i++) {
                    String key = tokens[i];
                    state.watchedKeys.add(key);
                    watchers.computeIfAbsent(key, ignored -> new HashSet<>()).add(state);
                }
                yield "+OK\r\n";
            }

            // unwatch command
            case "UNWATCH" -> {
                clearWatchState(state);
                yield "+OK\r\n";
            }

            // INFO command
            case "INFO" -> {
                String info = "role:" + config.role + "\r\n"
                        + "master_replid:" + ReplicationManager.MASTER_REPL_ID + "\r\n"
                        + "master_repl_offset:" + replicationManager.masterReplOffset + "\r\n";
                yield bulkString(info);
            }

            // REPLCONF COMMAND
            case "REPLCONF" -> "+OK\r\n";

            // PSYNC COMMAND
            case "PSYNC" -> "+FULLRESYNC " + ReplicationManager.MASTER_REPL_ID
                    + " " + replicationManager.masterReplOffset + "\r\n";

            // Wait command
            case "WAIT" -> {
                if (tokens.length != 3) {
                    yield "-ERR wrong number of arguments for 'WAIT' command\r\n";
                }
                int required;
                long timeout;
                try {
                    required = Integer.parseInt(tokens[1]);
                    timeout = Long.parseLong(tokens[2]);
                } catch (NumberFormatException e) {
                    yield "-ERR value is not an integer or out of range\r\n";
                }
                if (required < 0 || timeout < 0) {
                    yield "-ERR arguments must be non-negative\r\n";
                }
                if (replicationManager.lastWriteOffset == 0) {
                    yield ":" + replicationManager.getReplicaCount() + "\r\n";
                }
                int count = replicationManager.countAcknowledgedReplicas(replicationManager.lastWriteOffset);
                if (count >= required) {
                    yield ":" + count + "\r\n";
                }
                if (replicationManager.getReplicaCount() > 0
                        && replicationManager.lastGetAckOffset != replicationManager.lastWriteOffset) {
                    replicationManager.sendGetAck();
                }
                yield null;
            }

            // CONFIG command
            case "CONFIG" -> {
                if (tokens.length < 2) {
                    yield "-ERR wrong number of arguments for 'config' command\r\n";
                }
                if (tokens[1].equalsIgnoreCase("GET")) {
                    yield configGet(tokens);
                }
                yield "-ERR unsupported CONFIG subcommand\r\n";
            }

            // KEYS command
            case "KEYS" -> {
                if (tokens.length != 2) {
                    yield "-ERR wrong number of arguments for 'keys' command\r\n";
                }
                if (!tokens[1].equals("*")) {
                    yield "*0\r\n";
                }
                // Remove expired keys
                map.entrySet().removeIf(entry -> entry.getValue().isExpired());
                // Collect all keys
                Set<String> allKeys = new HashSet<>(map.keySet());
                allKeys.addAll(listkey.keySet());
                // Build RESP array
                StringBuilder response = new StringBuilder();
                response.append("*").append(allKeys.size()).append("\r\n");
                for (String key : allKeys) {
                    response.append(bulkString(key));
                }
                yield response.toString();
            }

            // ACL command
            case "ACL" -> {
                // ACL WHOAMI
                if (tokens.length == 2 && tokens[1].equalsIgnoreCase("WHOAMI")) {
                    yield bulkString("default");
                }

                // ACL GETUSER
                if (tokens.length == 3 && tokens[1].equalsIgnoreCase("GETUSER")) {
                    yield aclGetUser(tokens[2]);
                }

                // ACL SETUSER
                if (tokens.length >= 3 && tokens[1].equalsIgnoreCase("SETUSER")) {
                    yield aclSetUser(tokens);
                }

                yield "-ERR unsupported ACL subcommand\r\n";
            }

            // auth command
            case "AUTH" -> auth(tokens, state);

            default -> "-ERR unknown command\r\n";
        };
    }

    private static boolean isValidIntegerString(String value) {
        if (value == null || value.isEmpty()) {
            return false;
        }
        int start = value.charAt(0) == '-' ? 1 : 0;
        if (start == value.length()) {
            return false;
        }
        for (int i = start; i < value.length(); i++) {
            char c = value.charAt(i);
            if (c < '0' || c > '9') {
                return false;
            }
        }
        return true;
    }
}
