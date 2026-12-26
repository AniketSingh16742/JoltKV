import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.HashMap;
import java.util.List;
import java.util.*;

public class CommandHandler {

    static class RedisValue {
        String value;
        long expTime;

        RedisValue(String value, long expTime) {
            this.value = value;
            this.expTime = expTime;
        }

        boolean isExpired() {
            return expTime != -1 &&
                    System.currentTimeMillis() >= expTime;
        }
    }

    private static final HashMap<String, RedisValue> map = new HashMap<>();
    private static final HashMap<String, Deque<String>> listkey = new HashMap<>();
    private static final HashMap<String, Set<Main.ClientState>> watchers = new HashMap<>();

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
        return "*2\r\n"
                + "$" + k.getBytes(StandardCharsets.UTF_8).length
                + "\r\n" + k + "\r\n"
                + "$" + element.getBytes(StandardCharsets.UTF_8).length
                + "\r\n" + element + "\r\n";
    }

    // method to mark the clients dirty
    private void markKeyModified(String key) {
        Set<Main.ClientState> clients = watchers.get(key);
        if (clients == null) {
            return;
        }
        for (Main.ClientState client : clients) {
            client.watchDirty = true;
        }
    }

    // method to clear watch state
    public void clearWatchState(Main.ClientState state) {
        for (String key : state.watchedKeys) {
            Set<Main.ClientState> clients = watchers.get(key);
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

    public String handle(String[] tokens, Main.ClientState state) {
        if (tokens == null || tokens.length == 0) {
            return "-ERR empty command\r\n";
        }
        String command = tokens[0].toUpperCase();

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
                response.append(handle(cmd, state));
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
                yield "$" + tokens[1].getBytes(StandardCharsets.UTF_8).length + "\r\n" + tokens[1] + "\r\n";
            }

            // SET command
            case "SET" -> {
                if (tokens.length == 5) {
                    if (tokens[3].equalsIgnoreCase("EX")) {
                        String k = tokens[1];
                        RedisValue val = new RedisValue(tokens[2], System.currentTimeMillis() +
                                Long.parseLong(tokens[4]) * 1000L);

                        map.put(k, val);
                        markKeyModified(k);
                        yield "+OK\r\n";
                    } else if (tokens[3].equalsIgnoreCase("PX")) {
                        String k = tokens[1];
                        RedisValue val = new RedisValue(tokens[2], System.currentTimeMillis() +
                                Long.parseLong(tokens[4]));

                        map.put(k, val);
                        markKeyModified(k);
                        yield "+OK\r\n";
                    } else {
                        yield "-ERR this argument is not supported with 'SET' command\r\n";
                    }
                }
                if (tokens.length != 3) {
                    yield "-ERR wrong number of arguments for 'SET' command\r\n";
                }
                String k = tokens[1];
                RedisValue val = new RedisValue(tokens[2], -1);
                map.put(k, val);
                markKeyModified(k);
                yield "+OK\r\n";
            }

            // GET command
            case "GET" -> {
                if (tokens.length != 2) {
                    yield "-ERR wrong number of arguments for 'GET' command\r\n";
                }
                String k = tokens[1];

                if (!map.containsKey(k)) {
                    yield "$-1\r\n";
                }
                if (map.get(k).isExpired()) {
                    map.remove(k);
                    yield "$-1\r\n";
                }
                yield "$" + map.get(k).value.getBytes(StandardCharsets.UTF_8).length + "\r\n" + map.get(k).value
                        + "\r\n";
            }

            // RPUSH command
            case "RPUSH" -> {
                if (tokens.length < 3) {
                    yield "-ERR Wrong number of arguments for 'RPUSH' command\r\n";
                }
                int len = tokens.length;
                if (!listkey.containsKey(tokens[1])) {
                    listkey.put(tokens[1], new ArrayDeque<>());
                }
                for (int i = 2; i < len; i++) {
                    listkey.get(tokens[1]).add(tokens[i]);
                }
                markKeyModified(tokens[1]);
                yield ":" + listkey.get(tokens[1]).size() + "\r\n";
            }

            // Lrange command
            case "LRANGE" -> {
                if (tokens.length != 4) {
                    yield "-ERR Wrong number of arguments for 'LRANGE' command\r\n";
                }
                if (!listkey.containsKey(tokens[1])) {
                    yield "*0\r\n";
                }
                int st = Integer.parseInt(tokens[2]);
                int end = Integer.parseInt(tokens[3]);
                if (st < 0) {
                    st = listkey.get(tokens[1]).size() + st;
                    if (st < 0) {
                        st = 0;
                    }
                }
                if (end < 0) {
                    end = listkey.get(tokens[1]).size() + end;

                }
                if (st >= listkey.get(tokens[1]).size() || st > end) {
                    yield "*0\r\n";
                }
                String resp = "*" + (Math.min(end, listkey.get(tokens[1]).size() - 1) - st + 1) + "\r\n";
                int i = 0;
                for (String s : listkey.get(tokens[1])) {
                    if (i > end) {
                        break;
                    }
                    if (i >= st) {
                        resp += "$" + s.length() + "\r\n" + s
                                + "\r\n";
                    }
                    i++;
                }
                yield resp;
            }

            // Lpush command
            case "LPUSH" -> {
                if (tokens.length < 3) {
                    yield "-ERR Wrong number of arguments for 'LPUSH' command\r\n";
                }
                int len = tokens.length;
                if (!listkey.containsKey(tokens[1])) {
                    listkey.put(tokens[1], new ArrayDeque<>());
                }
                for (int i = 2; i < len; i++) {
                    listkey.get(tokens[1]).addFirst(tokens[i]);
                }
                markKeyModified(tokens[1]);
                yield ":" + listkey.get(tokens[1]).size() + "\r\n";
            }

            // Llen command
            case "LLEN" -> {
                if (tokens.length != 2) {
                    yield "-ERR Wrong number of arguments for 'LLEN' command\r\n";
                }
                if (!listkey.containsKey(tokens[1])) {
                    yield ":0\r\n";
                }
                yield ":" + listkey.get(tokens[1]).size() + "\r\n";
            }

            // Lpop command
            case "LPOP" -> {
                if (tokens.length < 2 || tokens.length > 3) {
                    yield "-ERR Wrong number of arguments for 'LPOP' command\r\n";
                }
                if (!listkey.containsKey(tokens[1]) || listkey.get(tokens[1]).size() == 0) {
                    yield "$-1\r\n";
                }
                if (tokens.length > 2) {
                    int n = Integer.parseInt(tokens[2]);
                    if (n < 0) {
                        yield "-ERR value is out of range\r\n";
                    }
                    int count = Math.min(n, listkey.get(tokens[1]).size());
                    String res = "*" + count + "\r\n";
                    while (n != 0 && !listkey.get(tokens[1]).isEmpty()) {
                        String s = listkey.get(tokens[1]).pop();
                        res += "$" + s.length() + "\r\n" + s + "\r\n";
                        n--;
                    }
                    if (count > 0) {
                        markKeyModified(tokens[1]);
                    }
                    yield res;
                }
                markKeyModified(tokens[1]);
                String rem = listkey.get(tokens[1]).removeFirst();
                yield "$" + rem.length() + "\r\n" + rem + "\r\n";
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
                yield popForBlpop(tokens[1]);
            }

            // INCR command
            case "INCR" -> {
                if (tokens.length != 2) {
                    yield "-ERR wrong number of arguments for 'INCR' command\r\n";
                }
                if (!map.containsKey(tokens[1])) {
                    String s = "1";
                    RedisValue r = new RedisValue(s, -1);
                    map.put(tokens[1], r);
                    markKeyModified(tokens[1]);
                    yield ":1\r\n";
                }
                String value = map.get(tokens[1]).value;
                for (int i = 0; i < value.length(); i++) {
                    char c = value.charAt(i);
                    boolean isDigit = c >= '0' && c <= '9';
                    boolean isLeadingMinus = i == 0 && c == '-';
                    if (!isDigit && !isLeadingMinus) {
                        yield "-ERR value is not an integer or out of range\r\n";
                    }
                }
                int i = Integer.parseInt(map.get(tokens[1]).value);
                i++;
                String s = "";
                s = s + i;
                RedisValue r = new RedisValue(s, map.get(tokens[1]).expTime);
                markKeyModified(tokens[1]);
                map.put(tokens[1], r);
                yield ":" + i + "\r\n";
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
                    watchers.computeIfAbsent(key, k -> new HashSet<>()).add(state);
                }
                yield "+OK\r\n";
            }

            // unwatch command
            case "UNWATCH" -> {
                state.watchedKeys.clear();
                state.watchDirty = false;
                yield "+OK\r\n";
            }

            // INFO command
            case "INFO" -> {
                String info = "role:" + Main.role + "\r\n"
                        + "master_replid:" + Main.masterReplId + "\r\n"
                        + "master_repl_offset:" + Main.masterReplOffset + "\r\n";
                yield "$" + info.getBytes(StandardCharsets.UTF_8).length + "\r\n" + info + "\r\n";
            }

            // REPLCONF COMMAND
            case "REPLCONF" -> {
                yield "+OK\r\n";
            }

            // PSYNC COMMAND
            case "PSYNC" -> {
                yield "+FULLRESYNC " + Main.masterReplId + " " + Main.masterReplOffset + "\r\n";
            }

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
                if (Main.lastWriteOffset == 0) {
                    yield ":" + Main.getReplicaCount() + "\r\n";
                }
                int count = Main.countAcknowledgedReplicas(Main.lastWriteOffset);
                if (count >= required) {
                    yield ":" + count + "\r\n";
                }
                if (Main.lastGetAckOffset != Main.lastWriteOffset) {
                    Main.sendGetAck();
                }
                yield null;
            }

            default -> "-ERR unknown command\r\n";
        };
    }
}
