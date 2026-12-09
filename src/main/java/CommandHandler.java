import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;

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
    private static final HashMap<String, List<String>> listkey = new HashMap<>();

    public String handle(String[] tokens) {
        if (tokens == null || tokens.length == 0) {
            return "-ERR empty command\r\n";
        }
        String command = tokens[0].toUpperCase();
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
                        yield "+OK\r\n";
                    } else if (tokens[3].equalsIgnoreCase("PX")) {
                        String k = tokens[1];
                        RedisValue val = new RedisValue(tokens[2], System.currentTimeMillis() +
                                Long.parseLong(tokens[4]));

                        map.put(k, val);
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

            case "RPUSH" -> {
                if (tokens.length < 3) {
                    yield "-ERR Wrong number of arguments for 'RPUSH' command\r\n";
                }
                int len = tokens.length;
                if (!listkey.containsKey(tokens[1])) {
                    listkey.put(tokens[1], new ArrayList<>());
                }
                for (int i = 2; i < len; i++) {
                    listkey.get(tokens[1]).add(tokens[i]);
                }

                yield ":" + listkey.get(tokens[1]).size() + "\r\n";
            }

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
                for (int i = st; i <= end; i++) {
                    if (listkey.get(tokens[1]).size() == i) {
                        break;
                    }
                    resp += "$" + listkey.get(tokens[1]).get(i).length() + "\r\n" + listkey.get(tokens[1]).get(i)
                            + "\r\n";
                }
                yield resp;
            }

            default -> "-ERR unknown command\r\n";
        };
    }
}
