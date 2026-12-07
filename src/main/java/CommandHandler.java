import java.nio.charset.StandardCharsets;
import java.util.HashMap;

public class CommandHandler {

    static HashMap<String, String> map = new HashMap<>();

    public String handle(String[] tokens) {
        if (tokens == null || tokens.length == 0) {
            return "-ERR empty command\r\n";
        }
        String command = tokens[0].toUpperCase();
        return switch (command) {
            case "PING" -> "+PONG\r\n";
            case "ECHO" -> {
                if (tokens.length != 2) {
                    yield "-ERR wrong number of arguments for 'echo' command\r\n";
                }
                yield "$" + tokens[1].getBytes(StandardCharsets.UTF_8).length + "\r\n" + tokens[1] + "\r\n";
            }
            case "SET" -> {
                if (tokens.length != 3) {
                    yield "-ERR wrong number of arguments for 'SET' command\r\n";
                }
                String k = tokens[1];
                String val = tokens[2];
                map.put(k, val);
                yield "+OK\r\n";
            }
            case "GET" -> {
                if (tokens.length != 2) {
                    yield "-ERR wrong number of arguments for 'GET' command\r\n";
                }
                String k = tokens[1];
                if (!map.containsKey(k)) {
                    yield "$-1\r\n";
                }
                yield "$" + map.get(k).getBytes(StandardCharsets.UTF_8).length + "\r\n" + map.get(k) + "\r\n";
            }
            default -> "-ERR unknown command\r\n";
        };
    }
}
