import java.nio.charset.StandardCharsets;

public class CommandHandler {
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
            default -> "-ERR unknown command\r\n";
        };
    }
}
