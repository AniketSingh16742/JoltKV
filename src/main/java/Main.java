import java.io.IOException;

public class Main {

    // Main
    public static void main(String[] args) {
        try {
            ServerConfig config = new ServerConfig(args);
            RedisServer server = new RedisServer(config);
            server.start();
        } catch (IOException | IllegalArgumentException e) {
            System.err.println("Server error: " + e.getMessage());
            System.exit(1);
        }
    }
}
