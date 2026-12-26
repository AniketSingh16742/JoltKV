import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.SocketChannel;

public class ReplicationHandshake {

    private static final int MAX_RDB_SIZE = 64 * 1024 * 1024;

    private SocketChannel masterChannel;
    private final ServerConfig config;

    public ReplicationHandshake(ServerConfig config) {
        this.config = config;
    }

    public SocketChannel connectToMaster() throws IOException {
        masterChannel = SocketChannel.open();
        try {
            masterChannel.connect(new InetSocketAddress(config.masterHost, config.masterPort));

            // Step 1: PING
            sendCommand("PING");
            if (!readResponse().equals("+PONG\r\n")) {
                throw new IOException("Expected PONG from master");
            }

            // Step 2: REPLCONF listening-port
            sendCommand("REPLCONF", "listening-port", String.valueOf(config.port));
            if (!readResponse().equals("+OK\r\n")) {
                throw new IOException("REPLCONF listening-port failed");
            }

            // Step 3: REPLCONF capa psync2
            sendCommand("REPLCONF", "capa", "psync2");
            if (!readResponse().equals("+OK\r\n")) {
                throw new IOException("REPLCONF capa failed");
            }

            // Step 4: PSYNC with ? and -1
            sendCommand("PSYNC", "?", "-1");
            String resp = readResponse();
            if (!resp.startsWith("+FULLRESYNC ")) {
                throw new IOException("PSYNC failed: " + resp.trim());
            }

            receiveRdb();
            return masterChannel;
        } catch (IOException | RuntimeException e) {
            try {
                masterChannel.close();
            } catch (IOException suppressed) {
                e.addSuppressed(suppressed);
            }
            throw e;
        }
    }

    // Read a single CRLF-terminated response line from master (used only while channel is blocking)
    public String readResponse() throws IOException {
        ByteBuffer buffer = ByteBuffer.allocate(1);
        StringBuilder response = new StringBuilder();

        while (true) {
            buffer.clear();
            int bytesRead = masterChannel.read(buffer);
            if (bytesRead == -1) {
                throw new IOException("Master disconnected");
            }
            if (bytesRead == 0) {
                continue;
            }

            buffer.flip();
            char c = (char) (buffer.get() & 0xFF);
            response.append(c);
            if (c == '\n') {
                return response.toString();
            }
        }
    }

    // Send RESP commands from replica to master (used only while channel is blocking during handshake)
    public void sendCommand(String... args) throws IOException {
        ByteBuffer buffer = ByteBuffer.wrap(RESPEncoder.encodeCommand(args));
        while (buffer.hasRemaining()) {
            masterChannel.write(buffer);
        }
    }

    // Receive the exact-length RDB payload from master
    public void receiveRdb() throws IOException {
        String header = readResponse();
        if (!header.startsWith("$")) {
            throw new IOException("Invalid RDB header");
        }
        int len;
        try {
            len = Integer.parseInt(header.substring(1).trim());
        } catch (NumberFormatException e) {
            throw new IOException("Invalid RDB length: " + header.trim(), e);
        }
        if (len < 0 || len > MAX_RDB_SIZE) {
            throw new IOException("RDB length out of bounds: " + len);
        }

        ByteBuffer buffer = ByteBuffer.allocate(len);
        while (buffer.hasRemaining()) {
            int bytesRead = masterChannel.read(buffer);
            if (bytesRead == -1) {
                throw new IOException("Master disconnected while reading RDB");
            }
        }

        System.out.println("Received RDB file of " + len + " bytes");
    }
}
