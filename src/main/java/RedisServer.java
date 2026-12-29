import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.StandardSocketOptions;
import java.nio.ByteBuffer;
import java.nio.channels.SelectionKey;
import java.nio.channels.Selector;
import java.nio.channels.ServerSocketChannel;
import java.nio.channels.SocketChannel;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.charset.StandardCharsets;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;

public class RedisServer {

    private static final int MAX_READ_BUFFER_SIZE = 2 * 1024 * 1024;

    private final ServerConfig config;
    private final RESPParser parser = new RESPParser();
    private final ReplicationManager replicationManager = new ReplicationManager();
    private final CommandHandler commandHandler;
    private final BlockingManager blockingManager;
    private final ClientManager clientManager;
    private Path activeAofFile;

    public RedisServer(ServerConfig config) {
        this.config = config;
        this.commandHandler = new CommandHandler(config, replicationManager);
        this.blockingManager = new BlockingManager(commandHandler, replicationManager);
        this.clientManager = new ClientManager(replicationManager, blockingManager, commandHandler);
    }

    public void start() throws IOException {

        // AOF initialization
        initializeAof();

        int port = config.port;

        try (Selector selector = Selector.open();
                ServerSocketChannel serverChannel = ServerSocketChannel.open()) {

            serverChannel.setOption(StandardSocketOptions.SO_REUSEADDR, true);
            serverChannel.bind(new InetSocketAddress(port));
            serverChannel.configureBlocking(false);
            serverChannel.register(selector, SelectionKey.OP_ACCEPT);
            System.out.println("Server started on port " + port);

            // Register master connection
            if (config.role.equals("slave")) {
                ReplicationHandshake handshake = new ReplicationHandshake(config);
                SocketChannel masterChannel = handshake.connectToMaster();
                masterChannel.configureBlocking(false);

                ClientState state = new ClientState();
                state.fromMaster = true;
                masterChannel.register(selector, SelectionKey.OP_READ, state);
            }

            // Event loop (to handle multiple clients at the same time without using
            // multiple threads)
            while (true) {
                // Check expired clients and find the nearest timeout
                // Check timeouts for BLPOP and WAIT
                long waitMillis = blockingManager.getNextTimeout();

                if (waitMillis == 0) {
                    selector.select();
                } else {
                    selector.select(waitMillis);
                }

                blockingManager.checkTimeouts();
                blockingManager.checkWaitingClients();

                Iterator<SelectionKey> iterator = selector.selectedKeys().iterator();
                while (iterator.hasNext()) {
                    SelectionKey key = iterator.next();
                    iterator.remove();
                    if (!key.isValid()) {
                        continue;
                    }
                    if (key.isAcceptable()) {
                        acceptClient(serverChannel, selector);
                    } else {
                        try {
                            if (key.isReadable()) {
                                handleRead(key);
                            } else if (key.isWritable()) {
                                handleWrite(key);
                            }
                        } catch (IOException e) {
                            clientManager.closeClient(key);
                        }
                    }
                }
            }
        }
    }

    // acceptClient()
    // handleRead()
    // handleWrite()
    // processCommands()
    // applyPostExecutionEffects()
    // appendAof()

    // initialiaze aof
    private void initializeAof() throws IOException {

        if (!config.appendonly.equalsIgnoreCase("yes")) {
            return;
        }
        // AOF directory
        Path aofDir = Path.of(config.dir, config.appenddirname);
        Files.createDirectories(aofDir);

        // Manifest file
        Path manifestFile = aofDir.resolve(config.appendfilename + ".manifest");

        // Create default AOF file and manifest only if manifest doesn't exist
        if (!Files.exists(manifestFile)) {
            String filename = config.appendfilename + ".1.incr.aof";
            Path defaultAof = aofDir.resolve(filename);
            if (!Files.exists(defaultAof)) {
                Files.createFile(defaultAof);
            }
            String manifestContent = "file " + filename + " seq 1 type i\n";
            Files.writeString(
                    manifestFile,
                    manifestContent,
                    StandardCharsets.UTF_8,
                    StandardOpenOption.CREATE_NEW);
        }
        // Read manifest to find the active incremental AOF file
        for (String line : Files.readAllLines(manifestFile, StandardCharsets.UTF_8)) {

            String[] tokens = line.trim().split("\\s+");
            if (tokens.length >= 6
                    && tokens[0].equals("file")
                    && tokens[2].equals("seq")
                    && tokens[4].equals("type")
                    && tokens[5].equals("i")) {

                activeAofFile = aofDir.resolve(tokens[1]);
            }
        }
        if (activeAofFile == null) {
            throw new IOException("No incremental AOF file found in manifest");
        }
        // Ensure the active file exists
        if (!Files.exists(activeAofFile)) {
            Files.createFile(activeAofFile);
        }
        // Replay commands from AOF
        replayAof();
    }

    // Accepts Clients
    public void acceptClient(ServerSocketChannel serverChannel, Selector selector) throws IOException {

        SocketChannel clientChannel = serverChannel.accept();
        if (clientChannel == null) {
            return;
        }
        clientChannel.configureBlocking(false);
        ClientState state = new ClientState();
        // New connection is authenticated only if nopass is enabled
        state.authenticated = commandHandler.isDefaultUserNoPass();

        clientChannel.register(selector, SelectionKey.OP_READ, state);

        System.out.println("New client connected");
    }

    // Handle Read requests
    public void handleRead(SelectionKey key) throws IOException {
        SocketChannel clientChannel = (SocketChannel) key.channel();
        ClientState state = (ClientState) key.attachment();
        ByteBuffer buffer = state.readBuffer;

        // Increase buffer size if full
        if (!buffer.hasRemaining()) {
            if (buffer.capacity() >= MAX_READ_BUFFER_SIZE) {
                throw new IOException("Request too large");
            }
            int newCapacity = Math.min(buffer.capacity() * 2, MAX_READ_BUFFER_SIZE);
            ByteBuffer newBuffer = ByteBuffer.allocate(newCapacity);
            buffer.flip();
            newBuffer.put(buffer);
            state.readBuffer = newBuffer;
            buffer = newBuffer;
        }

        int bytesRead = clientChannel.read(buffer);
        if (bytesRead == -1) {
            clientManager.closeClient(key);
            return;
        }
        if (bytesRead == 0) {
            return;
        }
        // Do not execute commands from a blocked client
        if (state.blockedOn != null || state.waitingForAck) {
            return;
        }
        processCommands(key);
    }

    // handle write
    public void handleWrite(SelectionKey key) throws IOException {
        SocketChannel clientChannel = (SocketChannel) key.channel();
        ClientState state = (ClientState) key.attachment();
        if (state.writeBuffer == null) {
            key.interestOps(SelectionKey.OP_READ);
            return;
        }
        clientChannel.write(state.writeBuffer);
        if (!state.writeBuffer.hasRemaining()) {
            state.writeBuffer = null;
            key.interestOps(SelectionKey.OP_READ);
            // Process any commands already buffered for this client
            if (state.blockedOn == null && !state.waitingForAck && state.readBuffer.position() > 0) {
                processCommands(key);
            }
        }
    }

    // process commands for handle read
    public void processCommands(SelectionKey key) throws IOException {
        ClientState state = (ClientState) key.attachment();
        ByteBuffer buffer = state.readBuffer;
        buffer.flip();
        ByteArrayOutputStream responses = new ByteArrayOutputStream();

        while (buffer.hasRemaining()) {
            int start = buffer.position();
            String[] tokens = parser.parse(buffer);

            if (tokens == null) {
                buffer.position(start);
                break;
            }

            int commandSize = buffer.position() - start;

            // handle incomming ack to because we need replicas selKey to identify which
            // replica sent the ack
            if (replicationManager.isReplica(key)
                    && tokens.length == 3
                    && tokens[0].equalsIgnoreCase("REPLCONF")
                    && tokens[1].equalsIgnoreCase("ACK")) {
                replicationManager.handleAck(key, tokens);
                continue;
            }

            List<CommandHandler.ExecutedCommand> executedTxCommands = tokens.length > 0
                    && tokens[0].equalsIgnoreCase("EXEC") ? new ArrayList<>() : null;
            String response = commandHandler.handle(tokens, state, executedTxCommands);

            // check if the command was from master
            if (state.fromMaster) {
                if (tokens.length == 3
                        && tokens[0].equalsIgnoreCase("REPLCONF")
                        && tokens[1].equalsIgnoreCase("GETACK")
                        && tokens[2].equals("*")) {
                    byte[] ack = RESPEncoder.encodeCommand(new String[] {
                            "REPLCONF", "ACK", String.valueOf(replicationManager.replicaOffset)
                    });
                    responses.writeBytes(ack);
                }
                replicationManager.replicaOffset += commandSize;
                continue;
            }

            // BLPOP and WAIT needs to wait
            if (response == null) {
                if (tokens[0].equalsIgnoreCase("BLPOP")) {
                    double timeout = Double.parseDouble(tokens[2]);
                    blockingManager.blockClient(key, tokens[1], timeout);
                } else if (tokens[0].equalsIgnoreCase("WAIT")) {
                    int required = Integer.parseInt(tokens[1]);
                    long timeout = Long.parseLong(tokens[2]);
                    blockingManager.blockWaitClient(key, required, timeout);
                }
                break;
            }

            responses.writeBytes(response.getBytes(StandardCharsets.UTF_8));

            if (tokens.length == 0) {
                continue;
            }

            // return rdb for psync command from slave
            if (tokens[0].equalsIgnoreCase("PSYNC") && response.startsWith("+FULLRESYNC ")) {
                String header = "$" + ReplicationManager.EMPTY_RDB.length + "\r\n";
                responses.writeBytes(header.getBytes(StandardCharsets.UTF_8));
                responses.writeBytes(ReplicationManager.EMPTY_RDB);
                replicationManager.addReplica(key);
            }

            if (executedTxCommands != null && !executedTxCommands.isEmpty()) {
                for (CommandHandler.ExecutedCommand cmd : executedTxCommands) {
                    applyPostExecutionEffects(key, cmd.tokens, cmd.response);
                }
            } else {
                applyPostExecutionEffects(key, tokens, response);
            }
        }

        buffer.compact();
        if (responses.size() > 0) {
            ClientManager.queueResponse(key, responses.toByteArray());
        }
    }

    private void applyPostExecutionEffects(SelectionKey key, String[] tokens, String response) throws IOException {

        // Append successful write commands to AOF
        if (response != null
                && !response.startsWith("-")
                && !response.equals("+QUEUED\r\n")
                && tokens.length > 0
                && ReplicationManager.isWriteCommand(tokens[0])) {

            appendToAof(tokens);
        }

        boolean isMaster = config.role.equals("master");

        if (isMaster
                && !replicationManager.isReplica(key)
                && !response.startsWith("-")
                && !response.equals("+QUEUED\r\n")) {
            // to send commands to slave
            if (ReplicationManager.isWriteCommand(tokens[0])) {
                replicationManager.propagateCommand(tokens);
            } else if (tokens[0].equalsIgnoreCase("BLPOP") && response.startsWith("*2\r\n")) {
                replicationManager.propagateCommand(new String[] { "LPOP", tokens[1] });
            }
        }

        // A push operation may unblock waiting clients
        if (tokens.length >= 3
                && (tokens[0].equalsIgnoreCase("RPUSH") || tokens[0].equalsIgnoreCase("LPUSH"))
                && response.startsWith(":")) {
            blockingManager.serveBlockedClients(tokens[1], isMaster);
        }
    }

    // append to aof method that write commands to aof file
    private void appendToAof(String[] tokens) throws IOException {

        if (activeAofFile == null) {
            return;
        }
        // Convert command into RESP format
        byte[] commandBytes = RESPEncoder.encodeCommand(tokens);
        // Open file in append mode
        try (FileChannel channel = FileChannel.open(
                activeAofFile,
                StandardOpenOption.WRITE,
                StandardOpenOption.APPEND)) {

            ByteBuffer buffer = ByteBuffer.wrap(commandBytes);

            while (buffer.hasRemaining()) {
                channel.write(buffer);
            }
            // Force data to disk when appendfsync is always
            if (config.appendfsync.equalsIgnoreCase("always")) {
                channel.force(true);
            }
        }
    }

    // this is the method to replay aof file to construct the database agains
    // just as it was
    private void replayAof() throws IOException {

        if (activeAofFile == null || !Files.exists(activeAofFile)) {
            return;
        }
        // Read the entire AOF file
        byte[] data = Files.readAllBytes(activeAofFile);
        // Empty AOF file: nothing to replay
        if (data.length == 0) {
            return;
        }
        ByteBuffer buffer = ByteBuffer.wrap(data);

        // Use your existing RESP parser
        RESPParser aofParser = new RESPParser();

        // State used while replaying commands
        ClientState replayState = new ClientState();

        while (buffer.hasRemaining()) {

            int start = buffer.position();
            // Parse one RESP command
            String[] tokens = aofParser.parse(buffer);
            if (tokens == null || buffer.position() == start) {
                throw new IOException("Invalid or incomplete command in AOF file");
            }
            if (tokens.length == 0) {
                continue;
            }
            // Execute the command to rebuild the database
            commandHandler.handle(tokens, replayState);
        }
    }
}
