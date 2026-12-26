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

public class RedisServer {

    private static final int MAX_READ_BUFFER_SIZE = 2 * 1024 * 1024;

    private final ServerConfig config;
    private final RESPParser parser = new RESPParser();
    private final ReplicationManager replicationManager = new ReplicationManager();
    private final CommandHandler commandHandler;
    private final BlockingManager blockingManager;
    private final ClientManager clientManager;

    public RedisServer(ServerConfig config) {
        this.config = config;
        this.commandHandler = new CommandHandler(config, replicationManager);
        this.blockingManager = new BlockingManager(commandHandler, replicationManager);
        this.clientManager = new ClientManager(replicationManager, blockingManager, commandHandler);
    }

    public void start() throws IOException {
        int port = config.port;

        try (Selector selector = Selector.open();
                ServerSocketChannel serverChannel = ServerSocketChannel.open()) {

            serverChannel.setOption(StandardSocketOptions.SO_REUSEADDR, true);
            serverChannel.bind(new InetSocketAddress(port));
            serverChannel.configureBlocking(false);
            serverChannel.register(selector, SelectionKey.OP_ACCEPT);
            System.out.println("Server started on port " + port);

            // Connect to master when running as a replica
            if (config.role.equals("slave")) {
                ReplicationHandshake handshake = new ReplicationHandshake(config);
                SocketChannel masterChannel = handshake.connectToMaster();
                masterChannel.configureBlocking(false);

                ClientState state = new ClientState();
                state.fromMaster = true;
                masterChannel.register(selector, SelectionKey.OP_READ, state);
            }

            // Single-threaded non-blocking event loop
            while (true) {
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

    public void acceptClient(ServerSocketChannel serverChannel, Selector selector) throws IOException {
        SocketChannel clientChannel = serverChannel.accept();
        if (clientChannel == null) {
            return;
        }
        clientChannel.configureBlocking(false);
        clientChannel.register(selector, SelectionKey.OP_READ, new ClientState());
        System.out.println("New client connected");
    }

    public void handleRead(SelectionKey key) throws IOException {
        SocketChannel clientChannel = (SocketChannel) key.channel();
        ClientState state = (ClientState) key.attachment();
        ByteBuffer buffer = state.readBuffer;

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
        // Keep incoming bytes buffered while the client is blocked on BLPOP or WAIT
        if (state.blockedOn != null || state.waitingForAck) {
            return;
        }
        processCommands(key);
    }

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
            if (state.blockedOn == null && !state.waitingForAck && state.readBuffer.position() > 0) {
                processCommands(key);
            }
        }
    }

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

            // Handle incoming REPLCONF ACK from a connected replica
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

            // Handle commands propagated from master to this replica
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

            // BLPOP and WAIT must pause execution for this client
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

            // Send empty RDB after FULLRESYNC and register replica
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

    private void applyPostExecutionEffects(SelectionKey key, String[] tokens, String response) {
        boolean isMaster = config.role.equals("master");

        if (isMaster
                && !replicationManager.isReplica(key)
                && !response.startsWith("-")
                && !response.equals("+QUEUED\r\n")) {
            if (ReplicationManager.isWriteCommand(tokens[0])) {
                replicationManager.propagateCommand(tokens);
            } else if (tokens[0].equalsIgnoreCase("BLPOP") && response.startsWith("*2\r\n")) {
                replicationManager.propagateCommand(new String[] { "LPOP", tokens[1] });
            }
        }

        if (tokens.length >= 3
                && (tokens[0].equalsIgnoreCase("RPUSH") || tokens[0].equalsIgnoreCase("LPUSH"))
                && response.startsWith(":")) {
            blockingManager.serveBlockedClients(tokens[1], isMaster);
        }
    }
}
