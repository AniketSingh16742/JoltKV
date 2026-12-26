import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.StandardSocketOptions;
import java.nio.ByteBuffer;
import java.nio.channels.*;
import java.nio.charset.StandardCharsets;
import java.util.Iterator;
import java.util.HashMap;
import java.util.Deque;
import java.util.ArrayDeque;
import java.util.Map;
import java.util.*;

public class Main {

  // parser and command handler
  static final RESPParser parser = new RESPParser();
  static final CommandHandler commandHandler = new CommandHandler();

  static final HashMap<String, Deque<SelectionKey>> blockedClients = new HashMap<>();

  public static String role = "master";
  public static String masterReplId = "8371b4fb1155b71f4a04d3e1bc3e18c4a990aeeb";
  public static long masterReplOffset = 0;
  private static long replicaOffset = 0;
  public static String masterHost;
  public static int masterPort;

  static Map<SelectionKey, Long> replicaAckOffsets = new HashMap<>();
  static long lastWriteOffset = 0;// offset immediately after the last write
  static long lastGetAckOffset = -1;// write offset for which getAck was last requested
  static List<WaitRequest> waitingClients = new ArrayList<>();// to store waiting clinents for wait command

  public static SocketChannel masterChannel;

  static final byte[] emptyRdb = Base64.getDecoder().decode(
      "UkVESVMwMDEx+glyZWRpcy12ZXIFNy4yLjD6CnJlZGlzLWJpdHPAQPoFY3RpbWXCbQi8ZfoIdXNlZC1tZW3CsMQQAPoIYW9mLWJhc2XAAP/wbjv+wP9aog==");
  public static Set<SelectionKey> replicaKeys = new HashSet<>();

  // Main
  public static void main(String[] args) {
    int port = 6379;

    role = "master";
    for (int i = 0; i < args.length; i++) {
      if (args[i].equals("--port") && i + 1 < args.length) {
        port = Integer.parseInt(args[++i]);
      }

      if (args[i].equals("--replicaof") && i + 1 < args.length) {
        role = "slave";
        String[] address = args[++i].split("\\s+");
        masterHost = address[0];
        masterPort = Integer.parseInt(address[1]);
      }
    }

    try (Selector selector = Selector.open();
        ServerSocketChannel serverChannel = ServerSocketChannel.open()) {

      serverChannel.setOption(
          StandardSocketOptions.SO_REUSEADDR, true);

      serverChannel.bind(new InetSocketAddress(port));
      serverChannel.configureBlocking(false);
      serverChannel.register(selector, SelectionKey.OP_ACCEPT);
      System.out.println("Server started on port " + port);
      // Register master connection
      if (role.equals("slave")) {
        connectToMaster(port);
        masterChannel.configureBlocking(false);
        ClientState state = new ClientState();
        state.fromMaster = true;
        masterChannel.register(
            selector,
            SelectionKey.OP_READ,
            state);
      }
      // Event loop (to handle multiple clients at the same time without using
      // multiple threads)
      while (true) {
        // Check expired clients and find the nearest timeout
        // Check timeouts for BLPOP and WAIT
        long blpopTimeout = checkTimeouts();
        long replicaTimeout = checkWaitingClients();

        long waitMillis;

        if (blpopTimeout == 0) {
          waitMillis = replicaTimeout;
        } else if (replicaTimeout == 0) {
          waitMillis = blpopTimeout;
        } else {
          waitMillis = Math.min(blpopTimeout, replicaTimeout);
        }

        if (waitMillis == 0) {
          selector.select();
        } else {
          selector.select(waitMillis);
        }

        // Check whether any timeout expired during selection
        checkTimeouts();
        checkWaitingClients();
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
              closeClient(key);
            }
          }
        }
      }
    } catch (IOException e) {
      System.out.println("IOException: " + e.getMessage());
    }
  }

  // Accepts Clients
  public static void acceptClient(
      ServerSocketChannel serverChannel,
      Selector selector) throws IOException {

    SocketChannel clientChannel = serverChannel.accept();
    if (clientChannel == null) {
      return;
    }
    clientChannel.configureBlocking(false);
    clientChannel.register(
        selector,
        SelectionKey.OP_READ,
        new ClientState());
    System.out.println("New client connected");
  }

  // Handle Read requests
  public static void handleRead(SelectionKey key) throws IOException {
    SocketChannel clientChannel = (SocketChannel) key.channel();
    ClientState state = (ClientState) key.attachment();
    ByteBuffer buffer = state.readBuffer;
    // Increase buffer size if full
    if (!buffer.hasRemaining()) {
      if (buffer.capacity() >= 1024 * 1024) {
        throw new IOException("Request too large");
      }
      ByteBuffer newBuffer = ByteBuffer.allocate(buffer.capacity() * 2);
      buffer.flip();
      newBuffer.put(buffer);
      state.readBuffer = newBuffer;
      buffer = newBuffer;
    }
    int bytesRead = clientChannel.read(buffer);
    if (bytesRead == -1) {
      closeClient(key);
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
  public static void handleWrite(SelectionKey key) throws IOException {

    SocketChannel clientChannel = (SocketChannel) key.channel();
    ClientState state = (ClientState) key.attachment();
    clientChannel.write(state.writeBuffer);
    if (!state.writeBuffer.hasRemaining()) {
      state.writeBuffer = null;
      key.interestOps(SelectionKey.OP_READ);
      // Process any commands already buffered for this client
      if (state.blockedOn == null &&
          !state.waitingForAck &&
          state.readBuffer.position() > 0) {

        processCommands(key);
      }
    }
  }

  // Close Clients
  public static void closeClient(SelectionKey key) {

    replicaKeys.remove(key);
    replicaAckOffsets.remove(key);
    waitingClients.removeIf(request -> request.key == key);

    ClientState state = (ClientState) key.attachment();
    if (state != null && state.blockedOn != null) {

      commandHandler.clearWatchState(state);
      String listName = state.blockedOn;
      Deque<SelectionKey> waiting = blockedClients.get(listName);
      if (waiting != null) {
        waiting.remove(key);
        if (waiting.isEmpty()) {
          blockedClients.remove(listName);
        }
      }
      state.blockedOn = null;
    }
    key.cancel();
    try {
      key.channel().close();
    } catch (IOException e) {
      System.out.println("Close error: " + e.getMessage());
    }
    System.out.println("Client disconnected");
  }

  // Client state class
  static class ClientState {
    boolean fromMaster = false;
    boolean inTransaction = false;
    Deque<String[]> transactionQueue = new ArrayDeque<>();
    HashSet<String> watchedKeys = new HashSet<>();
    boolean watchDirty = false;
    ByteBuffer readBuffer = ByteBuffer.allocate(1024);
    ByteBuffer writeBuffer;
    boolean waitingForAck = false;

    String blockedOn = null;
    long blockedAtNanos = 0;
    long timeoutNanos = 0;
  }

  // blockedClient method
  public static void blockClient(SelectionKey key, String listName, double timeout) {

    ClientState state = (ClientState) key.attachment();
    state.blockedOn = listName;
    state.blockedAtNanos = System.nanoTime();
    state.timeoutNanos = (long) Math.ceil(timeout * 1_000_000_000);
    if (!blockedClients.containsKey(listName)) {
      blockedClients.put(listName, new ArrayDeque<>());
    }
    blockedClients.get(listName).addLast(key);
  }

  // queue response for blpop command
  public static void queueResponse(SelectionKey key, byte[] response) {

    if (!key.isValid() || response.length == 0) {
      return;
    }
    ClientState state = (ClientState) key.attachment();
    if (state.writeBuffer == null || !state.writeBuffer.hasRemaining()) {
      state.writeBuffer = ByteBuffer.wrap(response);
    } else {
      // Preserve any existing unsent response
      ByteBuffer newBuffer = ByteBuffer.allocate(state.writeBuffer.remaining() + response.length);
      newBuffer.put(state.writeBuffer);
      newBuffer.put(response);
      newBuffer.flip();
      state.writeBuffer = newBuffer;
    }
    key.interestOps(SelectionKey.OP_WRITE);
  }

  // method for unblocking blocked clients
  public static void serveBlockedClients(String listName) {

    checkTimeouts();
    Deque<SelectionKey> waiting = blockedClients.get(listName);
    if (waiting == null) {
      return;
    }
    while (!waiting.isEmpty()) {
      // Get the oldest waiting client
      SelectionKey clientKey = waiting.peekFirst();
      // Remove invalid/disconnected clients
      if (!clientKey.isValid()) {
        waiting.removeFirst();
        continue;
      }
      ClientState state = (ClientState) clientKey.attachment();
      if (!listName.equals(state.blockedOn)) {
        waiting.removeFirst();
        continue;
      }
      // Try to pop an element from the list
      String response = commandHandler.popForBlpop(listName);
      // No more elements available
      if (response == null) {
        break;
      }
      // Remove the client from the waiting queue
      waiting.removeFirst();
      // Mark the client as unblocked
      state.blockedOn = null;
      state.timeoutNanos = 0;
      // Schedule the response for this client
      queueResponse(clientKey, response.getBytes(StandardCharsets.UTF_8));
    }
    if (waiting.isEmpty()) {
      blockedClients.remove(listName);
    }
  }

  // process commands for handle read
  public static void processCommands(SelectionKey key) throws IOException {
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
      if (replicaKeys.contains(key) &&
          tokens.length == 3 &&
          tokens[0].equalsIgnoreCase("REPLCONF") &&
          tokens[1].equalsIgnoreCase("ACK")) {

        handleAck(key, tokens);
        continue;
      }

      String response = commandHandler.handle(tokens, state);

      // check if the command was from master
      if (state.fromMaster) {
        if (tokens.length == 3 &&
            tokens[0].equalsIgnoreCase("REPLCONF") &&
            tokens[1].equalsIgnoreCase("GETACK") && tokens[2].equals("*")) {
          sendCommand("REPLCONF", "ACK",
              String.valueOf(replicaOffset));
        }
        replicaOffset += commandSize;
        continue;
      }

      // BLPOP and WAIT needs to wait
      if (response == null) {
        if (tokens[0].equalsIgnoreCase("BLPOP")) {
          double timeout = Double.parseDouble(tokens[2]);
          blockClient(key, tokens[1], timeout);
        } else if (tokens[0].equalsIgnoreCase("WAIT")) {
          int required = Integer.parseInt(tokens[1]);
          long timeout = Long.parseLong(tokens[2]);

          blockWaitClient(key, required, timeout);
        }
        break;
      }
      responses.writeBytes(response.getBytes(StandardCharsets.UTF_8));

      // return rdb for psync command from slave
      if (tokens[0].equalsIgnoreCase("PSYNC") && response.startsWith("+FULLRESYNC ")) {
        String header = "$" + emptyRdb.length + "\r\n";
        responses.writeBytes(header.getBytes(StandardCharsets.UTF_8));
        responses.writeBytes(emptyRdb);
        replicaKeys.add(key);
        replicaAckOffsets.put(key, 0L);
      }
      // to send commands to slave
      if (role.equals("master") &&
          !replicaKeys.contains(key) &&
          isWriteCommand(tokens[0]) &&
          !response.startsWith("-") &&
          !response.equals("+QUEUED\r\n")) {

        propagateCommand(tokens);
      }
      // A push operation may unblock waiting clients
      if (tokens.length >= 3 &&
          (tokens[0].equalsIgnoreCase("RPUSH") ||
              tokens[0].equalsIgnoreCase("LPUSH"))
          &&
          response.startsWith(":")) {
        serveBlockedClients(tokens[1]);
      }
    }
    buffer.compact();
    if (responses.size() > 0) {
      queueResponse(key, responses.toByteArray());
    }
  }

  // check timeouts
  public static long checkTimeouts() {
    long now = System.nanoTime();
    long minRemaining = Long.MAX_VALUE;
    boolean hasTimedClient = false;
    Iterator<Map.Entry<String, Deque<SelectionKey>>> mapIterator = blockedClients.entrySet().iterator();

    while (mapIterator.hasNext()) {
      Map.Entry<String, Deque<SelectionKey>> entry = mapIterator.next();
      Deque<SelectionKey> waiting = entry.getValue();
      Iterator<SelectionKey> clientIterator = waiting.iterator();
      while (clientIterator.hasNext()) {
        SelectionKey key = clientIterator.next();
        // Remove disconnected clients
        if (!key.isValid()) {
          clientIterator.remove();
          continue;
        }
        ClientState state = (ClientState) key.attachment();
        // Ignore indefinitely blocked clients
        if (state.timeoutNanos == 0) {
          continue;
        }
        long elapsed = now - state.blockedAtNanos;
        long remaining = state.timeoutNanos - elapsed;
        // Timeout has expired
        if (remaining <= 0) {
          clientIterator.remove();
          state.blockedOn = null;
          state.timeoutNanos = 0;
          queueResponse(key, "*-1\r\n".getBytes(StandardCharsets.UTF_8));
        } else {
          hasTimedClient = true;
          minRemaining = Math.min(minRemaining, remaining);
        }
      }
      // Remove empty waiting queues
      if (waiting.isEmpty()) {
        mapIterator.remove();
      }
    }
    // No finite timeout exists
    if (!hasTimedClient) {
      return 0;
    }
    // Convert nanoseconds to milliseconds, rounding upwards
    return 1 + (minRemaining - 1) / 1_000_000;
  }

  // Handshake method for connecting to master
  public static void connectToMaster(int port) throws IOException {
    masterChannel = SocketChannel.open();
    masterChannel.connect(new InetSocketAddress(masterHost, masterPort));
    // Step 1: PING
    sendCommand("PING");
    if (!readResponse().equals("+PONG\r\n")) {
      throw new IOException("Expected PONG from master");
    }
    // Step 2: REPLCONF listening-port
    sendCommand("REPLCONF", "listening-port", String.valueOf(port));
    if (!readResponse().equals("+OK\r\n")) {
      throw new IOException("REPLCONF listening-port failed");
    }
    // Step 3: REPLCONF capa psync2
    sendCommand("REPLCONF", "capa", "psync2");
    if (!readResponse().equals("+OK\r\n")) {
      throw new IOException("REPLCONF capa failed");
    }
    // Step 4: PSYNC with ? and-1
    sendCommand("PSYNC", "?", "-1");
    String resp = readResponse();
    if (!resp.startsWith("+FULLRESYNC ")) {
      throw new IOException("PSYNC failed");
    }
    receiveRdb();
  }

  // function to write resp commands from slave to master
  public static void sendCommand(String... args) throws IOException {

    StringBuilder resp = new StringBuilder();
    resp.append("*").append(args.length).append("\r\n");

    for (String arg : args) {
      resp.append("$")
          .append(arg.getBytes(StandardCharsets.UTF_8).length)
          .append("\r\n")
          .append(arg)
          .append("\r\n");
    }
    ByteBuffer buffer = ByteBuffer.wrap(resp.toString().getBytes(StandardCharsets.UTF_8));

    while (buffer.hasRemaining()) {
      masterChannel.write(buffer);
    }
  }

  // method ot read the Master's response
  public static String readResponse() throws IOException {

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
      char c = (char) buffer.get();
      response.append(c);
      if (c == '\n') {
        return response.toString();
      }
    }
  }

  // method to encode incomming commands into resp format to send to slave
  public static byte[] encodeCommand(String[] tokens) {

    StringBuilder resp = new StringBuilder();
    resp.append("*").append(tokens.length).append("\r\n");

    for (String token : tokens) {
      resp.append("$")
          .append(token.getBytes(StandardCharsets.UTF_8).length)
          .append("\r\n")
          .append(token)
          .append("\r\n");
    }
    return resp.toString().getBytes(StandardCharsets.UTF_8);
  }

  // method to propagate commands to the slave
  public static void propagateCommand(String[] tokens) {
    byte[] command = encodeCommand(tokens);

    masterReplOffset += command.length;
    lastWriteOffset = masterReplOffset;

    for (SelectionKey key : replicaKeys) {
      if (key.isValid()) {
        queueResponse(key, command);
      }
    }
  }

  // method to identify the write command we only send write commands to slave
  public static boolean isWriteCommand(String command) {
    return switch (command.toUpperCase()) {
      case "SET", "DEL", "INCR", "LPUSH", "RPUSH", "LPOP" -> true;
      default -> false;
    };
  }

  // method to process recieved rdb files from master
  public static void receiveRdb() throws IOException {

    String header = readResponse();
    if (!header.startsWith("$")) {
      throw new IOException("Invalid RDB header");
    }
    int len = Integer.parseInt(header.substring(1).trim());
    ByteBuffer buffer = ByteBuffer.allocate(len);
    while (buffer.hasRemaining()) {
      int bytesRead = masterChannel.read(buffer);
      if (bytesRead == -1) {
        throw new IOException("Master disconnected");
      }
    }

    System.out.println("Received RDB file of " + len + " bytes");
  }

  // to get the number of clients connected
  public static int getReplicaCount() {
    return replicaKeys.size();
  }

  // method to get acknowledgement from the slaves
  public static void sendGetAck() {
    String[] tokens = { "REPLCONF", "GETACK", "*" };

    byte[] command = encodeCommand(tokens);

    for (SelectionKey key : replicaKeys) {
      if (key.isValid()) {
        queueResponse(key, command);
      }
    }
    masterReplOffset += command.length;
    lastGetAckOffset = lastWriteOffset;
  }

  // method to count acknowledged replicas
  public static int countAcknowledgedReplicas(long offset) {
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

  // class to store waiting clients
  static class WaitRequest {
    SelectionKey key;
    int requiredReplicas;
    long targetOffset;
    long deadline;

    WaitRequest(SelectionKey key, int requiredReplicas,
        long targetOffset, long timeout) {

      this.key = key;
      this.requiredReplicas = requiredReplicas;
      this.targetOffset = targetOffset;

      this.deadline = timeout == 0
          ? Long.MAX_VALUE
          : System.nanoTime() + timeout * 1_000_000L;
    }
  }

  // method to handle ack for wait command
  public static void handleAck(SelectionKey key, String[] tokens) {

    if (!replicaKeys.contains(key)) {
      return;
    }
    try {
      long offset = Long.parseLong(tokens[2]);
      // Math::max ensures an older ACK cannot decrease a replica's recorded offset.
      replicaAckOffsets.merge(key, offset, Math::max);

    } catch (NumberFormatException e) {
      return;
    }
  }

  // We can keep reading incoming data into the buffer while preventing
  // command execution, just like your existing BLPOP implementation.
  // This also allows the server to detect client disconnections.
  public static void blockWaitClient(SelectionKey key,
      int required, long timeout) {

    ClientState state = (ClientState) key.attachment();
    state.waitingForAck = true;

    WaitRequest request = new WaitRequest(
        key, required, lastWriteOffset, timeout);

    waitingClients.add(request);
  }

  // This method does three things.
  // - Checks whether sufficient replicas have acknowledged the write.
  // - Checks whether the timeout has expired.
  // - Returns the nearest remaining timeout for selector.select().
  public static long checkWaitingClients() {

    long now = System.nanoTime();
    long minRemaining = Long.MAX_VALUE;
    Iterator<WaitRequest> iterator = waitingClients.iterator();

    while (iterator.hasNext()) {

      WaitRequest request = iterator.next();
      SelectionKey key = request.key;

      if (!key.isValid()) {
        iterator.remove();
        continue;
      }

      int count = countAcknowledgedReplicas(request.targetOffset);
      boolean completed = count >= request.requiredReplicas;
      boolean expired = request.deadline != Long.MAX_VALUE &&
          now >= request.deadline;

      if (completed || expired) {

        ClientState state = (ClientState) key.attachment();
        state.waitingForAck = false;
        String response = ":" + count + "\r\n";
        queueResponse(key, response.getBytes(StandardCharsets.UTF_8));
        iterator.remove();

      } else if (request.deadline != Long.MAX_VALUE) {

        long remaining = request.deadline - now;
        minRemaining = Math.min(minRemaining, remaining);
      }
    }

    if (minRemaining == Long.MAX_VALUE) {
      return 0;
    }

    return Math.max(1, (minRemaining + 999999L) / 1000000L);
  }

}
