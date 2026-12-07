import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.StandardSocketOptions;
import java.nio.ByteBuffer;
import java.nio.channels.*;
import java.nio.charset.StandardCharsets;
import java.util.Iterator;

public class Main {

  // parser and command handler
  static final RESPParser parser = new RESPParser();
  static final CommandHandler commandHandler = new CommandHandler();

  // Main
  public static void main(String[] args) {
    int port = 6379;
    try (Selector selector = Selector.open();
        ServerSocketChannel serverChannel = ServerSocketChannel.open()) {

      serverChannel.setOption(
          StandardSocketOptions.SO_REUSEADDR, true);

      serverChannel.bind(new InetSocketAddress(port));
      serverChannel.configureBlocking(false);
      serverChannel.register(selector, SelectionKey.OP_ACCEPT);
      System.out.println("Server started on port " + port);

      // Event loop (to handle multiple clients at the same time without using
      // multiple threads)
      while (true) {

        selector.select();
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

    // increase buffer size if it is full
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
    // recieve incoming data
    int bytesRead = clientChannel.read(buffer);
    if (bytesRead == -1) {
      closeClient(key);
      return;
    }
    if (bytesRead == 0) {
      return;
    }
    // prepare buffer for parsing
    buffer.flip();
    ByteArrayOutputStream responses = new ByteArrayOutputStream();
    // parse all avaliable complete commands
    while (buffer.hasRemaining()) {

      String[] tokens = parser.parse(buffer);

      if (tokens == null) {
        break;
      }

      String response = commandHandler.handle(tokens);
      responses.writeBytes(
          response.getBytes(StandardCharsets.UTF_8));
    }
    // OUTSIDE the while loop
    buffer.compact();
    // OUTSIDE the while loop
    if (responses.size() > 0) {
      state.writeBuffer = ByteBuffer.wrap(responses.toByteArray());
      key.interestOps(SelectionKey.OP_WRITE);
    }
  }

  public static void handleWrite(SelectionKey key) throws IOException {

    SocketChannel clientChannel = (SocketChannel) key.channel();
    ClientState state = (ClientState) key.attachment();
    clientChannel.write(state.writeBuffer);

    if (!state.writeBuffer.hasRemaining()) {
      state.writeBuffer = null;
      key.interestOps(SelectionKey.OP_READ);
    }
  }

  // Close Clients
  public static void closeClient(SelectionKey key) {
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
    ByteBuffer readBuffer = ByteBuffer.allocate(1024);
    ByteBuffer writeBuffer;
  }
}
