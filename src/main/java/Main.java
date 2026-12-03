import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.StandardSocketOptions;
import java.nio.ByteBuffer;
import java.nio.channels.*;
import java.nio.charset.StandardCharsets;
import java.util.Iterator;

public class Main {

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

      // Event loop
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

  public static void handleRead(SelectionKey key) throws IOException {

    SocketChannel clientChannel = (SocketChannel) key.channel();

    ClientState state = (ClientState) key.attachment();

    ByteBuffer buffer = state.readBuffer;

    buffer.clear();

    int bytesRead = clientChannel.read(buffer);

    if (bytesRead == -1) {
      closeClient(key);
      return;
    }

    if (bytesRead == 0) {
      return;
    }

    buffer.flip();

    byte[] data = new byte[bytesRead];

    buffer.get(data);

    System.out.println(
        "Received: " + new String(data, StandardCharsets.UTF_8));

    state.writeBuffer = ByteBuffer.wrap(
        "+PONG\r\n".getBytes(StandardCharsets.US_ASCII));

    // Wait until the socket is ready to send the response
    key.interestOps(SelectionKey.OP_WRITE);
  }

  public static void handleWrite(SelectionKey key) throws IOException {

    SocketChannel clientChannel = (SocketChannel) key.channel();

    ClientState state = (ClientState) key.attachment();

    clientChannel.write(state.writeBuffer);

    if (!state.writeBuffer.hasRemaining()) {

      state.writeBuffer = null;

      // Response sent. Start listening for more data.
      key.interestOps(SelectionKey.OP_READ);
    }
  }

  public static void closeClient(SelectionKey key) {

    key.cancel();

    try {
      key.channel().close();
    } catch (IOException e) {
      System.out.println("Close error: " + e.getMessage());
    }

    System.out.println("Client disconnected");
  }

  static class ClientState {

    ByteBuffer readBuffer = ByteBuffer.allocate(1024);

    ByteBuffer writeBuffer;
  }
}
