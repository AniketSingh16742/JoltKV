import java.nio.charset.StandardCharsets;

public class RESPEncoder {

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
}