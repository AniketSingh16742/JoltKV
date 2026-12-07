import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;

public class RESPParser {

    // read length
    private Integer readLength(ByteBuffer buffer, char prefix) throws IOException {
        if (!buffer.hasRemaining()) {
            return null;
        }
        if (buffer.get() != prefix) {
            throw new IOException("Invalid RESP prefix");
        }

        int value = 0;
        boolean hasDigit = false;

        while (buffer.hasRemaining()) {
            byte b = buffer.get();
            if (b == '\r') {
                if (!buffer.hasRemaining()) {
                    return null;
                }
                if (buffer.get() != '\n' || !hasDigit) {
                    throw new IOException("Invalid RESP length");
                }
                return value;
            }
            if (b < '0' || b > '9') {
                throw new IOException("Invalid length digit");
            }

            int digit = b - '0';
            if (value > (Integer.MAX_VALUE - digit) / 10) {
                throw new IOException("Length overflow");
            }

            value = value * 10 + digit;
            hasDigit = true;
        }
        return null;

    }

    // parser
    public String[] parse(ByteBuffer buffer) throws IOException {

        int start = buffer.position();
        Integer arrayLength = readLength(buffer, '*');

        if (arrayLength == null) {
            buffer.position(start);
            return null;
        }
        if (arrayLength > 1024) {
            throw new IOException("Too many arguments");
        }

        String[] tokens = new String[arrayLength];

        for (int i = 0; i < arrayLength; i++) {
            Integer length = readLength(buffer, '$');
            if (length == null) {
                buffer.position(start);
                return null;
            }

            if (length > 1024 * 1024) {
                throw new IOException("Bulk string too large");
            }

            if (buffer.remaining() < length + 2) {
                buffer.position(start);
                return null;
            }

            byte[] data = new byte[length];
            buffer.get(data);

            if (buffer.get() != '\r' || buffer.get() != '\n') {
                throw new IOException("Invalid bulk string");
            }
            tokens[i] = new String(data, StandardCharsets.UTF_8);
        }

        return tokens;
    }
}
