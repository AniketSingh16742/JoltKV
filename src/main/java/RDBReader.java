import java.io.EOFException;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;

public class RDBReader {

    public static Map<String, CommandHandler.RedisValue> load(ServerConfig config)
            throws IOException {

        Path path = Path.of(config.dir, config.dbfilename);
        Map<String, CommandHandler.RedisValue> result = new HashMap<>();

        // RDB file might not exist
        if (!Files.exists(path)) {
            return result;
        }

        byte[] data = Files.readAllBytes(path);
        Parser parser = new Parser(data);
        parser.readHeader();
        parser.readEntries(result);

        return result;
    }

    private static class Parser {

        private final byte[] data;
        private int pos = 0;

        Parser(byte[] data) {
            this.data = data;
        }

        // Read one unsigned byte
        private int readByte() throws IOException {
            if (pos >= data.length) {
                throw new EOFException("Unexpected end of RDB file");
            }
            return data[pos++] & 0xFF;
        }

        // Read multiple bytes in little-endian format
        private long readLittleEndian(int count) throws IOException {

            long value = 0;
            for (int i = 0; i < count; i++) {
                value |= ((long) readByte()) << (8 * i);
            }
            return value;
        }

        // Read RDB header
        void readHeader() throws IOException {

            if (data.length < 9) {
                throw new IOException("Invalid RDB file");
            }
            String header = new String(
                    data, 0, 9, StandardCharsets.US_ASCII);

            if (!header.equals("REDIS0011")) {
                throw new IOException("Unsupported RDB header: " + header);
            }
            pos = 9;
        }

        // Read length-encoded integer
        private long readLength() throws IOException {
            return readLength(readByte());
        }

        private long readLength(int first) throws IOException {

            int type = first >>> 6;
            // 00: Remaining 6 bits
            if (type == 0) {
                return first & 0x3F;
            }
            // 01: Remaining 6 bits + next byte
            if (type == 1) {
                return ((first & 0x3F) << 8) | readByte();
            }
            // 10: Next 4 bytes in big-endian
            if (type == 2) {

                long length = 0;
                for (int i = 0; i < 4; i++) {
                    length = (length << 8) | readByte();
                }
                return length;
            }
            throw new IOException("Invalid length encoding");
        }

        // Read RDB string
        private String readString() throws IOException {

            int first = readByte();

            // Special string encoding
            if ((first & 0xC0) == 0xC0) {

                int encoding = first & 0x3F;

                // 8-bit integer
                if (encoding == 0) {
                    return Integer.toString((byte) readByte());
                }

                // 16-bit integer (little-endian)
                if (encoding == 1) {
                    short value = (short) readLittleEndian(2);
                    return Short.toString(value);
                }

                // 32-bit integer (little-endian)
                if (encoding == 2) {
                    int value = (int) readLittleEndian(4);
                    return Integer.toString(value);
                }

                // LZF compression is not required in this stage
                throw new IOException("Unsupported string encoding: " + encoding);
            }

            // Normal string
            long length = readLength(first);

            if (length > Integer.MAX_VALUE || length > data.length - pos) {
                throw new IOException("Invalid RDB string length");
            }

            String value = new String(
                    data, pos, (int) length, StandardCharsets.UTF_8);

            pos += (int) length;

            return value;
        }

        // Read database entries
        void readEntries(Map<String, CommandHandler.RedisValue> result)
                throws IOException {

            long currentDatabase = 0;
            long expiryTime = -1;

            while (pos < data.length) {

                int opcode = readByte();

                // End of file
                if (opcode == 0xFF) {
                    break;
                }

                // Metadata subsection
                if (opcode == 0xFA) {
                    readString(); // Metadata name
                    readString(); // Metadata value
                    continue;
                }

                // Select database
                if (opcode == 0xFE) {
                    currentDatabase = readLength();
                    continue;
                }

                // Database resize information
                if (opcode == 0xFB) {
                    readLength(); // Hash table size
                    readLength(); // Expiry hash table size
                    continue;
                }

                // Expiration in milliseconds
                if (opcode == 0xFC) {
                    expiryTime = readLittleEndian(8);
                    continue;
                }

                // Expiration in seconds
                if (opcode == 0xFD) {
                    expiryTime = readLittleEndian(4) * 1000L;
                    continue;
                }

                // Optional key metadata: idle time
                if (opcode == 0xF8) {
                    readLength();
                    continue;
                }

                // Optional key metadata: frequency
                if (opcode == 0xF9) {
                    readByte();
                    continue;
                }

                // Value type 0 means string
                if (opcode != 0x00) {
                    throw new IOException("Unsupported RDB value type: " + opcode);
                }

                String key = readString();
                String value = readString();

                // We currently support database 0
                if (currentDatabase == 0) {

                    // Don't load expired keys
                    if (expiryTime == -1 ||
                            expiryTime > System.currentTimeMillis()) {

                        result.put(key,
                                new CommandHandler.RedisValue(value, expiryTime));
                    }
                }

                // Reset expiration for the next entry
                expiryTime = -1;
            }
        }
    }
}