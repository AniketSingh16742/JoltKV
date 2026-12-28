public class ServerConfig {

    int port = 6379;
    String role = "master";

    String masterHost;
    int masterPort;

    String dir = System.getProperty("user.dir");
    String dbfilename = "dump.rdb";

    // AOF variables(append only file)
    String appendonly = "no";
    String appenddirname = "appendonlydir";
    String appendfilename = "appendonly.aof";
    String appendfsync = "everysec";

    public ServerConfig(String[] args) {
        for (int i = 0; i < args.length; i++) {
            if (args[i].equals("--port")) {
                if (i + 1 >= args.length) {
                    throw new IllegalArgumentException("Missing value for --port");
                }
                port = parsePort(args[++i], "--port");
            } else if (args[i].equals("--replicaof")) {
                if (i + 1 >= args.length) {
                    throw new IllegalArgumentException("Missing value for --replicaof");
                }
                role = "slave";
                String[] address = args[++i].trim().split("\\s+");
                if (address.length != 2 || address[0].isEmpty()) {
                    throw new IllegalArgumentException("Invalid --replicaof format; expected '<host> <port>'");
                }
                masterHost = address[0];
                masterPort = parsePort(address[1], "--replicaof port");

            } else if (args[i].equals("--dir")) {
                if (i + 1 >= args.length) {
                    throw new IllegalArgumentException("Missing value for --dir");
                }
                dir = args[++i];

            } else if (args[i].equals("--dbfilename")) {
                if (i + 1 >= args.length) {
                    throw new IllegalArgumentException("Missing value for --dbfilename");
                }
                dbfilename = args[++i];
            }
            ////
            else if (args[i].equals("--appendonly")) {
                if (i + 1 >= args.length) {
                    throw new IllegalArgumentException("Missing value for --appendonly");
                }
                appendonly = args[++i];
            } else if (args[i].equals("--appenddirname")) {
                if (i + 1 >= args.length) {
                    throw new IllegalArgumentException("Missing value for --appenddirname");
                }
                appenddirname = args[++i];
            } else if (args[i].equals("--appendfilename")) {
                if (i + 1 >= args.length) {
                    throw new IllegalArgumentException("Missing value for --appendfilename");
                }
                appendfilename = args[++i];
            } else if (args[i].equals("--appendfsync")) {
                if (i + 1 >= args.length) {
                    throw new IllegalArgumentException("Missing value for --appendfsync");
                }
                appendfsync = args[++i];
            }
        }
    }

    private static int parsePort(String value, String optionName) {
        try {
            int parsed = Integer.parseInt(value);
            if (parsed < 1 || parsed > 65535) {
                throw new IllegalArgumentException(optionName + " must be between 1 and 65535");
            }
            return parsed;
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("Invalid integer for " + optionName + ": " + value, e);
        }
    }
}
