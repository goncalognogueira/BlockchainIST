package pt.tecnico.blockchainist.node;

public class NodeMain {

    public static void main(String[] args) {

        System.out.println(NodeMain.class.getSimpleName());

        if (args.length < 3) {
            System.err.println("Argument(s) missing!");
            printUsage();
            return;
        }

        int port = -1;
        try {
            port = Integer.parseInt(args[0]);
        } catch (NumberFormatException e) {
            System.err.println("Port must be an integer!");
            printUsage();
            return;
        }
        if (port > 65535 || port < 0) {
            System.err.println("Port number out of range (0-65535): " + port);
            printUsage();
            return;
        }

        String organization = args[1];

        String sequencerAddress = args[2];
        String[] sequencerSplit = sequencerAddress.split(":");
        if (sequencerSplit.length != 2) {
            System.err.println("Invalid sequencer address: " + sequencerAddress);
            printUsage();
            return;
        }

        String sequencerHost = sequencerSplit[0];
        int sequencerPort = -1;
        try {
            sequencerPort = Integer.parseInt(sequencerSplit[1]);
        } catch (NumberFormatException e) {
            System.err.println("Port must be an integer!");
            printUsage();
            return;
        }
        if (sequencerPort > 65535 || sequencerPort < 0) {
            System.err.println("Port number out of range (0-65535): " + sequencerPort);
            printUsage();
            return;
        }

        // Enable debug logging if the -debug flag is present.
        if (args.length > 3 && args[3].equals("-debug")) {
            System.setProperty("debug", "true");
        }

        // Initialize and start the node server.
        try {
            NodeServer server = new NodeServer(port, sequencerHost, sequencerPort);
            server.start();
            server.blockUntilShutdown();
        } catch (Exception e) {
            e.printStackTrace();
        }
    }

    private static void printUsage() {
    System.err.println("Usage: mvn exec:java -Dexec.args=\"<port> <organization> <sequencerHost>:<sequencerPort>\" [-Ddebug]");    
    }
}
