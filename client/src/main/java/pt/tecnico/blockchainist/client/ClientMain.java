package pt.tecnico.blockchainist.client;

import java.util.ArrayList;
import java.util.UUID;

import pt.tecnico.blockchainist.client.grpc.ClientNodeService;

public class ClientMain {

    public static void main(String[] args) {

        System.out.println(ClientMain.class.getSimpleName());

        // Check arguments
        if (args.length < 1) {
            System.err.println("Argument(s) missing!");
            printUsage();
            return;
        }

        // Parse arguments
        ArrayList<ClientNodeService> nodes = new ArrayList<>(args.length);
        for (String arg : args) {
            String[] split = arg.split(":");
            if (split.length != 3) {
                System.err.println("Invalid argument: " + arg);
                printUsage();
                return;
            }
            String host = split[0];
            int port = -1;
            try {
                port = Integer.parseInt(split[1]);
            } catch (NumberFormatException e) {
                System.err.println("Invalid port (" + split[1] + ") in argument: " + arg);
                printUsage();
                return;
            }
            if (port > 65535 || port < 0) {
                System.err.println("Port number out of range (0-65535): " + port);
                printUsage();
                return;
            }
            String organization = split[2];
            
            Integer clientTimeout = Integer.parseInt(System.getProperty("clientTimeoutSeconds"));
            nodes.add(new ClientNodeService(host, port, organization, clientTimeout));
        }

        String sessionID = UUID.randomUUID().toString(); // ID per client session
        CommandProcessor processor = new CommandProcessor(nodes, sessionID);
        processor.userInputLoop();
    }

    private static void printUsage() {
        System.err.println("Usage: mvn exec:java -Dexec.args=\"<host>:<port>:<organization> [<host>:<port>:<organization> ...]\" [-Ddebug]");
    }
}
