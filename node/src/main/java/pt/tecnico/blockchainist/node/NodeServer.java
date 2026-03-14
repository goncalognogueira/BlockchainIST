package pt.tecnico.blockchainist.node;

import io.grpc.Server;
import io.grpc.ServerBuilder;
import pt.tecnico.blockchainist.node.domain.NodeState;
import pt.tecnico.blockchainist.node.grpc.NodeServiceImpl;

public class NodeServer {
    private final int port;
    private final Server server;

    public NodeServer(int port, String sequencerHost, int sequencerPort) {
        this.port = port;
        this.server = ServerBuilder.forPort(port)
                .addService(new NodeServiceImpl(new NodeState(), sequencerHost, sequencerPort))
                .build();
    }

    // Starts the gRPC server.
    public void start() throws Exception {
        server.start();
        System.out.println("Node server started, listening on " + port);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            System.err.println("*** Shutting down node server");
            NodeServer.this.stop();
            System.err.println("*** Server shut down");
        }));
    }

    // Stops the gRPC server.
    public void stop() {
        if (server != null) {
            server.shutdown();
        }
    }

    // Blocks the current thread until the server is shut down.
    public void blockUntilShutdown() throws InterruptedException {
        if (server != null) {
            server.awaitTermination();
        }
    }
}
