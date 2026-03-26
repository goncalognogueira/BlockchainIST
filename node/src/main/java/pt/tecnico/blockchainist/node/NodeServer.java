package pt.tecnico.blockchainist.node;

import io.grpc.Server;
import io.grpc.ServerBuilder;
import io.grpc.ServerInterceptors;
import pt.tecnico.blockchainist.node.domain.NodeState;
import pt.tecnico.blockchainist.node.grpc.MetadataInterceptor;
import pt.tecnico.blockchainist.node.grpc.NodeServiceImpl;

public class NodeServer {
    private final int port;
    private final Server server;
    private final NodeServiceImpl service;

    // Constructor that initializes the gRPC server on the specified port and sets up the Node service with a Delay Interceptor
    public NodeServer(int port, String sequencerHost, int sequencerPort) {
        this.port = port;
        this.service = new NodeServiceImpl(new NodeState(), sequencerHost, sequencerPort);
        
        // Wrap the original service with the DelayInterceptor to handle metadata-based delays
        this.server = ServerBuilder.forPort(port)
                .addService(ServerInterceptors.intercept(service, new MetadataInterceptor()))
                .build();
    }

    // Starts the gRPC server and adds a shutdown hook for graceful termination
    public void start() throws Exception {
        // Synchronizes with the sequencer first before connecting to the clients
        service.synchronizeState();
        
        server.start();
        System.out.println("Node server started, listening on " + port);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            System.err.println("*** Shutting down node server");
            NodeServer.this.stop();
            System.err.println("*** Server shut down");
        }));
    }

    // Stops the gRPC server
    public void stop() {
        if (server != null) {
            server.shutdown();
        }
    }

    // Blocks the current thread until the server is shut down
    public void blockUntilShutdown() throws InterruptedException {
        if (server != null) {
            server.awaitTermination();
        }
    }
}
