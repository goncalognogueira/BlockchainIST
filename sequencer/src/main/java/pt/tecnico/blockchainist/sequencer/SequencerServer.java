package pt.tecnico.blockchainist.sequencer;

import io.grpc.Server;
import io.grpc.ServerBuilder;
import pt.tecnico.blockchainist.sequencer.domain.SequencerState;
import pt.tecnico.blockchainist.sequencer.grpc.Sequencer;       

public class SequencerServer {

    private final Server server;
    private SequencerState state;

    // Constructor that initializes the gRPC server on the specified port and adds the Sequencer service to it
    public SequencerServer(int port, int maxBlockSize, int blockTimeout) {
        this.state = new SequencerState(maxBlockSize, blockTimeout);
        this.server = ServerBuilder.forPort(port)
                .addService(new Sequencer(state))
                .build();
    }

    // Method to start the server and add a shutdown hook to gracefully stop the server when the application is terminated
    public void start() throws Exception {
        server.start();
        System.out.println("Sequencer server started, listening on " + server.getPort());
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            System.err.println("*** Shutting down sequence server");
            SequencerServer.this.stop();
            System.err.println("*** Sequence server shut down");
        }));
    }

    public void stop() {
        if (server != null) {
            server.shutdown();
        }
    }

    public void blockUntilShutdown() throws InterruptedException {
        if (server != null) {
            server.awaitTermination();
        }
    }
}