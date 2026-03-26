package pt.tecnico.blockchainist.sequencer.grpc;

import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import pt.tecnico.blockchainist.contract.Block;
import pt.tecnico.blockchainist.contract.BroadcastRequest;
import pt.tecnico.blockchainist.contract.BroadcastResponse;
import pt.tecnico.blockchainist.contract.DeliverBlockRequest;
import pt.tecnico.blockchainist.contract.DeliverBlockResponse;
import pt.tecnico.blockchainist.contract.SequencerServiceGrpc.SequencerServiceImplBase;
import pt.tecnico.blockchainist.contract.Transaction;
import pt.tecnico.blockchainist.sequencer.domain.SequencerState;
import pt.tecnico.blockchainist.util.DebugLog;
 

public class Sequencer extends SequencerServiceImplBase {
    private final SequencerState state;

    public Sequencer(SequencerState state) {
        this.state = state;
    }

    @Override
    public void broadcast(BroadcastRequest request,
                          StreamObserver<BroadcastResponse> responseObserver) {
        try {
            // Validate the request to ensure it contains a transaction
            if (request == null || !request.hasTransaction()) {
                DebugLog.log("Sequencer", "Broadcast received invalid request (null or missing transaction)");
                responseObserver.onError(
                        Status.INVALID_ARGUMENT
                                .withDescription("Transaction is required")
                                .asException()
                );
                return;
            }

            // Add the transaction to the sequencer state and get the assigned block sequence number
            Transaction tx = request.getTransaction(); 
            int seqNumber = state.addTransaction(tx);
            
            // Build the response containing the assigned block sequence number and send it back to the node
            BroadcastResponse response =
                    BroadcastResponse.newBuilder()
                            .setSequenceNumber(seqNumber)
                            .build();

            responseObserver.onNext(response);
            responseObserver.onCompleted();
        } catch (Exception e) {
            DebugLog.log("Sequencer", "Error in broadcast: " + e.getMessage());
            responseObserver.onError(
                    Status.INTERNAL
                            .withDescription("Internal server error")
                            .asException()
            );
        }
    }

    @Override
    public void deliverBlock(DeliverBlockRequest request,
                                   StreamObserver<DeliverBlockResponse> responseObserver) {
        try {
            // Validate the request to ensure it contains a valid sequence number
            if (request == null) {
                DebugLog.log("Sequencer", "DeliverBlock received invalid request (null)");
                responseObserver.onError(
                        Status.INVALID_ARGUMENT
                                .withDescription("Request is required")
                                .asException()
                );
                return;
            }

            int seqNumber = request.getSequenceNumber();

            if (seqNumber < 0) {
                DebugLog.log("Sequencer", "DeliverBlock received invalid sequence number: " + seqNumber);
                responseObserver.onError(
                        Status.INVALID_ARGUMENT
                                .withDescription("Sequence number must be non-negative")
                                .asException()
                );
                return;
            }

            // Retrieve the block corresponding to the requested sequence number from the sequencer state
            Block block = state.getBlock(seqNumber);
            
            if (block == null) {
                responseObserver.onError(
                        Status.NOT_FOUND
                                .withDescription("Block with sequence number " + seqNumber + " not found")
                                .asException()
                );
                return;
            }

            DebugLog.log("Sequencer", "Delivering block with sequence number: " + seqNumber);
            
            DeliverBlockResponse response =
                    DeliverBlockResponse.newBuilder()
                            .setBlock(block)
                            .build();

            responseObserver.onNext(response);
            responseObserver.onCompleted();
        } catch (Exception e) {
            DebugLog.log("Sequencer", "Error in deliverBlock: " + e.getMessage());
            responseObserver.onError(
                    Status.INTERNAL
                            .withDescription("Internal server error")
                            .asException()
            );
        }
    }
}