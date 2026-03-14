package pt.tecnico.blockchainist.sequencer.grpc;

import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import pt.tecnico.blockchainist.contract.BroadcastRequest;
import pt.tecnico.blockchainist.contract.BroadcastResponse;
import pt.tecnico.blockchainist.contract.DeliverTransactionRequest;
import pt.tecnico.blockchainist.contract.DeliverTransactionResponse;
import pt.tecnico.blockchainist.contract.SequencerServiceGrpc.SequencerServiceImplBase;
import pt.tecnico.blockchainist.contract.Transaction;
import pt.tecnico.blockchainist.sequencer.domain.SequencerState;
import pt.tecnico.blockchainist.util.DebugLog;
 

public class Sequencer extends SequencerServiceImplBase {
    private final SequencerState state = new SequencerState();

    @Override
    public void broadcast(BroadcastRequest request,
                          StreamObserver<BroadcastResponse> responseObserver) {
        try {
            // Validate the request to ensure it contains a transaction. 
            if (request == null || !request.hasTransaction()) {
                DebugLog.log("Sequencer", "Broadcast received invalid request (null or missing transaction)");
                responseObserver.onError(
                        Status.INVALID_ARGUMENT
                                .withDescription("Transaction is required")
                                .asException()
                );
                return;
            }

            // Add the transaction to the sequencer state and get the assigned sequence number.
            Transaction tx = request.getTransaction(); 
            int seqNumber = state.addTransaction(tx);
            
            DebugLog.log("Sequencer", "Transaction received with sequence number: " + seqNumber);

            // Build the response containing the assigned sequence number and send it back to the node.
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
    public void deliverTransaction(DeliverTransactionRequest request,
                                   StreamObserver<DeliverTransactionResponse> responseObserver) {
        try {
            // Validate the request to ensure it contains a valid sequence number.
            if (request == null) {
                DebugLog.log("Sequencer", "DeliverTransaction received invalid request (null)");
                responseObserver.onError(
                        Status.INVALID_ARGUMENT
                                .withDescription("Request is required")
                                .asException()
                );
                return;
            }

            int seqNumber = request.getSequenceNumber();

            if (seqNumber < 0) {
                DebugLog.log("Sequencer", "DeliverTransaction received invalid sequence number: " + seqNumber);
                responseObserver.onError(
                        Status.INVALID_ARGUMENT
                                .withDescription("Sequence number must be non-negative")
                                .asException()
                );
                return;
            }

            // Retrieve the transaction corresponding to the requested sequence number from the sequencer state.
            Transaction tx = state.getTransaction(seqNumber);
            
            if (tx == null) {
                DebugLog.log("Sequencer", "DeliverTransaction requested non-existent sequence number: " + seqNumber);
                responseObserver.onError(
                        Status.NOT_FOUND
                                .withDescription("Transaction with sequence number " + seqNumber + " not found")
                                .asException()
                );
                return;
            }

            DebugLog.log("Sequencer", "Delivering transaction with sequence number: " + seqNumber);
            
            DeliverTransactionResponse response =
                    DeliverTransactionResponse.newBuilder()
                            .setTransaction(tx)
                            .build();

            responseObserver.onNext(response);
            responseObserver.onCompleted();
        } catch (Exception e) {
            DebugLog.log("Sequencer", "Error in deliverTransaction: " + e.getMessage());
            responseObserver.onError(
                    Status.INTERNAL
                            .withDescription("Internal server error")
                            .asException()
            );
        }
    }
}