package pt.tecnico.blockchainist.node.grpc;

import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.StreamObserver;
import pt.tecnico.blockchainist.contract.BroadcastRequest;
import pt.tecnico.blockchainist.contract.BroadcastResponse;
import pt.tecnico.blockchainist.contract.CreateWalletRequest;
import pt.tecnico.blockchainist.contract.CreateWalletResponse;
import pt.tecnico.blockchainist.contract.DeleteWalletRequest;
import pt.tecnico.blockchainist.contract.DeleteWalletResponse;
import pt.tecnico.blockchainist.contract.DeliverTransactionRequest;
import pt.tecnico.blockchainist.contract.DeliverTransactionResponse;
import pt.tecnico.blockchainist.contract.GetBlockchainStateRequest;
import pt.tecnico.blockchainist.contract.GetBlockchainStateResponse;
import pt.tecnico.blockchainist.contract.NodeServiceGrpc;
import pt.tecnico.blockchainist.contract.ReadBalanceRequest;
import pt.tecnico.blockchainist.contract.ReadBalanceResponse;
import pt.tecnico.blockchainist.contract.SequencerServiceGrpc;
import pt.tecnico.blockchainist.contract.Transaction;
import pt.tecnico.blockchainist.contract.TransferRequest;
import pt.tecnico.blockchainist.contract.TransferResponse;
import pt.tecnico.blockchainist.node.domain.NodeState;
import pt.tecnico.blockchainist.util.DebugLog;

public class NodeServiceImpl extends NodeServiceGrpc.NodeServiceImplBase {
    private final NodeState state;
    private final SequencerServiceGrpc.SequencerServiceBlockingStub sequencerStub;

    // Constructor that initializes the connection to the sequencer and starts the polling thread.
    public NodeServiceImpl(NodeState state, String sequencerHost, int sequencerPort) {
        this.state = state;
        ManagedChannel channel = ManagedChannelBuilder.forAddress(sequencerHost, sequencerPort)
                .usePlaintext()
                .build();
        this.sequencerStub = SequencerServiceGrpc.newBlockingStub(channel);
        startPollingThread();
    }

    // Thread that continuously polls the sequencer for new transactions to apply to the local state.
    private void startPollingThread() {
        Thread thread = new Thread(() -> {
            while (!Thread.currentThread().isInterrupted()) {
                try {
                    int nextSeq;
                    synchronized (state) {
                        nextSeq = state.getBlockchainSize();
                    }

                    DeliverTransactionResponse dRes = sequencerStub.deliverTransaction(
                            DeliverTransactionRequest.newBuilder().setSequenceNumber(nextSeq).build());

                    DebugLog.log("NodeService", "Received transaction with sequence number " + nextSeq);

                    synchronized (state) {
                        state.applyTransaction(dRes.getTransaction());
                        state.notifyAll();
                    }
                } catch (StatusRuntimeException e) {
                    // Handle case where transaction is not yet available at the sequencer.
                    if (e.getStatus().getCode() == Status.Code.NOT_FOUND) {
                        try {
                            Thread.sleep(100);
                        } catch (InterruptedException ie) {
                            Thread.currentThread().interrupt();
                        }
                    } else {
                        try {
                            Thread.sleep(1000);
                        } catch (InterruptedException ie) {
                            Thread.currentThread().interrupt();
                        }
                    }
                } 
            }
        });
        thread.setDaemon(true);
        thread.setName("NodePollingThread");
        thread.start();
    }

    // Helper method to broadcast a transaction to the sequencer and wait for its delivery.
    private void processTransaction(Transaction txn) {
        DebugLog.log("NodeService", "Sending transaction to sequencer: " + txn.getOperationCase());
        
        // 1. Broadcast to sequencer.
        BroadcastResponse bRes = sequencerStub.broadcast(BroadcastRequest.newBuilder().setTransaction(txn).build());
        int targetSeq = bRes.getSequenceNumber();
        DebugLog.log("NodeService", "Sequencer assigned number " + targetSeq + " to transaction");

        // 2. Wait until the polling thread applies this transaction.
        synchronized (state) {
            while (state.getBlockchainSize() <= targetSeq) {
                try {
                    state.wait();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new RuntimeException("Interrupted while waiting for transaction delivery", e);
                }
            }
            
            // 3. Check if the execution in the NodeState resulted in an error.
            String error = state.getExecutionError(targetSeq);
            if (error != null) {
                throw new IllegalStateException(error);
            }
        }
    }

    @Override
    public void createWallet(CreateWalletRequest request, StreamObserver<CreateWalletResponse> responseObserver) {
        DebugLog.log("NodeService", "Received createWallet request for user " + request.getUserId() + " and wallet " + request.getWalletId());
        try {
            processTransaction(Transaction.newBuilder().setCreateWallet(request).build());
            responseObserver.onNext(CreateWalletResponse.newBuilder().build());
            responseObserver.onCompleted();
        } catch (IllegalStateException e) {
            responseObserver.onError(Status.INVALID_ARGUMENT.withDescription(e.getMessage()).asRuntimeException());
        } catch (Exception e) {
            responseObserver.onError(Status.INTERNAL.withDescription(e.getMessage()).asRuntimeException());
        }
    }

    @Override
    public void deleteWallet(DeleteWalletRequest request, StreamObserver<DeleteWalletResponse> responseObserver) {
        DebugLog.log("NodeService", "Received deleteWallet request for user " + request.getUserId() + " and wallet " + request.getWalletId());
        try {
            processTransaction(Transaction.newBuilder().setDeleteWallet(request).build());
            responseObserver.onNext(DeleteWalletResponse.newBuilder().build());
            responseObserver.onCompleted();
        } catch (IllegalStateException e) {
            responseObserver.onError(Status.INVALID_ARGUMENT.withDescription(e.getMessage()).asRuntimeException());
        } catch (Exception e) {
            responseObserver.onError(Status.INTERNAL.withDescription(e.getMessage()).asRuntimeException());
        }
    }

    @Override
    public void transfer(TransferRequest request, StreamObserver<TransferResponse> responseObserver) {
        DebugLog.log("NodeService", "Received transfer request from user " + request.getSrcUserId() + " (" + request.getSrcWalletId() + ") to wallet " + request.getDstWalletId() + " value " + request.getValue());
        try {
            processTransaction(Transaction.newBuilder().setTransfer(request).build());
            responseObserver.onNext(TransferResponse.newBuilder().build());
            responseObserver.onCompleted();
        } catch (IllegalStateException e) {
            responseObserver.onError(Status.INVALID_ARGUMENT.withDescription(e.getMessage()).asRuntimeException());
        } catch (Exception e) {
            responseObserver.onError(Status.INTERNAL.withDescription(e.getMessage()).asRuntimeException());
        }
    }

    @Override
    public void readBalance(ReadBalanceRequest request, StreamObserver<ReadBalanceResponse> responseObserver) {
        DebugLog.log("NodeService", "Received readBalance request for wallet " + request.getWalletId());
        try {
            long balance = state.readBalance(request.getWalletId());
            responseObserver.onNext(ReadBalanceResponse.newBuilder().setBalance(balance).build());
            responseObserver.onCompleted();
        } catch (IllegalArgumentException e) {
            responseObserver.onError(Status.NOT_FOUND.withDescription(e.getMessage()).asRuntimeException());
        }
    }

    @Override
    public void getBlockchainState(GetBlockchainStateRequest request, StreamObserver<GetBlockchainStateResponse> responseObserver) {
        DebugLog.log("NodeService", "Received getBlockchainState request");
        responseObserver.onNext(GetBlockchainStateResponse.newBuilder()
                .addAllTransactions(state.getBlockchain())
                .build());
        responseObserver.onCompleted();
    }
}
