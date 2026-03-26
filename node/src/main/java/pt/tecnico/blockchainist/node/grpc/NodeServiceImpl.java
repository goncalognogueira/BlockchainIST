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
import pt.tecnico.blockchainist.contract.DeliverBlockRequest;
import pt.tecnico.blockchainist.contract.DeliverBlockResponse;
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

    public NodeServiceImpl(NodeState state, String sequencerHost, int sequencerPort) {
        this.state = state;
        ManagedChannel channel = ManagedChannelBuilder.forAddress(sequencerHost, sequencerPort)
                .usePlaintext()
                .build();
        this.sequencerStub = SequencerServiceGrpc.newBlockingStub(channel);
    }

    // Get node up to date with the rest of the ongoing system
    public void synchronizeState() {
        DebugLog.log("NodeService", "Starting initial state synchronization...");
        int nextBlockSeq = 0;
        while (true) {
            try {
                DeliverBlockResponse dRes = sequencerStub.deliverBlock(
                        DeliverBlockRequest.newBuilder().setSequenceNumber(nextBlockSeq).build());
                
                DebugLog.log("NodeService", "Syncing block " + nextBlockSeq);
                state.applyBlock(dRes.getBlock());
                nextBlockSeq++;
            } catch (StatusRuntimeException e) {
                if (e.getStatus().getCode() == Status.Code.NOT_FOUND) {
                    DebugLog.log("NodeService", "Synchronization complete. " + nextBlockSeq + " blocks processed.");
                    break;
                }
                throw e;
            }
        }
        // Start polling after being synced
        startPollingThread();
    }

    private void startPollingThread() {
        Thread thread = new Thread(() -> {
            while (!Thread.currentThread().isInterrupted()) {
                try {
                    int nextBlockSeq;
                    synchronized (state) {
                        nextBlockSeq = state.getAppliedBlocksCount();
                    }

                    DeliverBlockResponse dRes = sequencerStub.deliverBlock(
                            DeliverBlockRequest.newBuilder().setSequenceNumber(nextBlockSeq).build());

                    DebugLog.log("NodeService", "Received block with sequence number " + nextBlockSeq);

                    synchronized (state) {
                        state.applyBlock(dRes.getBlock());
                        state.notifyAll();
                    }
                } catch (StatusRuntimeException e) {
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
                } catch (Exception e) {
                    try {
                        Thread.sleep(1000);
                    } catch (InterruptedException ie) {
                        Thread.currentThread().interrupt();
                    }
                }
            }
        });
        thread.setDaemon(true);
        thread.setName("NodePollingThread");
        thread.start();
    }

    private void processTransaction(Transaction.Builder txnBuilder) {
        // Obtain validated ID from Interceptor
        String txnId = MetadataInterceptor.SESSION_ID_CTX_KEY.get();
        
        // Assign ID to transaction
        txnBuilder.setTransactionId(txnId);
        Transaction txn = txnBuilder.build();

        DebugLog.log("NodeService", "Sending transaction " + txnId + " to sequencer");
        BroadcastResponse bRes = sequencerStub.broadcast(BroadcastRequest.newBuilder().setTransaction(txn).build());
        int targetBlockSeq = bRes.getSequenceNumber();

        synchronized (state) {
            while (state.getAppliedBlocksCount() <= targetBlockSeq) {
                try {
                    state.wait();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new RuntimeException("Interrupted while waiting for transaction delivery", e);
                }
            }
            
            // Verify error using the unique session ID
            String error = state.getExecutionError(txnId);
            if (error != null) {
                throw new IllegalStateException(error);
            }
        }
    }

    @Override
    public void createWallet(CreateWalletRequest request, StreamObserver<CreateWalletResponse> responseObserver) {
        DebugLog.log("NodeService", "Received createWallet request for user " + request.getUserId());
        try {
            processTransaction(Transaction.newBuilder().setCreateWallet(request));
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
        DebugLog.log("NodeService", "Received deleteWallet request for user " + request.getUserId());
        try {
            processTransaction(Transaction.newBuilder().setDeleteWallet(request));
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
        DebugLog.log("NodeService", "Received transfer request from user " + request.getSrcUserId());
        try {
            processTransaction(Transaction.newBuilder().setTransfer(request));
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
