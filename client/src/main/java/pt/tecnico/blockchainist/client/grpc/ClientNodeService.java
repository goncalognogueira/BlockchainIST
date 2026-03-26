package pt.tecnico.blockchainist.client.grpc;

import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Metadata;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.MetadataUtils;
import io.grpc.stub.StreamObserver;
import pt.tecnico.blockchainist.contract.CreateWalletRequest;
import pt.tecnico.blockchainist.contract.CreateWalletResponse;
import pt.tecnico.blockchainist.contract.DeleteWalletRequest;
import pt.tecnico.blockchainist.contract.DeleteWalletResponse;
import pt.tecnico.blockchainist.contract.GetBlockchainStateRequest;
import pt.tecnico.blockchainist.contract.GetBlockchainStateResponse;
import pt.tecnico.blockchainist.contract.NodeServiceGrpc;
import pt.tecnico.blockchainist.contract.ReadBalanceRequest;
import pt.tecnico.blockchainist.contract.ReadBalanceResponse;
import pt.tecnico.blockchainist.contract.TransferRequest;
import pt.tecnico.blockchainist.contract.TransferResponse;

public class ClientNodeService {
    private final ManagedChannel channel;
    private final NodeServiceGrpc.NodeServiceBlockingStub blockingStub;
    private final NodeServiceGrpc.NodeServiceStub stub;
    private final Integer clientTimeout; 

    public ClientNodeService(String host, int port, String organization, Integer clientTimeout) {
        this.channel = ManagedChannelBuilder.forAddress(host, port)
                .usePlaintext()
                .build();

        this.blockingStub = NodeServiceGrpc.newBlockingStub(channel);
        this.stub = NodeServiceGrpc.newStub(channel);
        this.clientTimeout = clientTimeout;
    }

    // Allows specifying onNext and onError behaviour on the handlers
    private <T> StreamObserver<T> observer (Consumer<T> onSuccess, Consumer<StatusRuntimeException> onError) {
    return new StreamObserver<T>() {
        public void onNext(T response)      { onSuccess.accept(response); }
        public void onError(Throwable t)    { onError.accept((StatusRuntimeException) t); }
        public void onCompleted()           { }
    };
}

    // -- Blocking calls --
    public CreateWalletResponse createWallet(String userId, String walletId, Metadata metadata) {
        CreateWalletRequest request = CreateWalletRequest.newBuilder()
                .setUserId(userId)
                .setWalletId(walletId)
                .build();
        return blockingStub
                .withInterceptors(MetadataUtils.newAttachHeadersInterceptor(metadata))
                .withDeadlineAfter(clientTimeout, TimeUnit.SECONDS)
                .createWallet(request);
    }

    public DeleteWalletResponse deleteWallet(String userId, String walletId, Metadata metadata) {
        DeleteWalletRequest request = DeleteWalletRequest.newBuilder()
                .setUserId(userId)
                .setWalletId(walletId)
                .build();
        return blockingStub
                .withInterceptors(MetadataUtils.newAttachHeadersInterceptor(metadata))
                .withDeadlineAfter(clientTimeout, TimeUnit.SECONDS)
                .deleteWallet(request);
    }

    public ReadBalanceResponse readBalance(String walletId, Metadata metadata) {
        ReadBalanceRequest request = ReadBalanceRequest.newBuilder()
                .setWalletId(walletId)
                .build();
        return blockingStub
                .withInterceptors(MetadataUtils.newAttachHeadersInterceptor(metadata))
                .withDeadlineAfter(clientTimeout, TimeUnit.SECONDS)
                .readBalance(request);
    }

    public TransferResponse transfer(String srcUserId, String srcWalletId, String dstWalletId, long value, Metadata metadata) {
        TransferRequest request = TransferRequest.newBuilder()
                .setSrcUserId(srcUserId)
                .setSrcWalletId(srcWalletId)
                .setDstWalletId(dstWalletId)
                .setValue(value)
                .build();
        return blockingStub
                .withInterceptors(MetadataUtils.newAttachHeadersInterceptor(metadata))
                .withDeadlineAfter(clientTimeout, TimeUnit.SECONDS)
                .transfer(request);
    }

    public GetBlockchainStateResponse getBlockchainState(Metadata metadata) {
        GetBlockchainStateRequest request = GetBlockchainStateRequest.newBuilder().build();
        return blockingStub
                .withInterceptors(MetadataUtils.newAttachHeadersInterceptor(metadata))
                .getBlockchainState(request);
    }

    // -- Async Calls --
    public void createWalletAsync(String userId, String walletId, Consumer<CreateWalletResponse> onSuccess, Consumer<StatusRuntimeException> onError, Metadata metadata) {
        CreateWalletRequest request = CreateWalletRequest.newBuilder()
                .setUserId(userId)
                .setWalletId(walletId)
                .build();
        
        stub
            .withInterceptors(MetadataUtils.newAttachHeadersInterceptor(metadata))
            .withDeadlineAfter(clientTimeout, TimeUnit.SECONDS)
            .createWallet(request, observer(onSuccess, onError));
    }

    public void deleteWalletAsync(String userId, String walletId, Consumer<DeleteWalletResponse> onSuccess, Consumer<StatusRuntimeException> onError, Metadata metadata) {
        DeleteWalletRequest request = DeleteWalletRequest.newBuilder()
                .setUserId(userId)
                .setWalletId(walletId)
                .build();

        stub
            .withInterceptors(MetadataUtils.newAttachHeadersInterceptor(metadata))
            .withDeadlineAfter(clientTimeout, TimeUnit.SECONDS)
            .deleteWallet(request, observer(onSuccess, onError));
    }

    public void readBalanceAsync(String walletId, Consumer<ReadBalanceResponse> onSuccess, Consumer<StatusRuntimeException> onError, Metadata metadata) {
        ReadBalanceRequest request = ReadBalanceRequest.newBuilder()
                .setWalletId(walletId)
                .build();

        stub
            .withInterceptors(MetadataUtils.newAttachHeadersInterceptor(metadata))
            .withDeadlineAfter(clientTimeout, TimeUnit.SECONDS)
            .readBalance(request, observer(onSuccess, onError));
    }

    public void transferAsync(String srcUserId, String srcWalletId, String dstWalletId, long value, Consumer<TransferResponse> onSuccess, Consumer<StatusRuntimeException> onError, Metadata metadata) {
        TransferRequest request = TransferRequest.newBuilder()
                .setSrcUserId(srcUserId)
                .setSrcWalletId(srcWalletId)
                .setDstWalletId(dstWalletId)
                .setValue(value)
                .build();

        stub
            .withInterceptors(MetadataUtils.newAttachHeadersInterceptor(metadata))
            .withDeadlineAfter(clientTimeout, TimeUnit.SECONDS)
            .transfer(request, observer(onSuccess, onError));
    }

    public void shutdown() {
        channel.shutdownNow();
    }
}
