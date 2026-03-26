package pt.tecnico.blockchainist.client;

import java.util.ArrayList;
import java.util.Scanner;
import java.util.concurrent.atomic.AtomicLong;
import java.util.regex.Pattern;

import io.grpc.Metadata;
import io.grpc.StatusRuntimeException;
import pt.tecnico.blockchainist.client.grpc.ClientNodeService;
import pt.tecnico.blockchainist.contract.CreateWalletResponse;
import pt.tecnico.blockchainist.contract.DeleteWalletResponse;
import pt.tecnico.blockchainist.contract.GetBlockchainStateResponse;
import pt.tecnico.blockchainist.contract.ReadBalanceResponse;
import pt.tecnico.blockchainist.contract.TransferResponse;
import pt.tecnico.blockchainist.util.GrpcMetadataKeys;

public class CommandProcessor {

    private static final String SPACE = " ";
    private static final String CREATE_BLOCKING = "C";
    private static final String CREATE_ASYNC = "c";
    private static final String DELETE_BLOCKING = "E";
    private static final String DELETE_ASYNC = "e";
    private static final String BALANCE_BLOCKING = "S";
    private static final String BALANCE_ASYNC = "s";
    private static final String TRANSFER_BLOCKING = "T";
    private static final String TRANSFER_ASYNC = "t";
    private static final String DEBUG_BLOCKCHAIN_STATE = "B";
    private static final String PAUSE = "P";
    private static final String EXIT = "X";

    private static final Pattern ID_PATTERN = Pattern.compile("^[a-zA-Z0-9]+$");

    private final AtomicLong commandCounter = new AtomicLong(0);
    private final ArrayList<ClientNodeService> nodes;

    private final String sessionId;

    static final Metadata.Key<String> NODE_DELAY_KEY = Metadata.Key.of(GrpcMetadataKeys.NODE_DELAY,
            Metadata.ASCII_STRING_MARSHALLER);

    static final Metadata.Key<String> SESSION_ID_KEY = Metadata.Key.of(GrpcMetadataKeys.SESSION_ID,
            Metadata.ASCII_STRING_MARSHALLER);

    public CommandProcessor(ArrayList<ClientNodeService> nodes, String sessionId) {
        this.nodes = nodes;
        this.sessionId = sessionId;
    }

    void userInputLoop() {

        Scanner scanner = new Scanner(System.in);
        boolean exit = false;

        while (!exit) {
            System.out.print("\n> ");
            String line = scanner.nextLine().trim();
            String[] split = line.split(SPACE);
            try {
                switch (split[0]) {
                    case CREATE_BLOCKING:
                        this.createWalletHandler(split, true);
                        break;

                    case CREATE_ASYNC:
                        this.createWalletHandler(split, false);
                        break;

                    case DELETE_BLOCKING:
                        this.deleteWalletHandler(split, true);
                        break;

                    case DELETE_ASYNC:
                        this.deleteWalletHandler(split, false);
                        break;

                    case BALANCE_BLOCKING:
                        this.balanceHandler(split, true);
                        break;

                    case BALANCE_ASYNC:
                        this.balanceHandler(split, false);
                        break;

                    case TRANSFER_BLOCKING:
                        this.transferHandler(split, true);
                        break;

                    case TRANSFER_ASYNC:
                        this.transferHandler(split, false);
                        break;

                    case DEBUG_BLOCKCHAIN_STATE:
                        this.debugBlockchainState(split);
                        break;

                    case PAUSE:
                        this.pause(split);
                        break;

                    case EXIT:
                        exit = true;
                        break;

                    default:
                        printUsage();
                        break;
                }
            } catch (IllegalArgumentException e) {
                System.err.println("Error: " + e.getMessage());
                printUsage();
            }
        }

        for (ClientNodeService node : nodes) {
            node.shutdown();
        }

        scanner.close();
    }

    private boolean isTimeout(StatusRuntimeException e) {
        return e.getStatus().getCode() == io.grpc.Status.Code.DEADLINE_EXCEEDED
            || e.getStatus().getCode() == io.grpc.Status.Code.UNAVAILABLE;
    }

    // OK <command_number> Response
    private void responseSuccess(Long commandNumber, String response, boolean isBlocking) {
        String newCmdLine = "\n> ";

        if (!isBlocking) {
            System.out.println();
        }

        System.out.println("OK " + commandNumber);

        if (response != null && !response.trim().isEmpty()) {
            System.out.println(response.trim());
        }

        if (!isBlocking) { // Used to create a new command prompt after an async return
            System.out.print(newCmdLine);
        }
    }

    // <command_number> <error_message>
    private void responseError(Long commandNumber, String errorMessage, boolean isBlocking) {
        String newCmdLine = "\n> ";

        System.err.println("\n" + commandNumber + " " + errorMessage);

        if (!isBlocking) {
            System.out.print(newCmdLine);
        }
    }

    // -- Command Handlers --
    private void createWalletBlocking(
            Long commandNumber,
            String userId,
            String walletId,
            Integer nodeIndex,
            Metadata metadata) {
        
        Integer attempt = 0;
        // Attempt every node before outputting error
        while (attempt < nodes.size()) {
            try {
                CreateWalletResponse response = nodes.get(nodeIndex).createWallet(userId, walletId, metadata);
                responseSuccess(commandNumber, response.toString(), true);
                return;
            } catch (StatusRuntimeException e) { // gRPC error
                
                if (isTimeout(e) && ++attempt < nodes.size()) {
                    // Cycle nodes without needing to start on 0
                    nodeIndex = (nodeIndex + 1) % nodes.size();
                }
                else {
                    responseError(commandNumber, e.getStatus().getDescription(), true);
                    return;
                }
            }
        }
    }

    private void createWalletAsync(
            Long commandNumber,
            String userId,
            String walletId,
            Integer nodeIndex,
            Metadata metadata) {
        
        createWalletAsyncAttempt(commandNumber, userId, walletId, nodeIndex, metadata, 0);
    }

    // Async retry is handled through recursion
    private void createWalletAsyncAttempt(
            Long commandNumber,
            String userId,
            String walletId,
            Integer nodeIndex,
            Metadata metadata,
            Integer attempt) {

        int currentNode = (nodeIndex + attempt) % nodes.size();

        nodes.get(currentNode).createWalletAsync(
            userId,
            walletId,
            res -> responseSuccess(commandNumber, res.toString(), false),
            e -> {
                if (isTimeout(e) && attempt + 1 < nodes.size()) {
                    createWalletAsyncAttempt(
                        commandNumber, userId, walletId,
                        nodeIndex, metadata, attempt + 1);
                } else {
                    responseError(commandNumber, e.getStatus().getDescription(), false);
                }
            },
            metadata);
}

    private void createWalletHandler(String[] split, boolean isBlocking) {
        this.checkCreateCommandArgs(split);

        Long commandNumber = this.commandCounter.incrementAndGet();

        String userId = split[1];
        String walletId = split[2];
        Integer nodeIndex = Integer.parseInt(split[3]);
        Integer nodeDelay = Integer.parseInt(split[4]);

        Metadata metadata = new Metadata();
        metadata.put(NODE_DELAY_KEY, String.valueOf(nodeDelay));
        metadata.put(SESSION_ID_KEY, (sessionId + ":" + String.valueOf(commandNumber)));

        if (isBlocking) {
            createWalletBlocking(commandNumber, userId, walletId, nodeIndex, metadata);
            return;
        }

        createWalletAsync(commandNumber, userId, walletId, nodeIndex, metadata);
    }

    private void deleteWalletBlocking(
            Long commandNumber,
            String userId,
            String walletId,
            Integer nodeIndex,
            Metadata metadata) {

        Integer attempt = 0;
        while (attempt < nodes.size()) {
            try {
                DeleteWalletResponse response = nodes.get(nodeIndex).deleteWallet(userId, walletId, metadata);
                responseSuccess(commandNumber, response.toString(), true);
                return;
            } catch (StatusRuntimeException e) { // gRPC error
                
                if (isTimeout(e) && ++attempt < nodes.size()) {
                    nodeIndex = (nodeIndex + 1) % nodes.size();
                }

                else {
                    responseError(commandNumber, e.getStatus().getDescription(), true);
                    return;
                }
            }
        }
    }

    private void deleteWalletAsync(
            Long commandNumber,
            String userId,
            String walletId,
            Integer nodeIndex,
            Metadata metadata) {

        deleteWalletAsyncAttempt(commandNumber, userId, walletId, nodeIndex, metadata, 0);
    }

    private void deleteWalletAsyncAttempt(
            Long commandNumber,
            String userId,
            String walletId,
            Integer nodeIndex,
            Metadata metadata,
            Integer attempt) {

        int currentNode = (nodeIndex + attempt) % nodes.size();

        nodes.get(currentNode).deleteWalletAsync(
            userId,
            walletId,
            res -> responseSuccess(commandNumber, res.toString(), false),
            e -> {
                if (isTimeout(e) && attempt + 1 < nodes.size()) {
                    deleteWalletAsyncAttempt(
                        commandNumber, userId, walletId,
                        nodeIndex, metadata, attempt + 1);
                } else {
                    responseError(commandNumber, e.getStatus().getDescription(), false);
                }
            },
            metadata);
    }

    private void deleteWalletHandler(String[] split, boolean isBlocking) {
        this.checkDeleteCommandArgs(split);

        Long commandNumber = this.commandCounter.incrementAndGet();

        String userId = split[1];
        String walletId = split[2];
        Integer nodeIndex = Integer.parseInt(split[3]);
        Integer nodeDelay = Integer.parseInt(split[4]);

        Metadata metadata = new Metadata();
        metadata.put(NODE_DELAY_KEY, String.valueOf(nodeDelay));
        metadata.put(SESSION_ID_KEY, (sessionId + ":" + String.valueOf(commandNumber)));

        if (isBlocking) {
            deleteWalletBlocking(commandNumber, userId, walletId, nodeIndex, metadata);
            return;
        }

        deleteWalletAsync(commandNumber, userId, walletId, nodeIndex, metadata);
    }

    private void balanceBlocking(Long commandNumber, String walletId, Integer nodeIndex, Metadata metadata) {
        Integer attempt = 0;
        while (attempt < nodes.size()) {
            try {
                ReadBalanceResponse response = nodes.get(nodeIndex).readBalance(walletId, metadata);
                responseSuccess(commandNumber, String.valueOf(response.getBalance()), true);
                return;
            } catch (StatusRuntimeException e) { // gRPC error
                
                if (isTimeout(e) && ++attempt < nodes.size()) {
                    nodeIndex = (nodeIndex + 1) % nodes.size();
                }

                else {
                    responseError(commandNumber, e.getStatus().getDescription(), true);
                    return;
                }
            }
        }
    }

    private void balanceAsync(
            Long commandNumber,
            String walletId,
            Integer nodeIndex,
            Metadata metadata) {

        balanceAsyncAttempt(commandNumber, walletId, nodeIndex, metadata, 0);
    }

    private void balanceAsyncAttempt(
            Long commandNumber,
            String walletId,
            Integer nodeIndex,
            Metadata metadata,
            Integer attempt) {

        int currentNode = (nodeIndex + attempt) % nodes.size();

        nodes.get(currentNode).readBalanceAsync(
            walletId,
            res -> responseSuccess(commandNumber, String.valueOf(res.getBalance()), false),
            e -> {
                if (isTimeout(e) && attempt + 1 < nodes.size()) {
                    balanceAsyncAttempt(
                        commandNumber, walletId,
                        nodeIndex, metadata, attempt + 1);
                } else {
                    responseError(commandNumber, e.getStatus().getDescription(), false);
                }
            },
            metadata);
    }


    private void balanceHandler(String[] split, boolean isBlocking) {
        this.checkBalanceCommandArgs(split);

        Long commandNumber = this.commandCounter.incrementAndGet();

        String walletId = split[1];
        Integer nodeIndex = Integer.parseInt(split[2]);
        Integer nodeDelay = Integer.parseInt(split[3]);

        Metadata metadata = new Metadata();
        metadata.put(NODE_DELAY_KEY, String.valueOf(nodeDelay));
        metadata.put(SESSION_ID_KEY, (sessionId + ":" + String.valueOf(commandNumber)));

        if (isBlocking) {
            balanceBlocking(commandNumber, walletId, nodeIndex, metadata);
            return;
        }

        balanceAsync(commandNumber, walletId, nodeIndex, metadata);
    }

    private void transferBlocking(
            Long commandNumber,
            String sourceUserId,
            String sourceWalletId,
            String destinationWalletId,
            Long amount,
            Integer nodeIndex,
            Metadata metadata) {

        Integer attempt = 0;
        while (attempt < nodes.size()) {
            try {
                TransferResponse response = nodes.get(nodeIndex).transfer(
                    sourceUserId,
                    sourceWalletId,
                    destinationWalletId,
                    amount,
                    metadata);
                responseSuccess(commandNumber, response.toString(), true);
                return;
            } catch (StatusRuntimeException e) { // gRPC error
                
                if (isTimeout(e) && ++attempt < nodes.size()) {
                    nodeIndex = (nodeIndex + 1) % nodes.size();
                }

                else {
                    responseError(commandNumber, e.getStatus().getDescription(), true);
                    return;
                }
            }
        }
    }

    private void transferAsync(
            Long commandNumber,
            String sourceUserId,
            String sourceWalletId,
            String destinationWalletId,
            Long amount,
            Integer nodeIndex,
            Metadata metadata) {

        transferAsyncAttempt(commandNumber, sourceUserId, sourceWalletId,
            destinationWalletId, amount, nodeIndex, metadata, 0);
    }

    private void transferAsyncAttempt(
            Long commandNumber,
            String sourceUserId,
            String sourceWalletId,
            String destinationWalletId,
            Long amount,
            Integer nodeIndex,
            Metadata metadata,
            Integer attempt) {

        int currentNode = (nodeIndex + attempt) % nodes.size();

        nodes.get(currentNode).transferAsync(
            sourceUserId,
            sourceWalletId,
            destinationWalletId,
            amount,
            res -> responseSuccess(commandNumber, res.toString(), false),
            e -> {
                if (isTimeout(e) && attempt + 1 < nodes.size()) {
                  
                } else {
                    responseError(commandNumber, e.getStatus().getDescription(), false);
                }
            },
            metadata);
    }

    private void transferHandler(String[] split, boolean isBlocking) {
        this.checkTransferCommandArgs(split);

        Long commandNumber = this.commandCounter.incrementAndGet();

        String sourceUserId = split[1];
        String sourceWalletId = split[2];
        String destinationWalletId = split[3];
        Long amount = Long.parseLong(split[4]);
        Integer nodeIndex = Integer.parseInt(split[5]);
        Integer nodeDelay = Integer.parseInt(split[6]);

        Metadata metadata = new Metadata();
        metadata.put(NODE_DELAY_KEY, String.valueOf(nodeDelay));
        metadata.put(SESSION_ID_KEY, (sessionId + ":" + String.valueOf(commandNumber)));

        if (isBlocking) {
            transferBlocking(commandNumber, sourceUserId, sourceWalletId, destinationWalletId, amount, nodeIndex, metadata);
            return;
        }

        transferAsync(commandNumber, sourceUserId, sourceWalletId, destinationWalletId, amount, nodeIndex, metadata);
    }

    private void debugBlockchainState(String[] split) {
        this.checkDebugBlockchainStateArgs(split);

        Long commandNumber = this.commandCounter.incrementAndGet();
        Integer nodeIndex = Integer.parseInt(split[1]);

        Metadata metadata = new Metadata();
        metadata.put(SESSION_ID_KEY, (sessionId + ":" + String.valueOf(commandNumber)));

        try {
            GetBlockchainStateResponse response = nodes.get(nodeIndex).getBlockchainState(metadata);
            responseSuccess(commandNumber, response.toString(), true);
        } catch (StatusRuntimeException e) {
            responseError(commandNumber, e.getStatus().getDescription(), true);
        }
    }

    private void pause(String[] split) {
        this.checkPauseArgs(split);

        Integer time;

        time = Integer.parseInt(split[1]);

        try {
            Thread.sleep(time * 1000);
        } catch (InterruptedException e) {
            throw new RuntimeException(e);
        }
    }

    private void checkCreateCommandArgs(String[] split) {
        // C|c <user_id> <wallet_id> <node_index> <node_delay>
        if (split.length != 5) {
            throw new IllegalArgumentException("Expected 5 arguments, got " + split.length);
        }

        if (!ID_PATTERN.matcher(split[1]).matches()) {
            throw new IllegalArgumentException(
                    "Expected User ID to be composed of ASCII alphanumeric characters, got \"" + split[1] + "\"");
        }

        if (!ID_PATTERN.matcher(split[2]).matches()) {
            throw new IllegalArgumentException(
                    "Expected Wallet ID to be composed of ASCII alphanumeric characters, got \"" + split[2] + "\"");
        }

        try {
            int nodeIndex = Integer.parseInt(split[3]);
            if (nodeIndex < 0 || nodeIndex >= this.nodes.size()) {
                throw new IllegalArgumentException("Node index must be between 0 and " + (this.nodes.size() - 1));
            }
            if (Integer.parseInt(split[4]) < 0) {
                throw new IllegalArgumentException("Node delay cannot be negative");
            }
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("Expected initial balance, node number, and node delay to be integers");
        }
    }

    private void checkDeleteCommandArgs(String[] split) {
        // E|e <user_id> <wallet_id> <node_index> <node_delay>
        if (split.length != 5) {
            throw new IllegalArgumentException("Expected 5 arguments, got " + split.length);
        }

        if (!ID_PATTERN.matcher(split[1]).matches()) {
            throw new IllegalArgumentException(
                    "Expected User ID to be composed of ASCII alphanumeric characters, got \"" + split[1] + "\"");
        }

        if (!ID_PATTERN.matcher(split[2]).matches()) {
            throw new IllegalArgumentException(
                    "Expected Wallet ID to be composed of ASCII alphanumeric characters, got \"" + split[2] + "\"");
        }

        try {
            int nodeIndex = Integer.parseInt(split[3]);
            if (nodeIndex < 0 || nodeIndex >= this.nodes.size()) {
                throw new IllegalArgumentException("Node index must be between 0 and " + (this.nodes.size() - 1));
            }
            if (Integer.parseInt(split[4]) < 0) {
                throw new IllegalArgumentException("Node delay cannot be negative");
            }
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("Expected node number and node delay to be integers");
        }
    }

    private void checkBalanceCommandArgs(String[] split) {
        // S|s <wallet_id> <node_index> <node_delay>
        if (split.length != 4) {
            throw new IllegalArgumentException("Expected 4 arguments, got " + split.length);
        }

        if (!ID_PATTERN.matcher(split[1]).matches()) {
            throw new IllegalArgumentException(
                    "Expected Wallet ID to be composed of ASCII alphanumeric characters, got \"" + split[1] + "\"");
        }

        try {
            int nodeIndex = Integer.parseInt(split[2]);
            if (nodeIndex < 0 || nodeIndex >= this.nodes.size()) {
                throw new IllegalArgumentException("Node index must be between 0 and " + (this.nodes.size() - 1));
            }
            if (Integer.parseInt(split[3]) < 0) {
                throw new IllegalArgumentException("Node delay cannot be negative");
            }
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("Expected node number and node delay to be integers");
        }
    }

    private void checkTransferCommandArgs(String[] split) {
        // T|t <source_user_id> <source_wallet_id> <destination_wallet_id> <amount>
        // <node_index> <node_delay>
        if (split.length != 7) {
            throw new IllegalArgumentException("Expected 7 arguments, got " + split.length);
        }

        if (!ID_PATTERN.matcher(split[1]).matches()) {
            throw new IllegalArgumentException(
                    "Expected Source User ID to be composed of ASCII alphanumeric characters, got \"" + split[1]
                            + "\"");
        }

        if (!ID_PATTERN.matcher(split[2]).matches()) {
            throw new IllegalArgumentException(
                    "Expected Source Wallet ID to be composed of ASCII alphanumeric characters, got \"" + split[2]
                            + "\"");
        }

        if (!ID_PATTERN.matcher(split[3]).matches()) {
            throw new IllegalArgumentException(
                    "Expected Destination Wallet ID to be composed of ASCII alphanumeric characters, got \"" + split[1]
                            + "\"");
        }

        try {
            if (Long.parseLong(split[4]) < 0) {
                throw new IllegalArgumentException("Amount cannot be negative");
            }
            int nodeIndex = Integer.parseInt(split[5]);
            if (nodeIndex < 0 || nodeIndex >= this.nodes.size()) {
                throw new IllegalArgumentException("Node index must be between 0 and " + (this.nodes.size() - 1));
            }
            if (Integer.parseInt(split[6]) < 0) {
                throw new IllegalArgumentException("Node delay cannot be negative");
            }
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("Expected amount, node number, and node delay to be integers");
        }
    }

    private void checkDebugBlockchainStateArgs(String[] split) {
        // B <node_index>
        if (split.length != 2) {
            throw new IllegalArgumentException("Expected 2 arguments, got " + split.length);
        }

        try {
            int nodeIndex = Integer.parseInt(split[1]);
            if (nodeIndex < 0 || nodeIndex >= this.nodes.size()) {
                throw new IllegalArgumentException("Node index must be between 0 and " + (this.nodes.size() - 1));
            }
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("Expected node index to be an integer");
        }
    }

    private void checkPauseArgs(String[] split) {
        // P <integer>
        if (split.length != 2) {
            throw new IllegalArgumentException("Expected 2 arguments, got " + split.length);
        }

        try {
            if (Integer.parseInt(split[1]) < 0) {
                throw new IllegalArgumentException("Pause time cannot be negative");
            }
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("Expected pause time to be an integer");
        }
    }

    private static void printUsage() {
        System.err.println("Usage:\n" +
                "- C|c <user_id> <wallet_id> <node_index> <node_delay>\n" +
                "- E|e <user_id> <wallet_id> <node_index> <node_delay>\n" +
                "- S|s <wallet_id> <node_index> <node_delay>\n" +
                "- T|t <source_user_id> <source_wallet_id> <destination_wallet_id> <amount> <node_index> <node_delay>\n"+
                "- B <node_index>\n" +
                "- P <integer>\n" +
                "- X");
    }
}
