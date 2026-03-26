package pt.tecnico.blockchainist.node.domain;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import pt.tecnico.blockchainist.contract.Block;
import pt.tecnico.blockchainist.contract.CreateWalletRequest;
import pt.tecnico.blockchainist.contract.DeleteWalletRequest;
import pt.tecnico.blockchainist.contract.Transaction;
import pt.tecnico.blockchainist.contract.TransferRequest;
import pt.tecnico.blockchainist.util.DebugLog;

public class NodeState {
    
    private class Wallet {
        String ownerId;
        long balance;
        
        Wallet(String ownerId, long balance) {
            this.ownerId = ownerId;
            this.balance = balance;
        }
    }

    private final Map<String, Wallet> wallets = new HashMap<>();
    private final List<Block> blockchain = new ArrayList<>();
    
    // Map to store execution errors indexed by the full transaction_id
    private final Map<String, String> executionErrors = new HashMap<>();
    
    
    private int appliedBlocksCount = 0;

    public NodeState() {
        wallets.put("bc", new Wallet("BC", 1000));
    }

    public synchronized void applyBlock(Block block) {
        for (Transaction txn : block.getTransactionsList()) {
            applyTransactionInternal(txn);
        }
        blockchain.add(block);
        appliedBlocksCount++;
    }

    private void applyTransactionInternal(Transaction txn) {
        String txnId = txn.getTransactionId();
        try {
            switch (txn.getOperationCase()) {
                case CREATE_WALLET:
                    createWalletInternal(txn.getCreateWallet());
                    break;
                case DELETE_WALLET:
                    deleteWalletInternal(txn.getDeleteWallet());
                    break;
                case TRANSFER:
                    transferInternal(txn.getTransfer());
                    break;
                default:
                    break;
            }
        } catch (Exception e) {
            DebugLog.log("NodeState", "Transaction " + txnId + " failed execution: " + e.getMessage());
            executionErrors.put(txnId, e.getMessage());
        }
    }

    private void createWalletInternal(CreateWalletRequest request) {
        if (wallets.containsKey(request.getWalletId())) {
            throw new IllegalStateException("Wallet already exists: " + request.getWalletId());
        }
        wallets.put(request.getWalletId(), new Wallet(request.getUserId(), 0));
    }

    private void deleteWalletInternal(DeleteWalletRequest request) {
        String walletId = request.getWalletId();
        Wallet w = wallets.get(walletId);
        if (w == null) throw new IllegalStateException("Wallet not found: " + walletId);
        if (!w.ownerId.equals(request.getUserId())) throw new IllegalStateException("Wallet does not belong to user");
        if (w.balance != 0) throw new IllegalStateException("Wallet balance is not zero");
        
        wallets.remove(walletId);
    }

    private void transferInternal(TransferRequest request) {
        Wallet src = wallets.get(request.getSrcWalletId());
        Wallet dst = wallets.get(request.getDstWalletId());
        long amount = request.getValue();
        
        if (amount <= 0) throw new IllegalStateException("Amount must be positive");
        if (src == null) throw new IllegalStateException("Source wallet not found");
        if (dst == null) throw new IllegalStateException("Destination wallet not found");
        if (!src.ownerId.equals(request.getSrcUserId())) throw new IllegalStateException("Source wallet does not belong to user");
        if (src.balance < amount) throw new IllegalStateException("Insufficient balance");
        if (src.equals(dst)) throw new IllegalStateException("Source and destination wallets are the same");

        src.balance -= amount;
        dst.balance += amount;
    }

    public synchronized String getExecutionError(String txnId) {
        return executionErrors.get(txnId);
    }

    public synchronized int getAppliedBlocksCount() {
        return appliedBlocksCount;
    }

    public synchronized long readBalance(String walletId) {
        Wallet w = wallets.get(walletId);
        if (w == null) throw new IllegalArgumentException("Wallet not found: " + walletId);
        return w.balance;
    }

    public synchronized List<Transaction> getBlockchain() {
        List<Transaction> allTxns = new ArrayList<>();
        for (Block b : blockchain) {
            allTxns.addAll(b.getTransactionsList());
        }
        return allTxns;
    }
}
