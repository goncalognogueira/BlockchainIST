package pt.tecnico.blockchainist.sequencer.domain;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

import pt.tecnico.blockchainist.contract.Block;
import pt.tecnico.blockchainist.contract.Transaction;
import pt.tecnico.blockchainist.util.DebugLog;

public class SequencerState {

    private final int maxBlockSize;
    private final int blockTimeout;

    private final ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();
    private ScheduledFuture<?> timeoutTask;

    private int sequenceNumber = 0;
    private final Map<String, Integer> seenTransactions = new HashMap<>(); // Map that stores all seen transactions id and the block they where assigned
    private final List<Transaction> pending = new ArrayList<>(); 
    private final Map<Integer, Block> blocks = new HashMap<>(); // Map to store blocks with their assigned sequence numbers

    public SequencerState(int maxBlockSize, int blockTimeout) {
        this.maxBlockSize = maxBlockSize;
        this.blockTimeout = blockTimeout;
        blockTimer(); // Start the first timer
    }

    public synchronized int addTransaction(Transaction tx) {
        if (tx == null) {
            throw new IllegalArgumentException("Transaction cannot be null");
        }

        String txId = tx.getTransactionId();
        if (seenTransactions.containsKey(txId)){
            DebugLog.log("SequencerState", "Duplicate transaction received for transaction id: " + txId);
            return seenTransactions.get(txId); // Return block where the already seen transactions is
        }
        
        pending.add(tx); 
        int seq = sequenceNumber;
        seenTransactions.put(txId, seq);
        
        if (pending.size() == maxBlockSize){
            createBlock();
        }
        DebugLog.log("SequencerState", "Transaction received and added to block with sequence number: " + seq);
        return seq;
    }

    public synchronized Block getBlock(int seq) {
        Block block = blocks.get(seq);
        return block;
    }

    private void blockTimer(){
        if (timeoutTask != null) timeoutTask.cancel(false);
        timeoutTask = scheduler.schedule(() -> {
            DebugLog.log("SequencerState", "Timer ended block being closed");
            createBlock();
        }, blockTimeout, TimeUnit.SECONDS);
    }

    private synchronized void createBlock(){
        DebugLog.log("SequencerState", "Block being closed wiht number: " + sequenceNumber);
        if (pending.isEmpty()){
            blockTimer();
            return;
        }

        Block block = Block.newBuilder()
            .addAllTransactions(pending)
            .build();

        pending.clear();

        blocks.put(sequenceNumber, block);
        sequenceNumber++;
        blockTimer(); // Restart after block is created
    }
}
