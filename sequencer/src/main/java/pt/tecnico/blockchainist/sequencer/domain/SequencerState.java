package pt.tecnico.blockchainist.sequencer.domain;

import java.util.HashMap;
import java.util.Map;

import pt.tecnico.blockchainist.contract.Transaction;
import pt.tecnico.blockchainist.util.DebugLog;

public class SequencerState {

    private int sequenceNumber = 0;
    private final Map<Integer, Transaction> transactions = new HashMap<>(); // Map to store transactions with their assigned sequence numbers.

    public synchronized int addTransaction(Transaction tx) {
        if (tx == null) {
            throw new IllegalArgumentException("Transaction cannot be null");
        }

        // Assign the current sequence number to the transaction and then increment it for the next transaction.
        int seq = sequenceNumber++; 
        transactions.put(seq, tx);
        DebugLog.log("SequencerState", "Transaction added with sequence number: " + seq);
        return seq;
    }

    public synchronized Transaction getTransaction(int seq) {
        Transaction tx = transactions.get(seq);
        if (tx == null) {
            DebugLog.log("SequencerState", "Transaction not found for sequence number: " + seq);
        }
        return tx;
    }
}
