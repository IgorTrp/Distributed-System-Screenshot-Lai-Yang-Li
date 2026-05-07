package app.snapshot_bitcake;

import java.util.concurrent.ConcurrentHashMap;

public class NodeValues {
    private int id;
    private int bitcake;
    private ConcurrentHashMap<Integer,Integer> sentMessages;
    private ConcurrentHashMap<Integer,Integer> receivedMessages;

    public NodeValues(int id, int bitcake, ConcurrentHashMap<Integer, Integer> sentMessages, ConcurrentHashMap<Integer, Integer> receivedMessages) {
        this.id = id;
        this.bitcake = bitcake;
        this.sentMessages = sentMessages;
        this.receivedMessages = receivedMessages;
    }

    public int getId() {
        return id;
    }

    public int getBitcake() {
        return bitcake;
    }

    public ConcurrentHashMap<Integer, Integer> getSentMessages() {
        return sentMessages;
    }

    public ConcurrentHashMap<Integer, Integer> getReceivedMessages() {
        return receivedMessages;
    }
}
