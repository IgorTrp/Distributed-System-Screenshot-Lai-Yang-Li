package app.snapshot_bitcake;

import java.io.Serializable;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;


public class LLYSnapshotResult implements Serializable {

    private int serventId;
    private int recordedAmount;
    private int master;

    private volatile ConcurrentHashMap<Integer, Integer> sentHistory;
    private volatile ConcurrentHashMap<Integer, Integer> receivedHistory;
    private volatile HashSet<Integer> idBorderSet;

    public LLYSnapshotResult(int serventId, int recordedAmount,
                             ConcurrentHashMap<Integer, Integer> sentHistory, ConcurrentHashMap<Integer, Integer> receivedHistory, HashSet<Integer> idBorderSet, int master) {
        this.serventId = serventId;
        this.recordedAmount = recordedAmount;
        this.sentHistory = sentHistory;
        this.receivedHistory = receivedHistory;
        this.master=master;
        this.idBorderSet =idBorderSet;
    }

    public int getServentId() {
        return serventId;
    }
    public int getRecordedAmount() {
        return recordedAmount;
    }
    public ConcurrentHashMap<Integer, Integer> getSentHistory() {return sentHistory;}
    public ConcurrentHashMap<Integer, Integer> getReceivedHistory() {return receivedHistory;}

    public void putSentHistory(int id, int value) {
        if(!sentHistory.containsKey(id) && sentHistory.get(id)!=value) {
            System.out.println("VREDNOST SLANJA ZA CVOR " + id + " JE VEC DEFINISANA. " + sentHistory.get(id) + " VREDONST CE BITI ZAMENEJA TRENUTNOM " + value);
            sentHistory.replace(id, value);
        }
        else
            sentHistory.put(id,value);
        }
    public void putReceivedHistory(int id, int value) {
        if(!receivedHistory.containsKey(id) && receivedHistory.get(id)!=value) {
            System.out.println("VREDNOST PRIMANJA ZA CVOR " + id + " JE VEC DEFINISANA. " + receivedHistory.get(id) + " VREDONST CE BITI ZAMENEJA TRENUTNOM " + value);
            receivedHistory.replace(id, value);
        }
        else
            receivedHistory.put(id,value);
    }


    public void setMaster(int master) {
        this.master = master;
    }
    public int getMaster() {
        return master;
    }

    public HashSet<Integer> getIdBorderSet() {
        return idBorderSet;
    }

    public void addIdBorderSet(List<Integer> idBorderSet) {
        this.idBorderSet.addAll(idBorderSet);
    }
}
