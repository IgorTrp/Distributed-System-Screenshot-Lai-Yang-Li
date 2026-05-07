package servent.message.snapshot;

import app.ServentInfo;
import app.snapshot_bitcake.LLYSnapshotResult;
import app.snapshot_bitcake.LYSnapshotResult;
import servent.message.BasicMessage;
import servent.message.MessageType;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.Map;

public class LLYReturnValuesMessage extends BasicMessage implements Serializable {
    Map<Integer,LLYSnapshotResult> snapshotResults;
    public LLYReturnValuesMessage(ServentInfo sender, ServentInfo receiver, Map<Integer,LLYSnapshotResult> snapshotResult,int mkno) {
        super(MessageType.LLY_RETURN_VALUES, sender, receiver,mkno);
        this.snapshotResults=snapshotResult;

    }

    public Map<Integer,LLYSnapshotResult> getSnapshotResults() {
        return snapshotResults;
    }
    public synchronized void addSnapshotResults(int id,LLYSnapshotResult snapshotResult) {
        this.snapshotResults.put(id,snapshotResult);
    }
    public synchronized void removeSnapshotResults(int id) {
        this.snapshotResults.remove(id);
    }
}
