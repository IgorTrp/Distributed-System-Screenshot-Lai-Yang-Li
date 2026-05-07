package servent.message.snapshot;

import app.ServentInfo;
import servent.message.BasicMessage;
import servent.message.MessageType;

import java.util.ArrayList;

public class LLYTellMessage extends BasicMessage {

    private static final long serialVersionUID = 3116394054726162318L;
    private int sentHistory;
    private int receivedHistory;
    private int master;


    public LLYTellMessage(ServentInfo sender, ServentInfo receiver,int sentHistory, int receivedHistory,int mkno,int masterId) {
        super(MessageType.LLY_TELL, sender, receiver,mkno);
        this.receivedHistory = receivedHistory;
        this.sentHistory=sentHistory;
        this.master=masterId;
    }

    public int getSentHistory() {
        return sentHistory;
    }
    public int getReceivedHistory() {
        return receivedHistory;
    }

    public int getMaster() {
        return master;
    }
}
