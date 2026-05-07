package servent.message.snapshot;

import app.AppConfig;
import app.ServentInfo;
import app.snapshot_bitcake.LLYSnapshotResult;
import app.snapshot_bitcake.NodeValues;
import servent.message.BasicMessage;
import servent.message.MessageType;
import java.util.concurrent.ConcurrentHashMap;

public class LLYRoundMessage extends BasicMessage {
    public int mkno;
    public int master;
    public int roundNumber;
    //cuva vrednosti za region
    //<origin,<cvorId,value>>
    public ConcurrentHashMap<Integer,ConcurrentHashMap<Integer, LLYSnapshotResult>> results;
    public boolean blank;


    public LLYRoundMessage(MessageType type, ServentInfo originalSenderInfo, ServentInfo receiverInfo, int mkno, int master,int roundNumber
    , boolean blank, ConcurrentHashMap<Integer,ConcurrentHashMap<Integer, LLYSnapshotResult>> results) {
        super(type, originalSenderInfo, receiverInfo,mkno);
        this.mkno=mkno;
        this.master=master;
        this.blank=blank;
        this.results=results;
        this.roundNumber=roundNumber;


    }

    public int getMkno() {
        return mkno;
    }

    public void setMkno(int mkno) {
        this.mkno = mkno;
    }

    @Override
    public String toString() {
        if(getReceiverInfo()==null){
            System.out.println("RISIVER JE NULL "+getMessageType()+" Original sender "+originalSenderInfo.getId());
        }

        return "[Sender:" + getOriginalSenderInfo().getId() + "|Values for:" + (!blank ?results.keySet():"None") + "|" + getMessageType() + "|Receiver:" +
                getReceiverInfo().getId() + "|Blank:"+blank+"|roundNumber:"+roundNumber+"]";


    }

    @Override
    public boolean equals(Object obj) {
        if(!(obj instanceof LLYRoundMessage))
            return false;
        if(((LLYRoundMessage)obj).getOriginalSenderInfo()!=this.getOriginalSenderInfo())
            return false;

        return ((LLYRoundMessage) obj).roundNumber == this.roundNumber;

    }
}
