package servent.message.snapshot;

import app.AppConfig;
import app.ServentInfo;
import servent.message.BasicMessage;
import servent.message.Message;
import servent.message.MessageType;

import java.util.ArrayList;
import java.util.List;

public class LLYMarkerMessage extends BasicMessage {

    private int master;
    public LLYMarkerMessage(ServentInfo sender, ServentInfo receiver, int collectorId,int master,int mkno) {
        super(MessageType.LLY_MARKER, sender, receiver, mkno);
        this.master=master;
    }

    public synchronized int getMaster() {
        return master;
    }
    public synchronized void setMaster(int master) {
        this.master = master;
    }
    public int getCollectorId(){
        return super.getRoute().get(0).getId();
    }



    @Override
    public String toString() {
        if(getReceiverInfo()==null){
            System.out.println("RISIVER JE NULL "+getMessageType()+"ORiginal sendaer "+originalSenderInfo.getId());
        }

        return "[Sender:" + getOriginalSenderInfo().getId() + "|Master:" + master + "|" + getMessageType() + "|Receiver:" +
                    getReceiverInfo().getId() +"|mkno:"+ super.getMkno() +"]";


    }
}
