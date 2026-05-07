package app.snapshot_bitcake;

import app.AppConfig;
import app.ServentInfo;
import servent.message.MessageType;
import servent.message.snapshot.*;
import servent.message.util.MessageUtil;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

public class LiLaiYangBitcakeManager implements BitcakeManager{
    private final AtomicInteger currentAmount = new AtomicInteger(1000);

    //cuva vrednosti pre snepsota
    private final ConcurrentHashMap<Integer, Integer> sentHistory = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<Integer, Integer> receivedHistory = new ConcurrentHashMap<>();

    private volatile HashSet<Integer> idBorderSet=new HashSet<>();
    private volatile int mkno=0;
    private int roundNumber=0;
    private final AtomicBoolean firstMarkerEvent=new AtomicBoolean(true);
    private final AtomicBoolean returnValueAlreadySent=new AtomicBoolean(false);
    private final AtomicBoolean wasFirstRoundSent=new AtomicBoolean(false);
    public int masterId = -1;
    private ServentInfo parent = null;
    private final HashSet<Integer> blankNeighbors=new HashSet<>();
    private int rejectAskWithMkno=-1;


    //vrednosti za svoju decu i svoj region
    private ConcurrentHashMap<Integer,LLYSnapshotResult> childrenResult = new ConcurrentHashMap<>();
    public AtomicBoolean isFinishedRetrievingData =new AtomicBoolean(false);

    private ConcurrentHashMap<Integer, Boolean> wasTellMessageReceivedFromChild = new ConcurrentHashMap<>();
    private ConcurrentHashMap<Integer,Boolean> wasTellMessageSentToChild = new ConcurrentHashMap<>();

    private final SnapshotCollector collector;

    //Pamtimo poruke koje smo poslali kome, (kome i koje poruke)
    private ConcurrentHashMap<Integer, CopyOnWriteArrayList<Integer>>  allBroadcastedMessages=new ConcurrentHashMap<>();

    //pamtimo poruke koje su nam stigle po id-ju
    private ConcurrentHashMap<Integer,ConcurrentHashMap<Integer,LLYSnapshotResult>> allReceivedBroadcasts=new ConcurrentHashMap<>();
    //pamtimo vrednosti poruka koje su nam stigle
    private ConcurrentHashMap<Integer,CopyOnWriteArrayList<LLYRoundMessage>> receivedMessagesThisRound =new ConcurrentHashMap<>();



    public void takeSomeBitcakes(int amount) {
        currentAmount.getAndAdd(-amount);
    }
    public void addSomeBitcakes(int amount) {
        currentAmount.getAndAdd(amount);
    }
    public int getCurrentBitcakeAmount() {
        return currentAmount.get();
    }

    public LiLaiYangBitcakeManager(SnapshotCollector collector) {
            for (Integer neighbor : AppConfig.myServentInfo.getNeighbors()) {
                sentHistory.put(neighbor, 0);
                receivedHistory.put(neighbor, 0);
            }
            this.collector=collector;
    }


    public synchronized void markerEvent(int collectorId, LLYMarkerMessage msg) {
        if(msg.getMkno()==rejectAskWithMkno){
            System.out.println("Poruka odbijena jer je snepsot za mkno:+"+msg.getMkno()+"+ poruku odradjen ");
            return;
        }

        if(firstMarkerEvent.get()) {
            this.mkno++;
            AppConfig.myServentInfo.setMkno(AppConfig.myServentInfo.getMkno()+1);
        }


       //Ako smo zacetnik podesimo sebi mastera,mnko i posaljemo marker svim susedima
        if (collectorId == AppConfig.myServentInfo.getId() && firstMarkerEvent.get()) {
            masterId = collectorId;

            for (Integer neighborId : AppConfig.myServentInfo.getNeighbors()) {
                LLYMarkerMessage message=new LLYMarkerMessage(AppConfig.myServentInfo,AppConfig.getInfoById(neighborId),masterId,masterId,mkno);
                MessageUtil.sendMessage(message);
            }

        }
        //Ako nismo zacetnik
        else{
            //1.master poruke i cvora se razlikuju
            if(masterId!=-1 && masterId!= msg.getMaster()){
                System.out.println("Dobili smo poruku od staranog mastera "+msg.getMaster());
                int neighborId=msg.getOriginalSenderInfo().getId();
                if(masterId!=-1000) {
                    idBorderSet.add(msg.getMaster());
                    System.out.println("DODAJEMO ZA MASTERA " + masterId + " IDBORDER " + msg.getMaster());
                }
                //proverimo da li smo mu kojim slucajem vec poslali ask, ako jesmo ne moramo tell
               // if(!wasTellMessageSentToChild.containsKey(neighborId)) {
                LLYTellMessage res=new LLYTellMessage(AppConfig.myServentInfo,msg.getOriginalSenderInfo(),
                        sentHistory.get(neighborId),receivedHistory.get(neighborId),mkno,masterId);
                MessageUtil.sendMessage(res);
                wasTellMessageSentToChild.put(neighborId,true);
                //}
            }
            //2.dva ista mastera
            //posaljemo tell sa vrednostima kanala
            if(masterId!=-1 && masterId== msg.getMaster()){
                int neighborId=msg.getOriginalSenderInfo().getId();
                System.out.println("Dobili smo poruku od istog mastera, treba tell da odgovorimo ");
                //proverimo da li smo mu kojim slucajem vec poslali ask, ako jesmo ne moramo tell
                //if(!wasTellMessageSentToChild.containsKey(neighborId)) {
                LLYTellMessage res = new LLYTellMessage(AppConfig.myServentInfo, msg.getOriginalSenderInfo(),
                        sentHistory.get(neighborId), receivedHistory.get(neighborId), mkno,masterId);
                MessageUtil.sendMessage(res);
                wasTellMessageSentToChild.put(neighborId, true);
               // }
            }
            //3.master i nedefinisan master
            // zabelezimo ko nam je roditelj,master potom posaljemo svojoj deci markere
            if(masterId==-1 && masterId!= msg.getMaster()){
                parent=msg.getOriginalSenderInfo();
                System.out.println("Master nam nije definisan, cvor "+AppConfig.myServentInfo.getId()+", cvor "+parent.getId()+" postaje roditelj");
                masterId= msg.getMaster();
                for (Integer neighborId : AppConfig.myServentInfo.getNeighbors()) {
                    if(neighborId!=parent.getId()) {
                        LLYMarkerMessage message=new LLYMarkerMessage(AppConfig.myServentInfo,AppConfig.getInfoById(neighborId),masterId,masterId,mkno);
                        message.setMkno(mkno);
                        MessageUtil.sendMessage(message);
                    }
                }
            }
            //obelezimo da smo dobili ask poruku od tog cvora, ako smo dobili od svih proverimo mozemo li vrednost da vrnemo
            if(!returnValueAlreadySent.get())
                sendReturnValue();
        }
        firstMarkerEvent.set(false);

    }

    public synchronized void tellEvent(LLYTellMessage clientMessage) {
        //Pamcenje vredosti kanala suseda iz Li Laj Jang algoritma nije potrebno jer cemo na kraju imati sve vrednosti u zacetnicima
        if(masterId!=clientMessage.getMaster()) {
            idBorderSet.add(clientMessage.getMaster());
            System.out.println("DODAJEMO ZA MASTERA "+masterId+" IDBORDER "+clientMessage.getMaster());
        }

        wasTellMessageReceivedFromChild.put(clientMessage.getOriginalSenderInfo().getId(),true);
        if(!returnValueAlreadySent.get())
            sendReturnValue();
    }


    public synchronized void returnValuesEvent(LLYReturnValuesMessage clientMessage) {
        //zapamtimo vrednosti dece koje koje su stigle u poruci
        for (Map.Entry<Integer, LLYSnapshotResult> s:clientMessage.getSnapshotResults().entrySet()) {
            if (childrenResult.containsKey(s.getKey()))
                System.out.println("OVAJ CVOR " + AppConfig.myServentInfo.getId() + " VEC IMA ZAPAMCENU VREDNOST ZA ID " + s.getKey() + " IZ OVE PORUKE!");
            else {
                childrenResult.put(s.getKey(), s.getValue());
                idBorderSet.addAll(s.getValue().getIdBorderSet());
                idBorderSet.remove(masterId);
                System.out.println("RETURN VALUE ID BORDER SET" + idBorderSet);
            }
        }
        //belezimo da smo primili povratnu poruku od cvora, kad primimo od svih cvorova vracamo mi svoju povratnu poruku
        wasTellMessageReceivedFromChild.put(clientMessage.getOriginalSenderInfo().getId(),true);
        //javaljamo roditelju da ne ocekuje da nam posalje tell
        wasTellMessageSentToChild.put(clientMessage.getOriginalSenderInfo().getId(),true);
        sendReturnValue();
    }


    public synchronized void sendReturnValue(){
        //Proveravamo jesmo li dobili odgovore od sve dece
        if (wasTellMessageReceivedFromChild.size()<(AppConfig.myServentInfo.getNeighbors().size()-(parent==null?0:1))) {
            return;
        }
        //Proveravamo jesmo li poslali tell svima
        if (wasTellMessageSentToChild.size()<(AppConfig.myServentInfo.getNeighbors().size()-(parent==null?0:1))) {
            return;
        }
        System.out.println("Primili smo za svu decu"+wasTellMessageReceivedFromChild);
        System.out.println("Poslali smo svoj deci"+wasTellMessageSentToChild);
        //Posto moze vise puta da se udje u ovu funkciju zbog kasnjenja sistema jer nije fifo, ovo obezbedjuje da samo jednom moze da se posalje nazad
        if(!returnValueAlreadySent.get())
            returnValueAlreadySent.set(true);
        else
            return;
        //U podatke o deci podatke i o sebi
        System.out.println("SALJEMO ID BORDER SET"+idBorderSet);
        LLYSnapshotResult snapshotResult = new LLYSnapshotResult(AppConfig.myServentInfo.getId(), getCurrentBitcakeAmount(),
                sentHistory, receivedHistory, new HashSet<>(idBorderSet), masterId);
        childrenResult.put(AppConfig.myServentInfo.getId(), snapshotResult);


        //Ako jesmo dobili od svih odgovor saljemo svoje stanje roditelju ako nismo zacetnik
        if(AppConfig.myServentInfo.getId()!=masterId) {
            LLYReturnValuesMessage reponse = new LLYReturnValuesMessage(AppConfig.myServentInfo, parent, new ConcurrentHashMap<>(childrenResult),mkno);
            MessageUtil.sendMessage(reponse);

            parent=null;
            masterId=-1;
            //ako nam slucajno dodje neki zalutali ask odbicemo ga
            rejectAskWithMkno=mkno;
            firstMarkerEvent.set(true);
            wasTellMessageReceivedFromChild = new ConcurrentHashMap<>();
            wasTellMessageSentToChild = new ConcurrentHashMap<>();
            returnValueAlreadySent.set(false);
            idBorderSet.clear();//
            childrenResult = new ConcurrentHashMap<>();
        }
        //Ako jesmo zacetnik sacuvamo sve podatke koje smo dobili u preglednom formatu koji mozemo da brodkastujemo
        else {
            isFinishedRetrievingData.set(true);
            sendRound();
        }
    }

    public synchronized void sendRound() {

        if(!isFinishedRetrievingData.get())
            return;

        //ako smo jedini zacetnik preskocimo slanje i odemo na racunanje
        if (idBorderSet.isEmpty()){
            System.out.println(idBorderSet+" Id border set");
            if(AppConfig.myServentInfo.getId()!=masterId)
                System.out.println("USLI SMO U SENDROUND A NISMO ZACETNIK");
            roundEvent(null,false);
        return;
        }

        //prvu rundu saljemo svima
        if(!wasFirstRoundSent.get()){System.out.println("Prva rudna");
            //stavimo sebe u brodkast poruku jer nemamo nista drugo da bordkastujemo
            ConcurrentHashMap<Integer,ConcurrentHashMap<Integer,LLYSnapshotResult>> send=new ConcurrentHashMap<>();
            send.put(AppConfig.myServentInfo.getId(),childrenResult);

            //posaljemo susedima poruke o sebi
            for(Integer i:idBorderSet){
                LLYRoundMessage broadcast=new LLYRoundMessage(MessageType.LLY_ROUNDS, AppConfig.myServentInfo,
                        AppConfig.getInfoById(i), mkno, masterId,0, false,
                        send);

                MessageUtil.sendMessage(broadcast);
                editAllBroadcastedMessages(i,masterId);
            }
            wasFirstRoundSent.set(true);

            //pokusamo opet da posaljemo, jer je u medjuvremenu stigla poslednja poruka
            if(receivedMessagesThisRound.containsKey(0) && receivedMessagesThisRound.get(0).size()==idBorderSet.size())
                sendRound();
        }
        else{
            System.out.println("idBorderset:"+idBorderSet+" round:"+roundNumber);
            if(!receivedMessagesThisRound.containsKey(roundNumber))
                System.out.println("ne sadrzi kljuc "+roundNumber);


            //proverimo da smo dobili brodkaste od svih ostalih suseda
            if(!receivedMessagesThisRound.containsKey(roundNumber)
            || receivedMessagesThisRound.get(roundNumber).size()!=idBorderSet.size())
                return;

            boolean sendBlank=true;
            //proverimo sta mozemo kom susedu da posaljemo i posaljemo
            for(Integer i :idBorderSet) {
                ConcurrentHashMap<Integer, ConcurrentHashMap<Integer, LLYSnapshotResult>> send = new ConcurrentHashMap<>();

                //ako je blank poruka preskacemo je
                for (LLYRoundMessage c : receivedMessagesThisRound.get(roundNumber)){
                    if(c.blank)
                        continue;

                    //key su porekla brodkast poruka
                    for (Integer key : c.results.keySet()) {
                        //brodkast ne vracamo svom cvoru
                        if (key.intValue() != i.intValue())
                            if (allBroadcastedMessages.get(i) == null || !allBroadcastedMessages.get(i).contains(key)) {
                                send.put(key, c.results.get(key));
                                editAllBroadcastedMessages(i, key);
                                sendBlank = false;
                            }
                    }
                    if(!send.isEmpty()) {
                        LLYRoundMessage sent = new LLYRoundMessage(MessageType.LLY_ROUNDS, AppConfig.myServentInfo, AppConfig.getInfoById(i)
                                , mkno, masterId,roundNumber+1, false, send);
                        MessageUtil.sendMessage(sent);
                    }
                }
            }
            //Ako nismo nista poslali saljemo blank poruke
            if(sendBlank)
                for(Integer i:idBorderSet) {
                    LLYRoundMessage roundMessage = new LLYRoundMessage(MessageType.LLY_ROUNDS, AppConfig.myServentInfo,
                            AppConfig.getInfoById(i), mkno, masterId,roundNumber+1, true, null);
                    MessageUtil.sendMessage(roundMessage);
                }
            roundNumber++;
            if(receivedMessagesThisRound.containsKey(roundNumber) && receivedMessagesThisRound.get(roundNumber).size()==idBorderSet.size()-blankNeighbors.size())
                roundEvent(null,true);
        }
    }



    public synchronized void roundEvent(LLYRoundMessage msg,boolean specialCase){
        //specijalan slucaj nam dozvoljava da preskocimo cuvanje poruke, kako bismo izvrsili kod ispod koji se nije izvrsio zbog kasnjenja poruka
        if(!specialCase)
            if(msg!=null) {
                if (receivedMessagesThisRound.containsKey(msg.roundNumber) && receivedMessagesThisRound.get(msg.roundNumber).contains(msg)) {
                    System.out.println("Dobili smo istu poruku ,odbacujemo je" + msg);
                    return;
                }
                editReceivedMessagesThisRound(msg.roundNumber, msg);
            }
            else {
                editReceivedMessagesThisRound(roundNumber, null);
                System.out.println("Mi smo jedini zacetnik");
            }


        //ako nismo dobili odgovore od svih suseda izlazimo
        if(msg != null || specialCase)
        if(!receivedMessagesThisRound.containsKey(roundNumber) || (receivedMessagesThisRound.containsKey(roundNumber) &&
                receivedMessagesThisRound.get(roundNumber).size()<idBorderSet.size())) {
            System.out.println("Nismo primili poruke od svih regiona, cuvamo poruku i izlazimo iz funkcije");
            return;
        }


        ConcurrentHashMap<Integer, LLYSnapshotResult> allValuesRaww = new ConcurrentHashMap<>();
        for (int i : allReceivedBroadcasts.keySet())
            allValuesRaww.putAll(allReceivedBroadcasts.get(i));
        for (int i : allValuesRaww.keySet())
            System.out.println("U REGIONU POSTOJI " + allValuesRaww.get(i).getServentId());


        boolean allBlank=true;
        if(!receivedMessagesThisRound.isEmpty() && !idBorderSet.isEmpty())
            for (LLYRoundMessage m: receivedMessagesThisRound.get(roundNumber))
                if(!m.blank) {
                    allBlank = false;
                    break;
                }
                else
                    blankNeighbors.add(m.getOriginalSenderInfo().getId());

        if(idBorderSet.isEmpty()) System.out.println("Paznja, idBorderSet je prazan");
        //ako nisu sve blank cuvamo vrednosti i belezimo sta smo dobili od koga
        if(!isFinishedRetrievingData.get() || (!allBlank && !idBorderSet.isEmpty())){
            for(LLYRoundMessage message: receivedMessagesThisRound.get(roundNumber)){
                //<Posiljalac,<Poreklo,Podaci o cvorovima i kanalima>>
                //<Integer,ConcurrentHashMap<Integer, LLYSnapshotResult>>
                if(!message.blank)
                    for(Map.Entry<Integer,ConcurrentHashMap<Integer, LLYSnapshotResult>> c:message.results.entrySet()){
                        int messageOrigin=c.getKey();
                        int messageSender=message.getOriginalSenderInfo().getId();

                        if(allBroadcastedMessages.containsKey(messageSender)) {
                            //ne moze ovako
                            try {
                                allBroadcastedMessages.get(messageSender);//ako ovde pukne
                            }
                            catch (NullPointerException ex){
                                continue;
                            }

                            CopyOnWriteArrayList<Integer> sentMessages=allBroadcastedMessages.get(messageSender);

                            //ako od njega nismo primili ovu poruku, belezimo da jesmo
                            if(!sentMessages.contains(messageOrigin)) {
                                if(!allReceivedBroadcasts.containsKey(messageOrigin))
                                    allReceivedBroadcasts.put(messageOrigin,c.getValue());
                                editAllBroadcastedMessages(messageSender ,messageOrigin);
                            }
                        }
                        //ako do sad nismo nista primili od njega
                        else {
                            if(!allReceivedBroadcasts.containsKey(messageOrigin))
                                allReceivedBroadcasts.put(messageOrigin,c.getValue());
                            editAllBroadcastedMessages(messageSender ,messageOrigin);
                        }
                    }
            }
            sendRound();
        }
        //Ako smo dobili sve blank poruke, ispisujemo rezultat i resetujemo sve
        else//ovaj deo se preskoci ako prvos tigne poruka 1 pa 0 jer se ostatak poruke ne izvrsi
        if(isFinishedRetrievingData.get()){
            System.out.println("Usli smo u poslednju rudnu");
            //dodajemo vrednost sebe ovde kako bismo imali sve vrednosti

            //provera da li smo dobili blank of svih suseda, ako nismo izlazimo
            if(blankNeighbors.size()<idBorderSet.size()){
                System.out.println("Nismo dobili blank od svih suseda,cekamo ostale");
                return;
            }

            for(Integer i:idBorderSet) {
                LLYRoundMessage roundMessage = new LLYRoundMessage(MessageType.LLY_ROUNDS, AppConfig.myServentInfo,
                        AppConfig.getInfoById(i), mkno, masterId,roundNumber+1, true, null);
                MessageUtil.sendMessage(roundMessage);
            }

            allReceivedBroadcasts.put(masterId, childrenResult);
            ConcurrentHashMap<Integer, LLYSnapshotResult> allValuesRaw = new ConcurrentHashMap<>();
            ConcurrentHashMap<String, Integer> allValues = new ConcurrentHashMap<>();

            for (int i : allReceivedBroadcasts.keySet())
                allValuesRaw.putAll(allReceivedBroadcasts.get(i));

            for (int i : allValuesRaw.keySet()) {
                System.out.println("POSTOJI VREDNOST ZA " + allValuesRaw.get(i).getServentId());
            }


            //oslobadjamo memoriju
            allReceivedBroadcasts = new ConcurrentHashMap<>();
            allBroadcastedMessages = new ConcurrentHashMap<>();
            receivedMessagesThisRound = new ConcurrentHashMap<>();

            for (int i : allValuesRaw.keySet()) {

                allValues.put(Integer.toString(i), allValuesRaw.get(i).getRecordedAmount());

                //cuvamo vrednosti kanala ako u njima
                ArrayList<Integer> neighbors = (ArrayList<Integer>) AppConfig.getInfoById(allValuesRaw.get(i).getServentId()).getNeighbors();
                for (Integer sused : neighbors) {
                    int channelValue = allValuesRaw.get(i).getSentHistory().get(sused) - allValuesRaw.get(sused).getReceivedHistory().get(i);
                    if (channelValue > 0) allValues.put(i + "->" + sused, channelValue);
                    if (channelValue < 0)
                        System.out.println("VREDNOST KANALA JE MANJA OD 0 " + i + ": " + allValuesRaw.get(i).getSentHistory().get(sused) +
                                " - " + sused + ": " + allValuesRaw.get(sused).getReceivedHistory().get(i) + " = " + channelValue);
                }
            }
            int numberOfInitiators = idBorderSet.size() + 1;
            childrenResult = new ConcurrentHashMap<>();
            masterId = -1;
            isFinishedRetrievingData.set(false);
            idBorderSet.clear();
            wasTellMessageReceivedFromChild = new ConcurrentHashMap<>();
            wasTellMessageSentToChild = new ConcurrentHashMap<>();
            firstMarkerEvent.set(true);
            returnValueAlreadySent.set(false);
            wasFirstRoundSent.set(false);
            blankNeighbors.clear();
            parent=null;


            collector.addLLYSnapshotInfo(allValues, numberOfInitiators);
            //tek ovde zavrsavanam sa ovim cvrorom
            }
            else{
            System.out.println("Pokusla smo da udjemo u posledjnu rundu pre nego sto smo dobili rezultate od sve dece");
        }


        }

    //metoda koja dozvoljava samo jednoj niti da izmeni vrednost u trenutku kako ne bi doslo do prekopisanja
    public synchronized void editAllBroadcastedMessages(int key,Integer singleValue) {
        allBroadcastedMessages.computeIfAbsent(key, k -> new CopyOnWriteArrayList<>()).addIfAbsent(singleValue);
    }

    public synchronized void editReceivedMessagesThisRound(int roundNumber,LLYRoundMessage msg) {
        receivedMessagesThisRound.computeIfAbsent(roundNumber, k -> new CopyOnWriteArrayList<>()).add(msg);
    }



    public void recordSentTransaction(int neighbor, int amount) {
        sentHistory.compute(neighbor, (key, oldValue) -> (oldValue == null ? 0 : oldValue) + amount);
    }

    public void recordReceivedTransaction(int neighbor, int amount) {
        receivedHistory.compute(neighbor, (key, oldValue) -> (oldValue == null ? 0 : oldValue) + amount);
    }


    public int getMkno() {
        return mkno;
    }

}
