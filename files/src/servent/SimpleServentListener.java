package servent;

import java.io.IOException;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;

import app.AppConfig;
import app.Cancellable;
import app.snapshot_bitcake.*;
import servent.handler.MessageHandler;
import servent.handler.NullHandler;
import servent.handler.PingHandler;
import servent.handler.PongHandler;
import servent.handler.TransactionHandler;
import servent.handler.snapshot.*;
import servent.message.BasicMessage;
import servent.message.Message;
import servent.message.MessageType;
import servent.message.snapshot.LLYMarkerMessage;
import servent.message.snapshot.LLYReturnValuesMessage;
import servent.message.snapshot.LLYRoundMessage;
import servent.message.snapshot.LLYTellMessage;
import servent.message.util.MessageUtil;

public class SimpleServentListener implements Runnable, Cancellable {

	private volatile boolean working = true;
	
	private SnapshotCollector snapshotCollector;
	
	public SimpleServentListener(SnapshotCollector snapshotCollector) {
		this.snapshotCollector = snapshotCollector;
	}

	/*
	 * Thread pool for executing the handlers. Each client will get it's own handler thread.
	 */
	private final ExecutorService threadPool = Executors.newWorkStealingPool();
	
	private List<Message> redMessages = new ArrayList<>();
	private AtomicBoolean isNodeFree=new AtomicBoolean(true);

	@Override
	public void run() {
		ServerSocket listenerSocket = null;
		try {
			listenerSocket = new ServerSocket(AppConfig.myServentInfo.getListenerPort(), 100);
			// If there is no connection after 1s, wake up and see if we should terminate.
			listenerSocket.setSoTimeout(3000);
		} catch (IOException e) {
			AppConfig.timestampedErrorPrint("Couldn't open listener socket on: " + AppConfig.myServentInfo.getListenerPort());
			System.exit(0);
		}

		while (working) {
			try {
				Message clientMessage;
				 // Lai-Yang stuff. Process any red messages we got before we got the marker.
				 // The marker contains the collector id, so we need to process that as our first red message.
				if (!AppConfig.isWhite.get() && redMessages.size() > 0) {
					clientMessage = redMessages.remove(0);
				} else {
					 // This blocks for up to 1s, after which SocketTimeoutException is thrown.
					Socket clientSocket = listenerSocket.accept();
					
					//GOT A MESSAGE! <3
					clientMessage = MessageUtil.readMessage(clientSocket);
				}
				synchronized (AppConfig.colorLock) {
					if (AppConfig.SNAPSHOT_TYPE == SnapshotType.CHANDY_LAMPORT) {
						if (!AppConfig.isWhite.get() && clientMessage.getMessageType() != MessageType.CL_MARKER) {
							ChandyLamportBitcakeManager clBitcakeManager =
									(ChandyLamportBitcakeManager)snapshotCollector.getBitcakeManager();

							clBitcakeManager.addChannelMessage(clientMessage);
						}
					} else if (AppConfig.SNAPSHOT_TYPE == SnapshotType.LAI_YANG) {
						if (!clientMessage.isWhite() && AppConfig.isWhite.get()) {
							/*
							 * If the message is red, we are white, and the message isn't a marker,
							 * then store it. We will get the marker soon, and then we will process
							 * this message. The point is, we need the marker to know who to send
							 * our info to, so this is the simplest way to work around that.
							 */
							if (clientMessage.getMessageType() != MessageType.LY_MARKER) {
								redMessages.add(clientMessage);
								continue;
							} else {
								LaiYangBitcakeManager lyBitcakeManager =
										(LaiYangBitcakeManager)snapshotCollector.getBitcakeManager();
								lyBitcakeManager.markerEvent(
										Integer.parseInt(clientMessage.getMessageText()), snapshotCollector);
							}
						}
					}
					else if(AppConfig.SNAPSHOT_TYPE == SnapshotType.LI_LAI_YANG){
						LiLaiYangBitcakeManager llyBitcakeManager = (LiLaiYangBitcakeManager)snapshotCollector.getBitcakeManager();
						switch (clientMessage.getMessageType()){
							case LLY_MARKER:
								//kad dobijemo marker zablokiramo cvor da nam ne poremete vrednosti
								isNodeFree.set(false);
								//ako je stara mkno poruka odbacujemo je
								if(((BasicMessage)clientMessage).getMkno()>=llyBitcakeManager.getMkno())
									llyBitcakeManager.markerEvent(((LLYMarkerMessage)clientMessage).getMaster(), (LLYMarkerMessage) clientMessage);
								else {
									System.out.println("manji mkno nego ocekivan nas: "+llyBitcakeManager.getMkno()+" u poruci:"+((BasicMessage)clientMessage).getMkno());
								}
								break;
							case LLY_TELL:
								if(((BasicMessage)clientMessage).getMkno()>=llyBitcakeManager.getMkno())
									llyBitcakeManager.tellEvent((LLYTellMessage) clientMessage);
								else {
									System.out.println("manji mkno nego ocekivan nas: "+llyBitcakeManager.getMkno()+" u poruci:"+((BasicMessage)clientMessage).getMkno());
								}
								break;
							case LLY_RETURN_VALUES:
								if(((BasicMessage)clientMessage).getMkno()<llyBitcakeManager.getMkno())
									System.out.println("GRESKA STIGLA JE STARA RETURN VALUES PORUKA,NESTO SE NIJE IZVRSILO ");

								llyBitcakeManager.returnValuesEvent((LLYReturnValuesMessage) clientMessage);
								//ako smo inicijator proverimo da li su svi susedi mozda zavrsili sljanje svhojin Runda poruka
								if(llyBitcakeManager.masterId==AppConfig.myServentInfo.getId())
									llyBitcakeManager.sendRound();
								else
                                    //ako nismo inicijator odblokiravamo ovaj cvoj jer je nejgova vrednost zabelezena
                                    isNodeFree.set(true);

								processRedMessages();
								break;
							case LLY_ROUNDS:
                                /*processRedMessages();
                                isNodeFree.get();*/
								llyBitcakeManager.roundEvent((LLYRoundMessage) clientMessage,false);
								break;
							default:
								//ako je poruka dosla posle snepsota sacuvamo je za obradu nakon reseta
								if(((BasicMessage)clientMessage).getMkno()>=llyBitcakeManager.getMkno() && !isNodeFree.get()) {
									redMessages.add(clientMessage);
									continue;
								}
						}

					}
				}
				MessageHandler messageHandler = new NullHandler(clientMessage);
				
				/*
				 * Each message type has it's own handler.
				 * If we can get away with stateless handlers, we will,
				 * because that way is much simpler and less error prone.
				 */
				switch (clientMessage.getMessageType()) {
				case PING:
					messageHandler = new PingHandler(clientMessage);
					break;
				case PONG:
					messageHandler = new PongHandler(clientMessage);
					break;
				case TRANSACTION:
					messageHandler = new TransactionHandler(clientMessage, snapshotCollector.getBitcakeManager());
					break;
				case NAIVE_ASK_AMOUNT:
					messageHandler = new NaiveAskAmountHandler(clientMessage, snapshotCollector.getBitcakeManager());
					break;
				case NAIVE_TELL_AMOUNT:
					messageHandler = new NaiveTellAmountHandler(clientMessage, snapshotCollector);
					break;
				case CL_MARKER:
					messageHandler = new CLMarkerHandler(clientMessage, snapshotCollector);
					break;
				case CL_TELL:
					messageHandler = new CLTellHandler(clientMessage, snapshotCollector);
					break;
				case LY_MARKER:
					messageHandler = new LYMarkerHandler();
					break;
				case LY_TELL:
					messageHandler = new LYTellHandler(clientMessage, snapshotCollector);
					break;
				case LLY_MARKER:
					messageHandler = new LLYMarkerHandler();
					break;
				case LLY_RETURN_VALUES:
					messageHandler = new LLYReturnMessageHandler();
					break;
				case LLY_TELL:
					messageHandler = new LLYTellHandler();
					break;
				case LLY_ROUNDS:
					messageHandler = new LLYRoundsHandler();
					break;
				case POISON:
					break;
				}
				
				threadPool.submit(messageHandler);
			} catch (SocketTimeoutException timeoutEx) {
				//Uncomment the next line to see that we are waking up every second.
//				AppConfig.timedStandardPrint("Waiting...");
			} catch (IOException e) {
				e.printStackTrace();
			}
		}
	}

	//obradi poruke koje cekaju da se sistem resetuje
	public void processRedMessages() {

		if (redMessages.isEmpty()) {
			System.out.println("Ne postoje ne obradjene crvene poruke, nastavljamo.");
		} else {
			System.out.println("Obradjujemo crvene poruke.");
			MessageHandler messageHandler = new NullHandler(redMessages.get(0));
			while (!redMessages.isEmpty()) {
				Message msg = redMessages.get(0);
				redMessages.remove(0);

				switch (msg.getMessageType()) {
					case PING:
						messageHandler = new PingHandler(msg);
						break;
					case PONG:
						messageHandler = new PongHandler(msg);
						break;
					case TRANSACTION:
						messageHandler = new TransactionHandler(msg, snapshotCollector.getBitcakeManager());
						break;
					case NAIVE_ASK_AMOUNT:
						messageHandler = new NaiveAskAmountHandler(msg, snapshotCollector.getBitcakeManager());
						break;
					case NAIVE_TELL_AMOUNT:
						messageHandler = new NaiveTellAmountHandler(msg, snapshotCollector);
						break;
					case POISON:
						break;
					default:
						System.out.println("POGRESAN TIP PORUKE, NE MOZE DA SE OBRADI TIP " + msg.getMessageType());
						break;
				}
				threadPool.submit(messageHandler);
			}
		}
	}

	@Override
	public void stop() {
		this.working = false;
	}

}
