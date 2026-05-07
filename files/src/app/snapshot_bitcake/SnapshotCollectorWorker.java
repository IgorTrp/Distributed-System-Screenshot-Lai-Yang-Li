package app.snapshot_bitcake;

import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import app.AppConfig;
import servent.message.Message;
import servent.message.snapshot.LLYMarkerMessage;
import servent.message.snapshot.NaiveAskAmountMessage;
import servent.message.util.MessageUtil;

/**
 * Main snapshot collector class. Has support for Naive, Chandy-Lamport
 * and Lai-Yang snapshot algorithms.
 * 
 * @author bmilojkovic
 *
 */
public class SnapshotCollectorWorker implements SnapshotCollector {

	private volatile boolean working = true;
	
	private AtomicBoolean collecting = new AtomicBoolean(false);
	private AtomicInteger allInitiatorsFinished = new AtomicInteger(0);

	private Map<String, Integer> collectedNaiveValues = new ConcurrentHashMap<>();

	private Map<Integer, CLSnapshotResult> collectedCLValues = new ConcurrentHashMap<>();
	private Map<Integer, LYSnapshotResult> collectedLYValues = new ConcurrentHashMap<>();
	private Map<String, Integer> collectedLLYValues = null;
	
	private SnapshotType snapshotType;
	
	private BitcakeManager bitcakeManager;

	public SnapshotCollectorWorker(SnapshotType snapshotType) {
		this.snapshotType = snapshotType;

		switch (snapshotType) {
			case NAIVE -> bitcakeManager = new NaiveBitcakeManager();
			case CHANDY_LAMPORT -> bitcakeManager = new ChandyLamportBitcakeManager();
			case LAI_YANG -> bitcakeManager = new LaiYangBitcakeManager();
			case LI_LAI_YANG -> bitcakeManager = new LiLaiYangBitcakeManager(this);
			case NONE -> {
				AppConfig.timestampedErrorPrint("Making snapshot collector without specifying type. Exiting...");
				System.exit(0);
			}
		}
	}
	
	@Override
	public BitcakeManager getBitcakeManager() {
		return bitcakeManager;
	}
	
	@Override
	public void run() {
		while(working) {
			// Not collecting yet - just sleep until we start actual work, or finish
			while (!collecting.get()) {
				try {
					Thread.sleep(1000);
				} catch (InterruptedException e) {
					e.printStackTrace();
				}
				if (!working)
					return;
			}
			/*
			 * Collecting is done in three stages:
			 * 1. Send messages asking for values
			 * 2. Wait for all the responses
			 * 3. Print result
			 */
			//1 send asks
			switch (snapshotType) {
			case NAIVE:
				Message askMessage = new NaiveAskAmountMessage(AppConfig.myServentInfo, null);
				
				for (Integer neighbor : AppConfig.myServentInfo.getNeighbors()) {
					askMessage = askMessage.changeReceiver(neighbor);
					MessageUtil.sendMessage(askMessage);
				}
				collectedNaiveValues.put("node"+AppConfig.myServentInfo.getId(), bitcakeManager.getCurrentBitcakeAmount());
				break;

			case CHANDY_LAMPORT:
				((ChandyLamportBitcakeManager)bitcakeManager).markerEvent(AppConfig.myServentInfo.getId());
				break;

			case LAI_YANG:
				((LaiYangBitcakeManager)bitcakeManager).markerEvent(AppConfig.myServentInfo.getId(), this);
				break;

			case LI_LAI_YANG:
				LLYMarkerMessage askMsg = new LLYMarkerMessage(AppConfig.myServentInfo, null,AppConfig.myServentInfo.getId(),
						AppConfig.myServentInfo.getId(),AppConfig.myServentInfo.getMkno()+1);
				//Ako ni jedan cvor nije definisao mastera nasem zacetnku,krecemo, inace je zakasnio za skrinsot
				if(((LiLaiYangBitcakeManager)bitcakeManager).masterId==-1) {
					System.out.println("Snepsot zapocet");
					((LiLaiYangBitcakeManager) bitcakeManager).markerEvent(AppConfig.myServentInfo.getId(), askMsg);
				}
				else
				{
					if(((LiLaiYangBitcakeManager)bitcakeManager).masterId==AppConfig.myServentInfo.getId())
						System.out.println("OVAJ CVOR NIJE ZAVRSIO PRAVLJENJE PRETHODNOG SNEPSOTA");
					else
						System.out.println("SNEPSOT JE VEC ZAPOCET OD STRANE "+((LiLaiYangBitcakeManager)bitcakeManager).masterId+" CVORA");
				}
				break;
			case NONE:
				//Shouldn't be able to come here. See constructor. 
				break;
			}
			
			//2 wait for responses or finish
			boolean waiting = true;
			while (waiting) {
				switch (snapshotType) {
				case NAIVE:
					if (collectedNaiveValues.size() == AppConfig.getServentCount()) waiting = false;
					break;

				case CHANDY_LAMPORT:
					if (collectedCLValues.size() == AppConfig.getServentCount()) waiting = false;
					break;

				case LAI_YANG:
					if (collectedLYValues.size() == AppConfig.getServentCount()) waiting = false;
					break;

				case LI_LAI_YANG:
					if (collectedLLYValues!=null) waiting = false;
					break;

				case NONE:
					//Shouldn't be able to come here. See constructor. 
					break;
				}
				
				try {
					Thread.sleep(1000);
				} catch (InterruptedException e) {
					e.printStackTrace();
				}
				
				if (!working) return;
			}
			
			//print
			int sum;
			switch (snapshotType) {
			case NAIVE:
				sum = 0;
				for (Entry<String, Integer> itemAmount : collectedNaiveValues.entrySet()) {
					sum += itemAmount.getValue();
					AppConfig.timestampedStandardPrint(
							"Info for " + itemAmount.getKey() + " = " + itemAmount.getValue() + " bitcake");
				}
				
				AppConfig.timestampedStandardPrint("System bitcake count: " + sum);
				collectedNaiveValues.clear(); //reset for next invocation
				break;

			case CHANDY_LAMPORT:
				sum = 0;
				for (Entry<Integer, CLSnapshotResult> nodeResult : collectedCLValues.entrySet()) {
					sum += nodeResult.getValue().getRecordedAmount();
					AppConfig.timestampedStandardPrint(
							"Recorded bitcake amount for " + nodeResult.getKey() + " = " + nodeResult.getValue().getRecordedAmount());
					if (nodeResult.getValue().getAllChannelMessages().size() == 0) {
						AppConfig.timestampedStandardPrint("No channel bitcake for " + nodeResult.getKey());
					} else {
						for (Entry<String, List<Integer>> channelMessages : nodeResult.getValue().getAllChannelMessages().entrySet()) {
							int channelSum = 0;
							for (Integer val : channelMessages.getValue()) {
								channelSum += val;
							}
							AppConfig.timestampedStandardPrint("Channel bitcake for " + channelMessages.getKey() +
									": " + channelMessages.getValue() + " with channel bitcake sum: " + channelSum);
							
							sum += channelSum;
						}
					}
				}
				
				AppConfig.timestampedStandardPrint("System bitcake count: " + sum);
				collectedCLValues.clear(); //reset for next invocation
				break;

			case LAI_YANG:

				sum = 0;
				for (Entry<Integer, LYSnapshotResult> nodeResult : collectedLYValues.entrySet()) {
					sum += nodeResult.getValue().getRecordedAmount();
					AppConfig.timestampedStandardPrint(
							"Recorded bitcake amount for " + nodeResult.getKey() + " = " + nodeResult.getValue().getRecordedAmount());
				}
				for(int i = 0; i < AppConfig.getServentCount(); i++) {
					for (int j = 0; j < AppConfig.getServentCount(); j++) {
						if (i != j) {
							if (AppConfig.getInfoById(i).getNeighbors().contains(j) &&
								AppConfig.getInfoById(j).getNeighbors().contains(i)) {
								int ijAmount = collectedLYValues.get(i).getGiveHistory().get(j);
								int jiAmount = collectedLYValues.get(j).getGetHistory().get(i);
								
								if (ijAmount != jiAmount) {
									String outputString = String.format(
											"Unreceived bitcake amount: %d from servent %d to servent %d",
											ijAmount - jiAmount, i, j);
									AppConfig.timestampedStandardPrint(outputString);
									sum += ijAmount - jiAmount;
								}
							}
						}
					}
				}
				
				AppConfig.timestampedStandardPrint("System bitcake count: " + sum);
				collectedLYValues.clear(); //reset for next invocation
				break;

			case LI_LAI_YANG:

				int summ=0,i=0;
				for(ConcurrentHashMap.Entry<String ,Integer> m:collectedLLYValues.entrySet()){
					System.out.print(m.getKey()+": "+m.getValue()+"\t");
					if(i==5) {
						System.out.println("\n");
						i=0;
					}
					i++;
					summ+=m.getValue();
				}
				System.out.println("U sistemu se nalazi ukupno "+summ+" bitkejkova");
				collectedLLYValues=null;
				collecting.set(false);

				break;
			case NONE:
				//Shouldn't be able to come here. See constructor. 
				break;
			}
		}

	}
	
	@Override
	public void addNaiveSnapshotInfo(String snapshotSubject, int amount) {
		collectedNaiveValues.put(snapshotSubject, amount);
	}

	@Override
	public void addCLSnapshotInfo(int id, CLSnapshotResult clSnapshotResult) {
		collectedCLValues.put(id, clSnapshotResult);
	}
	
	@Override
	public void addLYSnapshotInfo(int id, LYSnapshotResult lySnapshotResult) {
		collectedLYValues.put(id, lySnapshotResult);
	}

	@Override
	public synchronized void addLLYSnapshotInfo(ConcurrentHashMap<String,Integer> value,int numberOfInitiators) {
		if(collectedLLYValues==null) {
			this.collectedLLYValues = value;
			allInitiatorsFinished.set(numberOfInitiators-1);
		}
		else
			allInitiatorsFinished.decrementAndGet();

	}

	@Override
	public void startCollecting() {
		boolean oldValue = this.collecting.getAndSet(true);
		
		if (oldValue) {
			AppConfig.timestampedErrorPrint("Tried to start collecting before finished with previous.");
		}
	}
	
	@Override
	public void stop() {
		working = false;
	}

}
