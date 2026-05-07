package app.snapshot_bitcake;

import app.Cancellable;

import java.util.concurrent.ConcurrentHashMap;

/**
 * Describes a snapshot collector. Made not-so-flexibly for readability.
 * 
 * @author bmilojkovic
 *
 */
public interface SnapshotCollector extends Runnable, Cancellable {

	BitcakeManager getBitcakeManager();

	void addNaiveSnapshotInfo(String snapshotSubject, int amount);
	void addCLSnapshotInfo(int id, CLSnapshotResult clSnapshotResult);
	void addLYSnapshotInfo(int id, LYSnapshotResult lySnapshotResult);

	void addLLYSnapshotInfo(ConcurrentHashMap<String,Integer> value,int numberOfInitiators);

	void startCollecting();

}