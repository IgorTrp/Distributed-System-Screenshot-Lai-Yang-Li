package app.snapshot_bitcake;

import java.util.concurrent.ConcurrentHashMap;

/**
 * This class is used if the user hasn't specified a snapshot type in config.
 * 
 * @author bmilojkovic
 *
 */
public class NullSnapshotCollector implements SnapshotCollector {

	@Override
	public void run() {}

	@Override
	public void stop() {}

	@Override
	public BitcakeManager getBitcakeManager() {
		return null;
	}

	@Override
	public void addNaiveSnapshotInfo(String snapshotSubject, int amount) {}

	@Override
	public void addCLSnapshotInfo(int id, CLSnapshotResult clSnapshotResult) {}

	@Override
	public void addLYSnapshotInfo(int id, LYSnapshotResult lySnapshotResult) {}

	@Override
	public void addLLYSnapshotInfo(ConcurrentHashMap<String,Integer> value,int numberOfInitiators) {}

	@Override
	public void startCollecting() {}

}
