/*******************************************************************************
 *
 *    Copyright (C) 2015-2026 the BBoxDB project
 *  
 *    Licensed under the Apache License, Version 2.0 (the "License");
 *    you may not use this file except in compliance with the License.
 *    You may obtain a copy of the License at
 *  
 *      http://www.apache.org/licenses/LICENSE-2.0
 *  
 *    Unless required by applicable law or agreed to in writing, software
 *    distributed under the License is distributed on an "AS IS" BASIS,
 *    WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *    See the License for the specific language governing permissions and
 *    limitations under the License. 
 *    
 *******************************************************************************/
package org.bboxdb.test.stress;

import java.io.BufferedReader;
import java.io.File;
import java.io.InputStreamReader;
import java.io.PrintWriter;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.function.Predicate;

import org.bboxdb.BBoxDBMain;
import org.bboxdb.distribution.partitioner.DistributionRegionState;
import org.bboxdb.distribution.partitioner.SpacePartitioner;
import org.bboxdb.distribution.partitioner.SpacePartitionerCache;
import org.bboxdb.distribution.partitioner.regionsplit.RegionMerger;
import org.bboxdb.distribution.partitioner.regionsplit.RegionSplitter;
import org.bboxdb.distribution.region.DistributionRegion;
import org.bboxdb.misc.BBoxDBException;
import org.bboxdb.network.server.connection.NetworkConnectionService;
import org.bboxdb.storage.entity.DeletedTuple;
import org.bboxdb.storage.entity.Tuple;
import org.bboxdb.storage.entity.TupleStoreName;
import org.bboxdb.storage.tuplestore.ReadOnlyTupleStore;
import org.bboxdb.storage.tuplestore.manager.TupleStoreAquirer;
import org.bboxdb.storage.tuplestore.manager.TupleStoreManagerRegistry;

/**
 * A BBoxDB server that is controlled by the stress test. The commands are read from 
 * stdin. The server is terminated when stdin is closed (i.e., the test is terminated).
 * 
 * split group regionid - Split the region
 * merge group regionid - Merge the children of the region
 * dump group filename  - Write the most recent version of all stored tuples into the file
 */
public class StressTestNode extends BBoxDBMain {

	/**
	 * The prefix of the replies
	 */
	public static final String REPLY = "STRESSTEST ";

	/**
	 * The time to wait until the local view on the regions is up to date
	 */
	private static final long REGION_TIMEOUT_MS = 10_000;

	private TupleStoreManagerRegistry registry;

	@Override
	protected NetworkConnectionService createConnectionHandler(final TupleStoreManagerRegistry storageRegistry) {
		this.registry = storageRegistry;
		return super.createConnectionHandler(storageRegistry);
	}

	/**
	 * Read and execute the commands
	 */
	private void processCommands() throws Exception {
		final ExecutorService executor = Executors.newCachedThreadPool();
		final BufferedReader reader = new BufferedReader(
				new InputStreamReader(System.in, StandardCharsets.UTF_8));

		String line;
		while((line = reader.readLine()) != null) {
			final String command = line;
			executor.submit(() -> System.out.println(REPLY + command + " = " + executeCommand(command)));
		}
	}

	/**
	 * Execute the command and get the result
	 */
	private String executeCommand(final String command) {
		try {
			final String[] parts = command.split(" ");
			final SpacePartitioner spacePartitioner = SpacePartitionerCache.getInstance()
					.getSpacePartitionerForGroupName(parts[1]);

			switch(parts[0]) {
			case "split":
				final DistributionRegion regionToSplit = getRegion(spacePartitioner, Long.parseLong(parts[2]),
						r -> r.isLeafRegion() && r.getState() == DistributionRegionState.ACTIVE);
				new RegionSplitter(registry).splitRegion(regionToSplit, spacePartitioner, registry);
				return "ok";

			case "merge":
				final DistributionRegion regionToMerge = getRegion(spacePartitioner, Long.parseLong(parts[2]),
						r -> ! spacePartitioner.getMergeCandidates(r).isEmpty() && r.getDirectChildren().stream()
							.allMatch(c -> c.getState() == DistributionRegionState.ACTIVE));
				new RegionMerger(registry).mergeRegion(spacePartitioner.getMergeCandidates(regionToMerge).get(0), 
						spacePartitioner, registry);
				return "ok";

			case "dump":
				dumpTuples(parts[1], new File(parts[2]));
				return "ok";

			default:
				return "unknown command";
			}
		} catch (Throwable e) {
			e.printStackTrace();
			return "error " + e;
		}
	}

	/**
	 * Get the region from the local space partitioner, the region has to be in the expected state
	 */
	private static DistributionRegion getRegion(final SpacePartitioner spacePartitioner, final long regionId,
			final Predicate<DistributionRegion> predicate) throws InterruptedException, BBoxDBException {

		final long timeout = System.currentTimeMillis() + REGION_TIMEOUT_MS;

		while(System.currentTimeMillis() < timeout) {
			final DistributionRegion rootNode = spacePartitioner.getRootNode();

			if(rootNode != null) {
				final List<DistributionRegion> regions = rootNode.getThisAndChildRegions(
						r -> r.getRegionId() == regionId && predicate.test(r));

				if(! regions.isEmpty()) {
					return regions.get(0);
				}
			}

			Thread.sleep(10);
		}

		throw new IllegalStateException("Region " + regionId + " is not in the expected state: " 
				+ spacePartitioner.getRootNode().getThisAndChildRegions());
	}

	/**
	 * Write the region id, the key, the version and the value of all stored tuples into the file
	 */
	private void dumpTuples(final String group, final File file) throws Exception {
		try(final PrintWriter writer = new PrintWriter(file, StandardCharsets.UTF_8)) {
			for(final TupleStoreName table : registry.getAllTablesForDistributionGroup(group)) {
				final Map<String, Tuple> tuples = new HashMap<>();

				try(final TupleStoreAquirer aquirer = new TupleStoreAquirer(registry.getTupleStoreManager(table))) {
					for(final ReadOnlyTupleStore storage : aquirer.getTupleStores()) {
						for(final Tuple tuple : storage) {
							tuples.merge(tuple.getKey(), tuple, 
									(t1, t2) -> t1.getVersionTimestamp() >= t2.getVersionTimestamp() ? t1 : t2);
						}
					}
				}

				final long regionId = table.getRegionId().getAsLong();
				writer.println(regionId);

				for(final Tuple tuple : tuples.values()) {
					if(! (tuple instanceof DeletedTuple)) {
						writer.println(regionId + " " + tuple.getKey() + " " + getValue(tuple));
					}
				}
			}
		}
	}

	/**
	 * Get the value of the tuple without the padding
	 */
	public static String getValue(final Tuple tuple) {
		final String data = new String(tuple.getDataBytes(), StandardCharsets.UTF_8);
		return data.substring(0, data.indexOf('|'));
	}

	public static void main(final String[] args) throws Exception {
		final StressTestNode node = new StressTestNode();
		node.init();
		node.start();
		System.out.println(REPLY + "started");
		node.processCommands();
		System.exit(0);
	}
}
