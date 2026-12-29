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
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.PrintWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.stream.Collectors;

import org.bboxdb.commons.io.FileUtil;
import org.bboxdb.commons.math.Hyperrectangle;
import org.bboxdb.distribution.membership.BBoxDBInstance;
import org.bboxdb.distribution.membership.MembershipConnectionService;
import org.bboxdb.distribution.partitioner.DistributionRegionState;
import org.bboxdb.distribution.partitioner.SpacePartitioner;
import org.bboxdb.distribution.partitioner.SpacePartitionerCache;
import org.bboxdb.distribution.region.DistributionRegion;
import org.bboxdb.distribution.zookeeper.ZookeeperClient;
import org.bboxdb.distribution.zookeeper.ZookeeperClientFactory;
import org.bboxdb.misc.BBoxDBConfiguration;
import org.bboxdb.misc.BBoxDBConfigurationManager;
import org.bboxdb.network.client.BBoxDBCluster;
import org.bboxdb.network.client.future.client.OperationFuture;
import org.bboxdb.network.client.future.client.TupleListFuture;
import org.bboxdb.storage.entity.DeletedTuple;
import org.bboxdb.storage.entity.DistributionGroupConfigurationBuilder;
import org.bboxdb.storage.entity.Tuple;
import org.bboxdb.storage.entity.TupleStoreConfiguration;
import org.bboxdb.test.BBoxDBTestEnvironment;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;

/**
 * Stress test for the split and the merge of regions. A cluster with multiple server 
 * processes is started. The regions are split and merged all the time, while clients insert, 
 * update, delete and query tuples. The results are compared with the confirmed operations.
 * 
 * The test is not part of the regular test run, it has to be called explicitly:
 * 
 * mvn -pl bboxdb-commons,bboxdb-server test -Dtest=StressTestRegions -Dsurefire.failIfNoSpecifiedTests=false
 * 
 * Options:
 * -Dbboxdb.stress.seconds=60    The runtime of each test
 * -Dbboxdb.stress.seed=1        The seed for the operations
 * -Dbboxdb.stress.regions=128   The number of regions for testSplitAndMergeAll
 * -Dbboxdb.stress.dir=/path     The directory for the data and the logfiles of the servers
 */
public class StressTestRegions extends BBoxDBTestEnvironment {

	private static final int NODES = 4;
	private static final int BASE_PORT = 50610;

	private static final int WRITERS = 4;
	private static final int READERS = 3;
	private static final int KEYS_PER_WRITER = 2000;
	private static final int WRITE_BATCH = 25;
	private static final double SPACE = 1000;
	private static final String PADDING = "|" + "x".repeat(400);

	private static final int MIN_REGIONS = 2;
	private static final int MAX_REGIONS = 8;

	/**
	 * The number of regions and the time limit of the test that splits one region into many regions 
	 */
	private static final int TARGET_REGIONS = Integer.getInteger("bboxdb.stress.regions", 128);
	private static final long TARGET_TIMEOUT_MS = TimeUnit.MINUTES.toMillis(15);

	/**
	 * An operation that needs more time is reported as hanging
	 */
	private static final long OPERATION_TIMEOUT_SEC = 60;

	/**
	 * The time between two complete checks of the data
	 */
	private static final long ROUND_MS = 15_000;

	/**
	 * The time until deleted regions have to be removed from the disk
	 */
	private static final long CLEANUP_TIMEOUT_MS = 20_000;

	/**
	 * The number of printed problems per type
	 */
	private static final int MAX_PRINTED_PROBLEMS = 10;

	private static final long SECONDS = Long.getLong("bboxdb.stress.seconds", 60);
	private static final long SEED = Long.getLong("bboxdb.stress.seed", System.nanoTime());

	private static final List<Node> nodes = new ArrayList<>();
	private static Path directory;
	private static BBoxDBCluster client;

	/**
	 * The changes of the regions
	 */
	private enum RegionMode {
		/** Split and merge random regions */
		RANDOM,
		/** Split until the target is reached */
		SPLIT,
		/** Merge until only one region is left */
		MERGE
	}

	/**
	 * The last operation of a key. The value is null when the tuple is deleted.
	 */
	private static class KeyState {
		private final String value;
		private volatile long confirmed = Long.MAX_VALUE;

		private KeyState(final String value) {
			this.value = value;
		}
	}

	/**
	 * A server process
	 */
	private static class Node {
		private final int number;
		private final File log;
		private final Process process;
		private final PrintWriter commands;
		private final Map<String, CompletableFuture<String>> replies = new ConcurrentHashMap<>();
		private final CompletableFuture<String> started = new CompletableFuture<>();

		private Node(final int number) throws IOException {
			this.number = number;
			final Path nodeDir = directory.resolve("node" + number);
			Files.createDirectories(nodeDir.resolve("conf"));
			Files.createDirectories(nodeDir.resolve("data").resolve("data"));

			final BBoxDBConfiguration configuration = BBoxDBConfigurationManager.getConfiguration();
			Files.write(nodeDir.resolve("conf").resolve("bboxdb.yaml"), Arrays.asList(
					"clustername: " + configuration.getClustername(),
					"zookeepernodes: ['" + getZookeeperConnectString() + "']",
					"localip: 127.0.0.1",
					"networkListenPort: " + (BASE_PORT + number),
					"performanceCounterPort: -1",
					"memtableEntriesMax: 1000",
					"storageDirectories:",
					"  - " + nodeDir.resolve("data")));

			log = nodeDir.resolve("server.log").toFile();
			process = new ProcessBuilder(
					Path.of(System.getProperty("java.home"), "bin", "java").toString(), "-ea", "-Xmx256m",
					"-XX:-OmitStackTraceInFastThrow", "-cp", nodeDir.resolve("conf") + File.pathSeparator 
					+ System.getProperty("java.class.path"), StressTestNode.class.getName())
				.directory(nodeDir.toFile())
				.redirectErrorStream(true)
				.start();

			commands = new PrintWriter(process.getOutputStream(), true, StandardCharsets.UTF_8);

			final Thread reader = new Thread(this::readOutput, "node-" + number);
			reader.setDaemon(true);
			reader.start();
		}

		/**
		 * Write the output to the logfile and process the replies
		 */
		private void readOutput() {
			try(final PrintWriter writer = new PrintWriter(log, StandardCharsets.UTF_8);
				final BufferedReader reader = new BufferedReader(
						new InputStreamReader(process.getInputStream(), StandardCharsets.UTF_8))) {

				String line;
				while((line = reader.readLine()) != null) {
					writer.println(line);
					writer.flush();

					if(line.startsWith(StressTestNode.REPLY)) {
						final String[] reply = line.substring(StressTestNode.REPLY.length()).split(" = ", 2);

						if(reply.length == 1) {
							started.complete(reply[0]);
						} else {
							replies.remove(reply[0]).complete(reply[1]);
						}
					}
				}
			} catch (IOException e) {
				// The process is terminated
			}
		}

		/**
		 * Execute the command and wait for the result
		 */
		private String execute(final String command) throws Exception {
			final CompletableFuture<String> reply = new CompletableFuture<>();
			replies.put(command, reply);
			commands.println(command);

			try {
				return reply.get(getOperationTimeout(), TimeUnit.SECONDS);
			} catch (TimeoutException e) {
				hanging = true;
				throw e;
			}
		}
	}

	private final Random random = new Random(SEED);
	private final long startTime = System.nanoTime();

	private final Map<String, Hyperrectangle> boxes = new ConcurrentHashMap<>();
	private final Map<String, KeyState> keys = new ConcurrentHashMap<>();

	/**
	 * The keys whose state is unknown, because an operation is failed
	 */
	private final Set<String> unknownKeys = ConcurrentHashMap.newKeySet();

	/**
	 * The found problems
	 */
	private final Queue<String> problems = new ConcurrentLinkedQueue<>();
	private final Map<String, Integer> problemTypes = new TreeMap<>();

	private final Map<String, Integer> statistics = new TreeMap<>();
	private final Map<String, Long> slowest = new TreeMap<>();

	/**
	 * All clients hold the read lock during an operation
	 */
	private final ReadWriteLock clientLock = new ReentrantReadWriteLock(true);
	private volatile boolean running = true;

	/**
	 * Is set when an operation is hanging, the test is stopped in this case
	 */
	private static volatile boolean hanging = false;

	/**
	 * The regions that are currently split or merged
	 */
	private final Set<Long> busyRegions = new HashSet<>();
	private volatile RegionMode regionMode = RegionMode.RANDOM;
	private int runningSplits = 0;

	private String group;
	private String table;

	@BeforeClass
	public static void startCluster() throws Exception {
		final String dir = System.getProperty("bboxdb.stress.dir");
		directory = dir == null ? Files.createTempDirectory("bboxdb-stress") : Files.createDirectories(Path.of(dir));
		System.out.println("Stress test, seed: " + SEED + ", directory: " + directory);

		final ZookeeperClient zookeeperClient = ZookeeperClientFactory.getZookeeperClient();
		zookeeperClient.deleteCluster();
		zookeeperClient.createDirectoryStructureIfNeeded();

		for(int i = 0; i < NODES; i++) {
			nodes.add(new Node(i));
		}

		for(final Node node : nodes) {
			node.started.get(OPERATION_TIMEOUT_SEC, TimeUnit.SECONDS);
		}

		client = new BBoxDBCluster(getZookeeperConnectString(), 
				BBoxDBConfigurationManager.getConfiguration().getClustername());
		Assert.assertTrue(client.connect());

		for(int i = 0; i < 300 && MembershipConnectionService.getInstance().getNumberOfConnections() < NODES; i++) {
			Thread.sleep(100);
		}

		Assert.assertEquals(NODES, MembershipConnectionService.getInstance().getNumberOfConnections());
	}

	@AfterClass
	public static void stopCluster() throws Exception {
		if(client != null) {
			client.close();
		}

		for(final Node node : nodes) {
			node.process.destroy();
		}

		for(final Node node : nodes) {
			if(! node.process.waitFor(10, TimeUnit.SECONDS)) {
				node.process.destroyForcibly();
			}
		}

		nodes.clear();

		if(System.getProperty("bboxdb.stress.dir") == null) {
			FileUtil.deleteRecursive(directory);
		}
	}

	@Test
	public void testSplitAndMerge() throws Exception {
		runTest("stress1", (short) 1);
	}

	@Test
	public void testSplitAndMergeReplicated() throws Exception {
		runTest("stress2", (short) 2);
	}

	/**
	 * Split one region into many regions and merge all of them
	 */
	@Test
	public void testSplitAndMergeAll() throws Exception {
		regionMode = RegionMode.SPLIT;
		runTest("stressall", (short) 1);
	}

	/**
	 * Split until the target is reached and merge all regions
	 */
	private void splitAndMergeAll() throws Exception {
		waitForRegions(TARGET_REGIONS);
		checkAllData();
		regionMode = RegionMode.MERGE;
		waitForRegions(1);
		checkAllData();
	}

	/**
	 * Wait until the given number of regions exist and no region is changed
	 */
	private void waitForRegions(final int regions) throws Exception {
		final long start = System.currentTimeMillis();
		long nextOutput = start;

		while(true) {
			final int activeRegions = getActiveRegions().size();

			synchronized (busyRegions) {
				if(activeRegions == regions && busyRegions.isEmpty()) {
					System.out.println("REPORT " + regions + " regions after " + (System.currentTimeMillis() - start) + " ms");
					return;
				}
			}

			if(hanging || System.currentTimeMillis() - start > TARGET_TIMEOUT_MS) {
				throw new IllegalStateException("Expected " + regions + " regions, got " + getRegionStates());
			}

			if(System.currentTimeMillis() > nextOutput) {
				System.out.println("REPORT " + LocalTime.now() + " " + activeRegions + " active regions");
				nextOutput += 10_000;
			}

			Thread.sleep(100);
		}
	}

	/**
	 * Run the test with the given replication factor
	 */
	private void runTest(final String group, final short replicationFactor) throws Exception {
		Assert.assertFalse("An operation of the previous test is hanging", hanging);
		this.group = group;
		this.table = group + "_table";

		waitFor("create group", client.createDistributionGroup(group, DistributionGroupConfigurationBuilder.create(2)
				.withReplicationFactor(replicationFactor)
				.withMaximumRegionSizeInMB(100_000)
				.withMinimumRegionSizeInMB(0)
				.build()));
		waitFor("create table", client.createTable(table, new TupleStoreConfiguration()));

		while(getRootNode() == null || getActiveRegions().isEmpty()) {
			Thread.sleep(100);
		}

		final List<Thread> threads = new ArrayList<>();

		for(int i = 0; i < WRITERS; i++) {
			final int id = i;
			threads.add(new Thread(() -> runClient(id, true), "writer-" + i));
		}

		for(int i = 0; i < READERS; i++) {
			final int id = i;
			threads.add(new Thread(() -> runClient(id, false), "reader-" + i));
		}

		threads.forEach(Thread::start);

		// Empty regions can not be split, so insert all tuples first
		while(keys.size() < WRITERS * KEYS_PER_WRITER && ! hanging && threads.get(0).isAlive()) {
			Thread.sleep(100);
		}

		// Some operations can be executed at the same time
		for(int i = 0; i < (regionMode == RegionMode.RANDOM ? 2 : NODES); i++) {
			threads.add(new Thread(this::changeRegions, "regions-" + i));
			threads.get(threads.size() - 1).start();
		}

		final long end = System.currentTimeMillis() + TimeUnit.SECONDS.toMillis(SECONDS);

		try {
			if(regionMode != RegionMode.RANDOM) {
				splitAndMergeAll();
			}

			while(regionMode == RegionMode.RANDOM && ! hanging && System.currentTimeMillis() < end) {
				Thread.sleep(Math.max(1, Math.min(ROUND_MS, end - System.currentTimeMillis())));
				checkAllData();
			}
		} finally {
			running = false;

			for(final Thread thread : threads) {
				thread.join(TimeUnit.SECONDS.toMillis(2 * OPERATION_TIMEOUT_SEC));
			}
		}

		printReport(replicationFactor);
		Assert.assertTrue(problems.size() + " problems found (seed " + SEED + "), first problems: " 
				+ problems.stream().limit(10).collect(Collectors.toList()), problems.isEmpty());
	}

	/**
	 * Execute client operations until the test is done
	 */
	private void runClient(final int id, final boolean writer) {
		final Random clientRandom = new Random(SEED + id + (writer ? 100 : 200));

		for(int i = 0; running && ! hanging; i += WRITE_BATCH) {
			clientLock.readLock().lock();

			try {
				if(writer) {
					writeBatch(id, i, clientRandom);
				} else {
					read(clientRandom);
				}
			} catch (Throwable e) {
				problem((writer ? "Write" : "Read") + " has thrown an exception", e.toString());
			} finally {
				clientLock.readLock().unlock();
			}
		}
	}

	/**
	 * Insert, update or delete some tuples at the same time. Each key is only changed by one writer.
	 */
	private void writeBatch(final int writer, final int firstOperation, final Random clientRandom) throws Exception {
		final Map<String, KeyState> states = new HashMap<>();
		final Map<String, OperationFuture> futures = new HashMap<>();

		for(int operation = firstOperation; operation < firstOperation + WRITE_BATCH; operation++) {
			final boolean insert = operation < KEYS_PER_WRITER;
			final String key = "w" + writer + "_" + (insert ? operation : clientRandom.nextInt(KEYS_PER_WRITER));

			if(unknownKeys.contains(key) || states.containsKey(key)) {
				continue;
			}

			final Hyperrectangle box = boxes.computeIfAbsent(key, k -> getRandomBox(clientRandom));
			final boolean delete = ! insert && clientRandom.nextInt(4) == 0;
			final KeyState state = new KeyState(delete ? null : Integer.toString(operation));

			// From now on, the readers don't expect the old value
			keys.put(key, state);
			states.put(key, state);

			futures.put(key, delete ? client.delete(table, key) : client.put(table, 
					new Tuple(key, box, (state.value + PADDING).getBytes(StandardCharsets.UTF_8))));
		}

		for(final Map.Entry<String, OperationFuture> entry : futures.entrySet()) {
			final KeyState state = states.get(entry.getKey());

			if(waitFor((state.value == null ? "delete " : "put ") + entry.getKey(), entry.getValue())) {
				state.confirmed = System.nanoTime();
			} else {
				unknownKeys.add(entry.getKey());
			}
		}
	}

	/**
	 * Execute a query and check the result
	 */
	private void read(final Random clientRandom) throws Exception {
		final int type = clientRandom.nextInt(10);
		final Map<String, KeyState> expected = new HashMap<>();
		final long start = System.nanoTime();

		if(type < 3) {
			final List<String> allKeys = new ArrayList<>(keys.keySet());

			if(allKeys.isEmpty()) {
				return;
			}

			final String key = allKeys.get(clientRandom.nextInt(allKeys.size()));
			expected.put(key, keys.get(key));
			checkResult("queryKey", client.queryKey(table, key), start, expected);
			return;
		}

		final double size = type < 9 ? 300 : 2 * SPACE;
		final double x = clientRandom.nextDouble() * SPACE - (type < 9 ? 0 : SPACE);
		final double y = clientRandom.nextDouble() * SPACE - (type < 9 ? 0 : SPACE);
		final Hyperrectangle box = new Hyperrectangle(x, x + size, y, y + size);

		keys.forEach((k, s) -> {
			if(boxes.get(k).intersects(box)) {
				expected.put(k, s);
			}
		});

		if(type == 8) {
			checkResult("queryRectangleAndTime", client.queryRectangleAndTime(table, box, 0), start, expected);
		} else {
			checkResult("queryRectangle", client.queryRectangle(table, box, new ArrayList<>()), start, expected);
		}
	}

	/**
	 * Compare the result with the expected state. Only keys that are not changed during the query are compared.
	 */
	private void checkResult(final String type, final TupleListFuture future, final long start, 
			final Map<String, KeyState> expected) throws Exception {

		if(! waitFor(type, future)) {
			return;
		}

		// The iterator of the future would perform a read repair and hide problems
		final Map<String, Tuple> result = new HashMap<>();
		for(int i = 0; i < future.getNumberOfResultObjects(); i++) {
			for(final Tuple tuple : future.get(i)) {
				result.merge(tuple.getKey(), tuple, 
						(t1, t2) -> t1.getVersionTimestamp() >= t2.getVersionTimestamp() ? t1 : t2);
			}
		}

		final List<String> differences = new ArrayList<>();
		int compared = 0;

		for(final Map.Entry<String, KeyState> entry : expected.entrySet()) {
			final String key = entry.getKey();
			final KeyState state = entry.getValue();

			if(state.confirmed >= start || keys.get(key) != state) {
				continue;
			}

			compared++;
			final Tuple tuple = result.get(key);

			// A query for a key returns the deletion marker
			final String value = tuple == null || tuple instanceof DeletedTuple ? null : StressTestNode.getValue(tuple);

			if(state.value == null ? value != null : ! state.value.equals(value)) {
				differences.add(key + " expected " + state.value + " got " + value);
			}
		}

		if(! differences.isEmpty()) {
			problem(type + " wrong result", differences.size() + " of " + compared + " tuples differ, executions " 
					+ future.getNeededExecutions() + ", regions " + getRegionStates() + ", " 
					+ differences.stream().limit(3).collect(Collectors.toList()));
		}
	}

	/**
	 * A hanging server blocks all further operations, so don't wait for each of them
	 */
	private static long getOperationTimeout() {
		return hanging ? 1 : OPERATION_TIMEOUT_SEC;
	}

	/**
	 * Wait for the operation and get the success state
	 */
	private boolean waitFor(final String name, final OperationFuture future) throws InterruptedException {
		final String type = name.split(" ")[0];
		final long start = System.nanoTime();

		try {
			future.waitForCompletion(getOperationTimeout(), TimeUnit.SECONDS);
		} catch (TimeoutException e) {
			hanging = true;
			problem(type + " hangs", name + ", executions " + future.getNeededExecutions() + ", regions " + getRegionStates());
			return false;
		}

		final long duration = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);

		synchronized (statistics) {
			slowest.merge(type, duration, Math::max);
		}

		if(future.isFailed()) {
			problem(type + " failed", name + " after " + duration + " ms, executions " + future.getNeededExecutions() 
				+ ", regions " + getRegionStates() + ", " + future.getAllMessages());
			return false;
		}

		count(type);

		if(future.getNeededExecutions() > 1) {
			count(type + " (executed " + future.getNeededExecutions() + "x)");
		}

		return true;
	}

	/**
	 * Split and merge regions until the test is done
	 */
	private void changeRegions() {
		while(running && ! hanging) {
			final List<Long> usedRegions = new ArrayList<>();
			String command = null;

			clientLock.readLock().lock();

			try {
				Thread.sleep(200);
				Node node = null;

				synchronized (busyRegions) {
					final DistributionRegion region = getNextRegion();

					if(region != null) {
						final boolean split = region.isLeafRegion();
						usedRegions.add(region.getRegionId());
						region.getDirectChildren().forEach(r -> usedRegions.add(r.getRegionId()));
						busyRegions.addAll(usedRegions);
						runningSplits += split ? 1 : 0;
						command = (split ? "split " : "merge ") + group + " " + region.getRegionId();
						final List<BBoxDBInstance> systems = region.getSystems();
						node = nodes.get(systems.get(random.nextInt(systems.size())).getPort() - BASE_PORT);
					}
				}

				if(node != null) {
					changeRegion(node, command, usedRegions.get(0));
				}
			} catch (Throwable e) {
				problem("Region change has thrown an exception", command + " " + e);
			} finally {
				clientLock.readLock().unlock();

				synchronized (busyRegions) {
					busyRegions.removeAll(usedRegions);
					runningSplits -= command != null && command.startsWith("split") ? 1 : 0;
				}
			}
		}
	}

	/**
	 * Split or merge the region on the given node
	 */
	private void changeRegion(final Node node, final String command, final long regionId) throws Exception {
		final String type = command.split(" ")[0];
		final long start = System.nanoTime();
		final String reply = node.execute(command);
		final long duration = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
		final DistributionRegionState expectedState = "split".equals(type) 
				? DistributionRegionState.SPLIT : DistributionRegionState.ACTIVE;

		synchronized (statistics) {
			slowest.merge(type, duration, Math::max);
		}

		// Our view on the regions is updated asynchronously
		for(int i = 0; i < 100; i++) {
			final List<DistributionRegion> regions = getRootNode().getThisAndChildRegions(r -> r.getRegionId() == regionId);

			if(! regions.isEmpty() && regions.get(0).getState() == expectedState 
					&& regions.get(0).isLeafRegion() == (expectedState == DistributionRegionState.ACTIVE)) {

				count(type);
				return;
			}

			Thread.sleep(100);
		}

		problem(type + " failed", command + " on node " + node.number + " after " + duration + " ms, reply: " + reply 
				+ ", regions " + getRegionStates());
	}

	/**
	 * Get a region that can be split (leaf region) or merged
	 */
	private DistributionRegion getNextRegion() throws Exception {
		final List<DistributionRegion> regions = getRootNode().getThisAndChildRegions().stream()
				.filter(r -> ! busyRegions.contains(r.getRegionId()))
				.filter(r -> r.getParent() == null || (! busyRegions.contains(r.getParent().getRegionId())
						&& r.getParent().getState() == DistributionRegionState.SPLIT))
				.collect(Collectors.toList());

		final List<DistributionRegion> splitable = regions.stream()
				.filter(r -> r.isLeafRegion() && r.getState() == DistributionRegionState.ACTIVE)
				.collect(Collectors.toList());

		final List<DistributionRegion> mergeable = regions.stream()
				.filter(r -> r.getState() == DistributionRegionState.SPLIT && ! r.isLeafRegion())
				.filter(r -> r.getDirectChildren().stream().allMatch(c -> c.isLeafRegion() 
						&& c.getState() == DistributionRegionState.ACTIVE && ! busyRegions.contains(c.getRegionId())))
				.collect(Collectors.toList());

		if(regionMode == RegionMode.MERGE) {
			return mergeable.isEmpty() ? null : mergeable.get(random.nextInt(mergeable.size()));
		}

		if(regionMode == RegionMode.SPLIT) {
			final long leafRegions = getRootNode().getThisAndChildRegions(r -> r.isLeafRegion()).size();

			// Split the biggest regions first
			return leafRegions + runningSplits >= TARGET_REGIONS ? null : splitable.stream()
					.min(Comparator.comparingInt(DistributionRegion::getLevel))
					.orElse(null);
		}

		final long activeRegions = getActiveRegions().size();
		final boolean split = activeRegions < MIN_REGIONS || (activeRegions < MAX_REGIONS && random.nextBoolean());
		final List<DistributionRegion> candidates = split ? splitable : mergeable;
		return candidates.isEmpty() ? null : candidates.get(random.nextInt(candidates.size()));
	}

	/**
	 * Stop all operations and compare the stored data of all nodes with the confirmed operations
	 */
	private void checkAllData() throws Exception {
		clientLock.writeLock().lock();

		try {
			for(final DistributionRegion region : getRootNode().getThisAndChildRegions()) {
				final DistributionRegionState state = region.isLeafRegion() 
						? DistributionRegionState.ACTIVE : DistributionRegionState.SPLIT;

				if(region.getState() != state) {
					problem("Region has a wrong state", getRegionStates());
				}
			}

			checkResult("queryRectangle", client.queryRectangle(table, new Hyperrectangle(-1d, 2 * SPACE, -1d, 2 * SPACE), 
					new ArrayList<>()), System.nanoTime(), new HashMap<>(keys));

			checkStoredData();
			count("complete check");
		} finally {
			clientLock.writeLock().unlock();
		}
	}

	/**
	 * Each replica of a region has to store all tuples, deleted regions must not be stored
	 */
	private void checkStoredData() throws Exception {
		final long timeout = System.currentTimeMillis() + CLEANUP_TIMEOUT_MS;

		while(true) {
			final List<String[]> differences = new ArrayList<>();

			for(final Node node : nodes) {
				compareStoredData(node, differences);
			}

			if(differences.isEmpty()) {
				return;
			}

			// The data of old regions is deleted asynchronously
			if(System.currentTimeMillis() > timeout) {
				differences.forEach(d -> problem(d[0], d[1]));
				return;
			}

			Thread.sleep(500);
		}
	}

	/**
	 * Compare the stored data of the node
	 */
	private void compareStoredData(final Node node, final List<String[]> differences) throws Exception {
		final Path file = directory.resolve("dump" + node.number);
		final String reply = node.execute("dump " + group + " " + file);

		if(! "ok".equals(reply)) {
			differences.add(new String[] {"Unable to read the stored data", "node " + node.number + ": " + reply});
			return;
		}

		final Map<Long, Map<String, String>> stored = new HashMap<>();

		for(final String line : Files.readAllLines(file)) {
			final String[] parts = line.split(" ");
			final Map<String, String> tuples = stored.computeIfAbsent(Long.parseLong(parts[0]), r -> new HashMap<>());

			if(parts.length == 3) {
				tuples.put(parts[1], parts[2]);
			}
		}

		for(final DistributionRegion region : getActiveRegions()) {
			final Map<String, String> tuples = stored.remove(region.getRegionId());
			final boolean local = region.getSystems().stream().anyMatch(s -> s.getPort() == BASE_PORT + node.number);

			if(! local) {
				if(tuples != null) {
					differences.add(new String[] {"Region is stored on a wrong node", "region " + region.getRegionId() 
						+ " with " + tuples.size() + " tuples on node " + node.number});
				}

				continue;
			}

			final Map<String, String> storedTuples = tuples == null ? Collections.emptyMap() : tuples;
			final List<String> wrongTuples = keys.entrySet().stream()
					.filter(e -> ! unknownKeys.contains(e.getKey()))
					.filter(e -> boxes.get(e.getKey()).intersects(region.getConveringBox()))
					.filter(e -> e.getValue().value == null ? storedTuples.containsKey(e.getKey()) 
							: ! e.getValue().value.equals(storedTuples.get(e.getKey())))
					.map(e -> e.getKey() + " expected " + e.getValue().value + " got " + storedTuples.get(e.getKey()))
					.collect(Collectors.toList());

			if(! wrongTuples.isEmpty()) {
				differences.add(new String[] {"Replica stores wrong data", "region " + region.getRegionId() + " on node " 
						+ node.number + ", " + wrongTuples.size() + " tuples differ, " + wrongTuples.stream().limit(3)
						.collect(Collectors.toList()) + ", regions " + getRegionStates()});
			}
		}

		stored.forEach((r, t) -> differences.add(new String[] {"Old region is not deleted", "region " + r + " with " 
				+ t.size() + " tuples on node " + node.number + ", regions " + getRegionStates()}));
	}

	/**
	 * A point or a box that could be stored in multiple regions
	 */
	private static Hyperrectangle getRandomBox(final Random random) {
		final double x = random.nextDouble() * SPACE;
		final double y = random.nextDouble() * SPACE;
		final double size = random.nextInt(5) == 0 ? random.nextDouble() * 100 : 0;
		return new Hyperrectangle(x, x + size, y, y + size);
	}

	private DistributionRegion getRootNode() throws Exception {
		final SpacePartitioner spacePartitioner = SpacePartitionerCache.getInstance().getSpacePartitionerForGroupName(group);
		return spacePartitioner.getRootNode();
	}

	private Collection<DistributionRegion> getActiveRegions() throws Exception {
		return getRootNode().getThisAndChildRegions(r -> EnumSet.of(DistributionRegionState.ACTIVE, 
				DistributionRegionState.ACTIVE_FULL).contains(r.getState()));
	}

	private String getRegionStates() {
		try {
			return getRootNode().getThisAndChildRegions().stream()
					.map(r -> r.getRegionId() + "=" + r.getState() + "@" + r.getSystems().stream()
							.map(s -> Integer.toString(s.getPort() - BASE_PORT)).collect(Collectors.joining("+")))
					.collect(Collectors.toList()).toString();
		} catch (Exception e) {
			return e.toString();
		}
	}

	private void count(final String type) {
		synchronized (statistics) {
			statistics.merge(type, 1, Integer::sum);
		}
	}

	private void problem(final String type, final String details) {
		final String message = String.format("[%s, %.1f s] %s: %s", group, 
				(System.nanoTime() - startTime) / 1e9, type, details);
		problems.add(message);

		final int number;
		synchronized (problemTypes) {
			number = problemTypes.merge(type, 1, Integer::sum);
		}

		if(number <= MAX_PRINTED_PROBLEMS) {
			System.out.println("PROBLEM " + LocalTime.now() + " " + message);
		}
	}

	/**
	 * Print the number of operations and the errors of the servers
	 */
	private void printReport(final short replicationFactor) throws IOException {
		System.out.println("REPORT replication factor: " + replicationFactor + ", seed: " + SEED);
		System.out.println("REPORT successful operations: " + statistics);
		System.out.println("REPORT slowest operation in ms: " + slowest);
		System.out.println("REPORT problems: " + problems.size() + " " + problemTypes);

		final Map<String, Integer> errors = new TreeMap<>();

		for(final Node node : nodes) {
			for(final String line : Files.readAllLines(node.log.toPath())) {
				if(line.contains(" ERROR ") || line.contains(" WARN ")) {
					// Ignore the time and the ids
					errors.merge(line.replaceFirst("^\\S+ \\[.*?\\] ", "").replaceAll("[0-9]+", "#"), 1, Integer::sum);
				}
			}
		}

		errors.forEach((e, n) -> System.out.println("REPORT server log " + n + "x " + e));
	}
}
