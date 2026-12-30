/*******************************************************************************
 *
 *    Copyright (C) 2015-2022 the BBoxDB project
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
package org.bboxdb.test.network;

import org.bboxdb.test.BBoxDBTestEnvironment;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ExecutionException;

import org.bboxdb.BBoxDBMain;
import org.bboxdb.commons.math.Hyperrectangle;
import org.bboxdb.distribution.membership.BBoxDBInstance;
import org.bboxdb.distribution.membership.MembershipConnectionService;
import org.bboxdb.distribution.partitioner.DistributionRegionState;
import org.bboxdb.distribution.partitioner.DynamicgridSpacePartitioner;
import org.bboxdb.distribution.partitioner.SpacePartitionerCache;
import org.bboxdb.distribution.partitioner.SpacePartitionerHelper;
import org.bboxdb.distribution.partitioner.StaticgridSpacePartitioner;
import org.bboxdb.distribution.partitioner.regionsplit.RangeQueryExecutor;
import org.bboxdb.distribution.partitioner.regionsplit.RangeQueryExecutor.ExecutionPolicy;
import org.bboxdb.distribution.partitioner.regionsplit.RangeQueryExecutor.RegionReadMode;
import org.bboxdb.distribution.region.DistributionRegion;
import org.bboxdb.distribution.zookeeper.DistributionRegionAdapter;
import org.bboxdb.distribution.zookeeper.ZookeeperClient;
import org.bboxdb.distribution.zookeeper.ZookeeperClientFactory;
import org.bboxdb.misc.BBoxDBException;
import org.bboxdb.network.client.BBoxDB;
import org.bboxdb.network.client.BBoxDBCluster;
import org.bboxdb.network.client.future.client.EmptyResultFuture;
import org.bboxdb.network.client.future.client.JoinedTupleListFuture;
import org.bboxdb.network.client.future.client.OperationFuture;
import org.bboxdb.network.client.future.client.TupleListFuture;
import org.bboxdb.network.client.tools.IndexedTupleUpdateHelper;
import org.bboxdb.query.ContinuousRangeQueryPlan;
import org.bboxdb.storage.entity.DeletedTuple;
import org.bboxdb.storage.entity.DistributionGroupConfiguration;
import org.bboxdb.storage.entity.DistributionGroupConfigurationBuilder;
import org.bboxdb.storage.entity.Tuple;
import org.bboxdb.storage.entity.TupleStoreConfiguration;
import org.bboxdb.storage.entity.TupleStoreName;
import org.bboxdb.storage.util.EnvironmentHelper;
import org.bboxdb.test.distribution.RedistributionTestHelper;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

public class TestBBoxDBCluster extends BBoxDBTestEnvironment {


	/**
	 * The distribution group
	 */
	private static final String DISTRIBUTION_GROUP = "testgroup";

	/**
	 * The instance of the software
	 */
	private static BBoxDBMain bboxDBMain;


	@BeforeClass
	public static void init() throws Exception {
		EnvironmentHelper.resetTestEnvironment();

		bboxDBMain = new BBoxDBMain();
		bboxDBMain.init();
		bboxDBMain.start();

		// Allow connections to localhost (needed for travis CI test)
		MembershipConnectionService.getInstance().clearBlacklist();

		waitUntilServerIsReady();
	}

	@AfterClass
	public static void shutdown() throws Exception {
		if(bboxDBMain != null) {
			bboxDBMain.stop();
			bboxDBMain = null;
		}

		waitUntilServerIsStopped();
	}

	/**
	 * Re-create distribution group for each test
	 * @throws InterruptedException
	 * @throws BBoxDBException
	 */
	@Before
	public void before() throws InterruptedException, BBoxDBException {
		final BBoxDB bboxdbClient = EnvironmentHelper.connectToServer();
		EnvironmentHelper.recreateDistributionGroup(bboxdbClient, DISTRIBUTION_GROUP);
		disconnect(bboxdbClient);
	}

	/**
	 * Integration test for the disconnect package
	 * @throws InterruptedException
	 *
	 */
	@Test(timeout=60000)
	public void testSendDisconnectPackage() throws InterruptedException {
		System.out.println("=== Running cluster testSendDisconnectPackage");

		final BBoxDBCluster bboxdbClient = EnvironmentHelper.connectToServer();
		Assert.assertTrue(bboxdbClient.isConnected());
		bboxdbClient.close();
		Assert.assertFalse(bboxdbClient.isConnected());

		System.out.println("=== End cluster testSendDisconnectPackage");
		disconnect(bboxdbClient);
	}

	/**
	 * Insert some tuples and start a bounding box query afterwards
	 * @throws ExecutionException
	 * @throws InterruptedException
	 * @throws BBoxDBException
	 */
	@Test(timeout=60000)
	public void testInsertAndBoundingBoxTimeQuery() throws InterruptedException, ExecutionException, BBoxDBException {
		System.out.println("=== Running cluster testInsertAndBoundingBoxTimeQuery");

		final BBoxDB bboxDBClient = EnvironmentHelper.connectToServer();

		NetworkQueryHelper.executeBoudingboxAndTimeQuery(bboxDBClient, DISTRIBUTION_GROUP);

		System.out.println("=== End cluster testInsertAndBoundingBoxTimeQuery");

		disconnect(bboxDBClient);
	}

	/**
	 * The the insert and the deletion of a tuple
	 * @throws ExecutionException
	 * @throws InterruptedException
	 * @throws BBoxDBException
	 */
	@Test(timeout=60000)
	public void testInsertAndDelete() throws InterruptedException, ExecutionException, BBoxDBException {
		System.out.println("=== Running cluster testInsertAndDelete");

		final BBoxDB bboxdbClient = EnvironmentHelper.connectToServer();

		NetworkQueryHelper.testInsertAndDeleteTuple(bboxdbClient, DISTRIBUTION_GROUP);
		System.out.println("=== End cluster testInsertAndDelete");

		disconnect(bboxdbClient);
	}

	/**
	 * Only the regions of the bounding box are accessed by the delete operation
	 */
	@Test(timeout=60000)
	public void testDeleteWithBoundingBox() throws Exception {
		System.out.println("=== Running cluster testDeleteWithBoundingBox");

		final BBoxDB bboxdbClient = EnvironmentHelper.connectToServer();
		final String table = DISTRIBUTION_GROUP + "_deletewithbox";

		final EmptyResultFuture createTable = bboxdbClient.createTable(table, new TupleStoreConfiguration());
		createTable.waitForCompletion();
		Assert.assertFalse(createTable.isFailed());

		splitRootRegion();

		final Hyperrectangle box = new Hyperrectangle(1d, 2d, 1d, 2d);
		final EmptyResultFuture deleteWithBox = bboxdbClient.delete(table, "1", 1, box);
		deleteWithBox.waitForCompletion();
		Assert.assertFalse(deleteWithBox.isFailed());
		Assert.assertEquals(1, deleteWithBox.getAffectedRegionIDs().size());

		// Without a box, the tuple could be stored in all regions
		final EmptyResultFuture deleteWithoutBox = bboxdbClient.delete(table, "1", 1);
		deleteWithoutBox.waitForCompletion();
		Assert.assertFalse(deleteWithoutBox.isFailed());
		Assert.assertEquals(2, deleteWithoutBox.getAffectedRegionIDs().size());

		System.out.println("=== End cluster testDeleteWithBoundingBox");
		disconnect(bboxdbClient);
	}

	/**
	 * Delete tuples when only the key is known. The tuples are stored in the left, the right 
	 * or in both regions
	 */
	@Test(timeout=60000)
	public void testDeleteByKey() throws Exception {
		System.out.println("=== Running cluster testDeleteByKey");

		final BBoxDB bboxdbClient = EnvironmentHelper.connectToServer();
		final String table = DISTRIBUTION_GROUP + "_deletebykey";
		waitForSuccess(bboxdbClient.createTable(table, new TupleStoreConfiguration()));

		splitRootRegion();

		final Hyperrectangle bothRegions = new Hyperrectangle(40d, 60d, 1d, 2d);
		waitForSuccess(bboxdbClient.put(table, new Tuple("left", new Hyperrectangle(1d, 2d, 1d, 2d), "abc".getBytes())));
		waitForSuccess(bboxdbClient.put(table, new Tuple("right", new Hyperrectangle(80d, 81d, 1d, 2d), "abc".getBytes())));
		waitForSuccess(bboxdbClient.put(table, new Tuple("both", bothRegions, "abc".getBytes())));
		waitForSuccess(bboxdbClient.put(table, new Tuple("other", bothRegions, "abc".getBytes())));

		final Hyperrectangle leftBox = new Hyperrectangle(0d, 45d, 0d, 100d);
		final Hyperrectangle rightBox = new Hyperrectangle(55d, 100d, 0d, 100d);
		Assert.assertEquals(Set.of("left", "both", "other"), getKeys(bboxdbClient.queryRectangle(table, leftBox, new ArrayList<>())));
		Assert.assertEquals(Set.of("right", "both", "other"), getKeys(bboxdbClient.queryRectangle(table, rightBox, new ArrayList<>())));

		for(final String key : List.of("left", "right", "both")) {
			Assert.assertEquals(Set.of(key), getKeys(bboxdbClient.queryKey(table, key)));
			waitForSuccess(bboxdbClient.delete(table, key));
			Assert.assertEquals(Set.of(), getKeys(bboxdbClient.queryKey(table, key)));
		}

		Assert.assertEquals(Set.of("other"), getKeys(bboxdbClient.queryRectangle(table, leftBox, new ArrayList<>())));
		Assert.assertEquals(Set.of("other"), getKeys(bboxdbClient.queryRectangle(table, rightBox, new ArrayList<>())));

		System.out.println("=== End cluster testDeleteByKey");
		disconnect(bboxdbClient);
	}

	/**
	 * With a bounding box index, the old version of a tuple is removed when the tuple is moved 
	 * into another region
	 */
	@Test(timeout=60000)
	public void testUpdateWithBBoxIndex() throws Exception {
		System.out.println("=== Running cluster testUpdateWithBBoxIndex");

		final BBoxDB bboxdbClient = EnvironmentHelper.connectToServer();
		final String table = DISTRIBUTION_GROUP + "_bboxindex";
		final String indexGroup = IndexedTupleUpdateHelper.IDX_DGROUP_PREFIX + DISTRIBUTION_GROUP;
		waitForSuccess(bboxdbClient.deleteDistributionGroup(indexGroup));

		final TupleStoreConfiguration configuration = new TupleStoreConfiguration();
		configuration.setUseBBoxIndex(true);
		waitForSuccess(bboxdbClient.createTable(table, configuration));

		splitRootRegion();

		final Hyperrectangle leftBox = new Hyperrectangle(1d, 2d, 1d, 2d);
		final Hyperrectangle rightBox = new Hyperrectangle(80d, 81d, 1d, 2d);

		for(int i = 0; i < 5; i++) {
			final Hyperrectangle newBox = (i % 2 == 0) ? leftBox : rightBox;
			final Hyperrectangle oldBox = (i % 2 == 0) ? rightBox : leftBox;
			waitForSuccess(bboxdbClient.put(table, new Tuple("1", newBox, "abc".getBytes())));

			// The old version is deleted in the background
			waitUntil(() -> getKeys(bboxdbClient.queryRectangle(table, oldBox, new ArrayList<>())).isEmpty());
			Assert.assertEquals(Set.of("1"), getKeys(bboxdbClient.queryRectangle(table, newBox, new ArrayList<>())));
		}

		waitForSuccess(bboxdbClient.deleteDistributionGroup(indexGroup));

		System.out.println("=== End cluster testUpdateWithBBoxIndex");
		disconnect(bboxdbClient);
	}

	/**
	 * The split of the root region is reverted, but the new regions still exist. The server has 
	 * to move the data into the root region.
	 */
	@Test(timeout=60000)
	public void testUnusedRegions() throws Exception {
		System.out.println("=== Running cluster testUnusedRegions");

		final BBoxDB bboxdbClient = EnvironmentHelper.connectToServer();
		final String table = DISTRIBUTION_GROUP + "_unusedregions";
		waitForSuccess(bboxdbClient.createTable(table, new TupleStoreConfiguration()));

		splitRootRegion();

		waitForSuccess(bboxdbClient.put(table, new Tuple("left", new Hyperrectangle(1d, 2d, 1d, 2d), "abc".getBytes())));
		waitForSuccess(bboxdbClient.put(table, new Tuple("right", new Hyperrectangle(80d, 81d, 1d, 2d), "abc".getBytes())));

		final DistributionRegion root = SpacePartitionerCache.getInstance()
				.getSpacePartitionerForGroupName(DISTRIBUTION_GROUP).getRootNode();
		final Hyperrectangle box = new Hyperrectangle(0d, 100d, 0d, 100d);

		// Now, only the root region is read
		setStateAndWait(root, DistributionRegionState.ACTIVE_FULL);
		Assert.assertEquals(Set.of(), getKeys(bboxdbClient.queryRectangle(table, box, new ArrayList<>())));
		Assert.assertEquals(Set.of("left"), readRegionByNetwork(table, root.getChildNumber(0)));
		Assert.assertEquals(Set.of("right"), readRegionByNetwork(table, root.getChildNumber(1)));

		setStateAndWait(root, DistributionRegionState.ACTIVE);
		waitUntil(() -> root.isLeafRegion() && root.getState() == DistributionRegionState.ACTIVE);
		Assert.assertEquals(Set.of("left", "right"), getKeys(bboxdbClient.queryRectangle(table, box, new ArrayList<>())));

		System.out.println("=== End cluster testUnusedRegions");
		disconnect(bboxdbClient);
	}

	/**
	 * Change the state of the region
	 */
	private static void setStateAndWait(final DistributionRegion region, final DistributionRegionState state) 
			throws Exception {

		ZookeeperClientFactory.getZookeeperClient().getDistributionRegionAdapter()
				.setStateForDistributionRegion(region, state);

		while(region.getState() != state) {
			Thread.sleep(10);
		}
	}

	/**
	 * Read the region like another node
	 */
	private static Set<String> readRegionByNetwork(final String table, final DistributionRegion region) throws Exception {
		final Set<String> keys = new HashSet<>();

		final RangeQueryExecutor executor = new RangeQueryExecutor(new TupleStoreName(table), 
				region.getConveringBox(), t -> keys.add(t.getKey()), null, ExecutionPolicy.NETWORK_ONLY);

		try(final MockedStatic<ZookeeperClientFactory> factory 
				= Mockito.mockStatic(ZookeeperClientFactory.class, Mockito.CALLS_REAL_METHODS)) {

			factory.when(ZookeeperClientFactory::getLocalInstanceName).thenReturn(new BBoxDBInstance("localhost:10000"));
			executor.performRegionRead(region, RegionReadMode.UNUSED_REGION);
		}

		return keys;
	}

	/**
	 * Split the root region, both new regions are stored on the only server
	 */
	private void splitRootRegion() throws Exception {
		final ZookeeperClient zookeeperClient = ZookeeperClientFactory.getZookeeperClient();
		final DistributionRegionAdapter adapter = zookeeperClient.getDistributionRegionAdapter();
		final DistributionRegion region = SpacePartitionerCache.getInstance()
				.getSpacePartitionerForGroupName(DISTRIBUTION_GROUP).getRootNode();
		final String path = adapter.getZookeeperPathForDistributionRegion(region);

		final List<Hyperrectangle> boxes = List.of(
				region.getConveringBox().splitAndGetLeft(50, 0, true),
				region.getConveringBox().splitAndGetRight(50, 0, false));

		for(int i = 0; i < boxes.size(); i++) {
			final String childPath = adapter.createNewChild(path, i, boxes.get(i), DISTRIBUTION_GROUP);
			SpacePartitionerHelper.allocateSystemsToRegion(childPath, DISTRIBUTION_GROUP, 
					new ArrayList<>(), zookeeperClient);
			adapter.setStateForDistributionGroup(childPath, DistributionRegionState.ACTIVE);
		}

		adapter.setStateForDistributionGroup(path, DistributionRegionState.SPLIT);

		while(region.getState() != DistributionRegionState.SPLIT 
				|| region.getDirectChildren().size() != boxes.size()
				|| region.getDirectChildren().stream().anyMatch(r -> r.getSystems().isEmpty() 
						|| r.getState() != DistributionRegionState.ACTIVE)) {
			Thread.sleep(10);
		}
	}

	/**
	 * Read and write tuples of a static grid
	 */
	@Test(timeout=60000)
	public void testStaticGrid() throws Exception {
		testGrid(StaticgridSpacePartitioner.class.getName(), "[[0.0,100.0]:[0.0,100.0]];50;50");
	}

	/**
	 * Read and write tuples of a dynamic grid
	 */
	@Test(timeout=60000)
	public void testDynamicGrid() throws Exception {
		testGrid(DynamicgridSpacePartitioner.class.getName(), "[[0.0,100.0]:[0.0,100.0]];50");
	}

	/**
	 * Store tuples in all parts of the grid and read them
	 */
	private void testGrid(final String spacePartitioner, final String config) throws Exception {
		final BBoxDB bboxdbClient = EnvironmentHelper.connectToServer();
		final String group = "gridgroup";
		final String table = group + "_table";

		final DistributionGroupConfiguration configuration = DistributionGroupConfigurationBuilder.create(2)
				.withReplicationFactor((short) 1)
				.withSpacePartitioner(spacePartitioner, config)
				.build();

		waitForSuccess(bboxdbClient.deleteDistributionGroup(group));
		waitForSuccess(bboxdbClient.createDistributionGroup(group, configuration));
		waitForSuccess(bboxdbClient.createTable(table, new TupleStoreConfiguration()));

		final Hyperrectangle leftBox = new Hyperrectangle(10d, 11d, 10d, 11d);

		waitForSuccess(bboxdbClient.put(table, new Tuple("1", leftBox, "abc".getBytes())));
		waitForSuccess(bboxdbClient.put(table, new Tuple("2", new Hyperrectangle(60d, 61d, 10d, 11d), "abc".getBytes())));
		waitForSuccess(bboxdbClient.put(table, new Tuple("3", new Hyperrectangle(10d, 11d, 60d, 61d), "abc".getBytes())));
		waitForSuccess(bboxdbClient.put(table, new Tuple("4", new Hyperrectangle(60d, 61d, 60d, 61d), "abc".getBytes())));

		final Hyperrectangle grid = new Hyperrectangle(0d, 100d, 0d, 100d);
		Assert.assertEquals(Set.of("1"), getKeys(bboxdbClient.queryRectangle(table, leftBox, new ArrayList<>())));
		Assert.assertEquals(Set.of("1", "2", "3", "4"), getKeys(bboxdbClient.queryRectangle(table, grid, new ArrayList<>())));
		Assert.assertEquals(Set.of("1", "2", "3", "4"), getKeys(bboxdbClient.queryRectangleAndTime(table, grid, 0)));
		Assert.assertEquals(Set.of("4"), getKeys(bboxdbClient.queryKey(table, "4")));

		// Tuples outside of the grid can not be stored
		final Hyperrectangle outside = new Hyperrectangle(200d, 201d, 10d, 11d);
		waitForFailure(bboxdbClient.put(table, new Tuple("5", outside, "abc".getBytes())));
		Assert.assertEquals(Set.of(), getKeys(bboxdbClient.queryRectangle(table, outside, new ArrayList<>())));

		// One region is stored on a server that is not available, no incomplete results are returned
		final DistributionRegion region = SpacePartitionerCache.getInstance()
				.getSpacePartitionerForGroupName(group).getRootNode()
				.getThisAndChildRegions(r -> ! r.getSystems().isEmpty() && r.getConveringBox().intersects(leftBox))
				.get(0);
		RedistributionTestHelper.moveRegion(region, new BBoxDBInstance("192.0.2.1:50505"));

		final List<OperationFuture> futures = Arrays.asList(
				bboxdbClient.put(table, new Tuple("1", leftBox, "abc".getBytes())),
				bboxdbClient.delete(table, "1"),
				bboxdbClient.queryRectangle(table, grid, new ArrayList<>()),
				bboxdbClient.queryRectangleAndTime(table, grid, 0),
				bboxdbClient.queryKey(table, "4"));

		for(final OperationFuture future : futures) {
			waitForFailure(future);
		}

		// The other regions are available
		final Hyperrectangle otherBox = new Hyperrectangle(60d, 61d, 60d, 61d);
		Assert.assertEquals(Set.of("4"), getKeys(bboxdbClient.queryRectangle(table, otherBox, new ArrayList<>())));

		waitForSuccess(bboxdbClient.deleteDistributionGroup(group));
		disconnect(bboxdbClient);
	}

	/**
	 * Wait for the operation, it has to be successful
	 */
	private static void waitForSuccess(final OperationFuture future) throws InterruptedException {
		future.waitForCompletion();
		Assert.assertFalse(future.getAllMessages(), future.isFailed());
	}

	/**
	 * Wait for the operation, it has to fail
	 */
	private static void waitForFailure(final OperationFuture future) throws InterruptedException {
		future.waitForCompletion();
		Assert.assertTrue(future.isFailed());
		Assert.assertTrue(future.getAllMessages(), future.getAllMessages().contains("No "));
	}

	/**
	 * Get the keys of the query result, deleted tuples are skipped
	 */
	private static Set<String> getKeys(final TupleListFuture future) throws InterruptedException {
		waitForSuccess(future);
		final Set<String> keys = new HashSet<>();

		for(final Tuple tuple : future) {
			if(! (tuple instanceof DeletedTuple)) {
				keys.add(tuple.getKey());
			}
		}

		return keys;
	}

	/**
	 * Test the tuple join
	 * @throws ExecutionException
	 * @throws InterruptedException
	 * @throws BBoxDBException
	 */
	@Test(timeout=60000)
	public void testJoin() throws InterruptedException, ExecutionException, BBoxDBException {
		System.out.println("=== Running cluster testJoin");

		final BBoxDB bboxdbClient = EnvironmentHelper.connectToServer();

		NetworkQueryHelper.executeJoinQuery(bboxdbClient, DISTRIBUTION_GROUP);

		System.out.println("=== End cluster testJoin");

		disconnect(bboxdbClient);
	}

	/**
	 * Execute the version time query
	 * @throws BBoxDBException
	 * @throws InterruptedException
	 */
	@Test(timeout=60000)
	public void testVersionTimeQuery() throws InterruptedException, BBoxDBException {
		final BBoxDB bboxDBClient = EnvironmentHelper.connectToServer();

		NetworkQueryHelper.testVersionTimeQuery(bboxDBClient, DISTRIBUTION_GROUP);
		disconnect(bboxDBClient);
	}

	/**
	 * Execute the version inserted query
	 * @throws BBoxDBException
	 * @throws InterruptedException
	 */
	@Test(timeout=60000)
	public void testInsertedTimeQuery() throws InterruptedException, BBoxDBException {
		final BBoxDB bboxDBClient = EnvironmentHelper.connectToServer();

		NetworkQueryHelper.testInsertedTimeQuery(bboxDBClient, DISTRIBUTION_GROUP);
		disconnect(bboxDBClient);
	}

	/**
	 * Disconnect from server
	 * @param bboxDBConnection
	 */
	protected void disconnect(final BBoxDB bboxDBClient) {
		bboxDBClient.close();
		Assert.assertFalse(bboxDBClient.isConnected());
	}

	/**
	 * Insert some tuples and start a bounding box query afterwards
	 * @throws ExecutionException
	 * @throws InterruptedException
	 * @throws BBoxDBException
	 */
	@Test(timeout=60000)
	public void testInsertAndBoundingBoxContinousQuery() throws InterruptedException,
	ExecutionException, BBoxDBException {

		final BBoxDB bboxDBClient = EnvironmentHelper.connectToServer();

		final String table = DISTRIBUTION_GROUP + "_relation9991";

		// Create table
		final EmptyResultFuture resultCreateTable = bboxDBClient.createTable(table, new TupleStoreConfiguration());
		resultCreateTable.waitForCompletion();
		Assert.assertFalse(resultCreateTable.isFailed());

		// Execute query
		final Hyperrectangle bbox = new Hyperrectangle(-1d, 2d, -1d, 2d);
		final ContinuousRangeQueryPlan constQueryPlan = new ContinuousRangeQueryPlan(UUID.randomUUID().toString(),
				table, new ArrayList<>(), bbox, bbox, true, new ArrayList<>(), false, false, 0);
		
		final JoinedTupleListFuture future = bboxDBClient.queryContinuous(constQueryPlan);

		Assert.assertFalse(future.isFailed());

		bboxDBClient.cancelQuery(future.getAllConnections());

		disconnect(bboxDBClient);
	}

	/**
	 * The the insert into a non existing table, insert should return immediately
	 * @throws ExecutionException
	 * @throws InterruptedException
	 * @throws BBoxDBException
	 */
	@Test(timeout=20_000, expected = BBoxDBException.class)
	public void testInsertInNonExistingTable() throws InterruptedException, ExecutionException, BBoxDBException {
		final BBoxDB bboxDBClient = EnvironmentHelper.connectToServer();
		
		final String table = DISTRIBUTION_GROUP + "_nonexistingtable";

		final Tuple tuple1 = new Tuple("abc", Hyperrectangle.FULL_SPACE, "abc".getBytes());
		final EmptyResultFuture insertResult1 = bboxDBClient.put(table, tuple1);
		insertResult1.waitForCompletion();

		Assert.fail("No exception was thrown during insert");
		
		disconnect(bboxDBClient);
	}
	
	/**
	 * Test misc methods
	 * @throws InterruptedException
	 */
	@Test(timeout=60000)
	public void testMiscMethods() throws InterruptedException {
		final BBoxDB bboxDBClient = EnvironmentHelper.connectToServer();
		Assert.assertTrue(bboxDBClient.toString().length() > 10);
		Assert.assertTrue(bboxDBClient.getTuplesPerPage() >= -1);
		bboxDBClient.isPagingEnabled();
		disconnect(bboxDBClient);
	}
}
