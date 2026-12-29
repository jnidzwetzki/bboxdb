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
package org.bboxdb.test.distribution;

import java.util.Arrays;
import java.util.EnumSet;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import org.bboxdb.distribution.allocator.DummyResourceAllocator;
import org.bboxdb.distribution.membership.BBoxDBInstance;
import org.bboxdb.distribution.membership.MembershipConnectionService;
import org.bboxdb.distribution.partitioner.DistributionRegionState;
import org.bboxdb.distribution.partitioner.KDtreeSpacePartitioner;
import org.bboxdb.distribution.partitioner.SpacePartitioner;
import org.bboxdb.distribution.partitioner.SpacePartitionerCache;
import org.bboxdb.distribution.partitioner.regionsplit.RegionSplitter;
import org.bboxdb.distribution.partitioner.regionsplit.tuplesink.NetworkTupleSink;
import org.bboxdb.distribution.region.DistributionRegion;
import org.bboxdb.distribution.zookeeper.DistributionRegionAdapter;
import org.bboxdb.distribution.zookeeper.ZookeeperClient;
import org.bboxdb.distribution.zookeeper.ZookeeperClientFactory;
import org.bboxdb.distribution.zookeeper.ZookeeperNodeNames;
import org.bboxdb.network.client.BBoxDBClient;
import org.bboxdb.network.client.connection.BBoxDBConnection;
import org.bboxdb.network.client.future.client.EmptyResultFuture;
import org.bboxdb.network.client.future.client.FutureRetryPolicy;
import org.bboxdb.network.client.future.network.NetworkOperationFutureImpl;
import org.bboxdb.network.routing.DistributionRegionHandlingFlag;
import org.bboxdb.network.routing.RoutingHeader;
import org.bboxdb.network.routing.RoutingHop;
import org.bboxdb.storage.StorageManagerException;
import org.bboxdb.storage.entity.DeletedTuple;
import org.bboxdb.storage.entity.DistributionGroupConfiguration;
import org.bboxdb.storage.entity.DistributionGroupConfigurationBuilder;
import org.bboxdb.storage.entity.Tuple;
import org.bboxdb.storage.entity.TupleStoreConfiguration;
import org.bboxdb.storage.entity.TupleStoreName;
import org.bboxdb.storage.sstable.compact.SSTableServiceRunnable;
import org.bboxdb.storage.tuplestore.manager.TupleStoreManager;
import org.bboxdb.storage.tuplestore.manager.TupleStoreManagerRegistry;
import org.bboxdb.storage.util.EnvironmentHelper;
import org.bboxdb.test.BBoxDBTestEnvironment;
import org.bboxdb.test.BBoxDBTestHelper;
import org.bboxdb.test.TestFuture;
import org.junit.Assert;
import org.junit.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

public class TestRegionSplitter extends BBoxDBTestEnvironment {

	/**
	 * The number of the current test
	 */
	private static final AtomicInteger TEST_NUMBER = new AtomicInteger();

	/**
	 * The name of the test group. Each test uses its own group. Otherwise, a delayed deletion 
	 * event for the group of the last test could delete the data of the current test.
	 */
	private final String testGroup = "regionsplitter" + TEST_NUMBER.incrementAndGet();

	/**
	 * The name of the test table
	 */
	private final TupleStoreName table = new TupleStoreName(testGroup + "_table");

	/**
	 * The destination of the network writes
	 */
	private static final BBoxDBInstance INSTANCE = new BBoxDBInstance("localhost:10000");
	private static final long REGION_ID = 5;

	/**
	 * The redistributed tuples are only written to the destination region
	 */
	private static final RoutingHeader DESTINATION_ONLY = new RoutingHeader((short) 0, 
			Arrays.asList(new RoutingHop(INSTANCE, Map.of(REGION_ID, 
					EnumSet.noneOf(DistributionRegionHandlingFlag.class)))));

	/**
	 * The number of tuples in the region
	 */
	private static final int TUPLES = 1000;

	/**
	 * When the data can not be redistributed, the split has to be reverted
	 * and the data of the source region must not be deleted
	 */
	@Test(timeout=60000)
	public void testFailedRedistributionKeepsData() throws Exception {
		EnvironmentHelper.resetTestEnvironment();

		// The regions are placed on fake instances, so no connection to them is possible
		final DistributionGroupConfiguration configuration = DistributionGroupConfigurationBuilder
				.create(2)
				.withReplicationFactor((short) 1)
				.withPlacementStrategy(DummyResourceAllocator.class.getName(), "")
				.build();

		BBoxDBTestHelper.recreateDistributionGroup(null, testGroup, configuration, 2);

		ZookeeperClientFactory.getZookeeperClient().getTupleStoreAdapter()
			.writeTuplestoreConfiguration(table, new TupleStoreConfiguration());

		final SpacePartitioner spacePartitioner = SpacePartitionerCache.getInstance()
				.getSpacePartitionerForGroupName(testGroup);
		final DistributionRegion region = spacePartitioner.getRootNode();

		final TupleStoreManagerRegistry registry = new TupleStoreManagerRegistry();
		registry.init();

		try {
			final TupleStoreName localTable = table.cloneWithDifferntRegionId(region.getRegionId());
			final TupleStoreManager manager = registry.createTableIfNotExist(
					localTable, new TupleStoreConfiguration());

			for(int i = 0; i < TUPLES; i++) {
				manager.put(RedistributionTestHelper.buildTuple(i));
			}

			new RegionSplitter(registry).splitRegion(region, spacePartitioner, registry);

			// The split is reverted
			final DistributionRegionAdapter regionAdapter = ZookeeperClientFactory
					.getZookeeperClient().getDistributionRegionAdapter();

			Assert.assertEquals(DistributionRegionState.ACTIVE,
					regionAdapter.getStateForDistributionRegion(region));

			while(! region.getDirectChildren().isEmpty()) {
				Thread.sleep(100);
			}

			// All data is still available and new data can be written
			Assert.assertTrue(registry.isStorageManagerKnown(localTable));

			for(int i = 0; i < TUPLES; i++) {
				Assert.assertEquals(1, manager.get(Integer.toString(i)).size());
			}

			manager.put(RedistributionTestHelper.buildTuple(TUPLES));
			Assert.assertEquals(1, manager.get(Integer.toString(TUPLES)).size());
		} finally {
			registry.shutdown();
		}
	}

	/**
	 * There are not enough instances for the new regions. The already created regions 
	 * have to be deleted. Otherwise, the source region can not be split again.
	 */
	@Test(timeout=60000)
	public void testFailedAllocationDeletesNewRegions() throws Exception {
		EnvironmentHelper.resetTestEnvironment();

		// Both instances are used by the source region
		final DistributionGroupConfiguration configuration = DistributionGroupConfigurationBuilder
				.create(2)
				.withReplicationFactor((short) 2)
				.withPlacementStrategy(DummyResourceAllocator.class.getName(), "")
				.build();

		BBoxDBTestHelper.recreateDistributionGroup(null, testGroup, configuration, 2);

		ZookeeperClientFactory.getZookeeperClient().getTupleStoreAdapter()
			.writeTuplestoreConfiguration(table, new TupleStoreConfiguration());

		final SpacePartitioner spacePartitioner = SpacePartitionerCache.getInstance()
				.getSpacePartitionerForGroupName(testGroup);
		final DistributionRegion region = spacePartitioner.getRootNode();

		final TupleStoreManagerRegistry registry = new TupleStoreManagerRegistry();
		registry.init();

		try {
			// The samples for the split point are read from the table
			final TupleStoreManager manager = registry.createTableIfNotExist(
					table.cloneWithDifferntRegionId(region.getRegionId()), new TupleStoreConfiguration());

			for(int i = 0; i < TUPLES; i++) {
				manager.put(RedistributionTestHelper.buildTuple(i));
			}

			final ZookeeperClient zookeeperClient = ZookeeperClientFactory.getZookeeperClient();
			final DistributionRegionAdapter regionAdapter = zookeeperClient.getDistributionRegionAdapter();
			final String regionPath = regionAdapter.getZookeeperPathForDistributionRegion(region);

			// The split can be tried again
			for(int i = 0; i < 2; i++) {
				new RegionSplitter(registry).splitRegion(region, spacePartitioner, registry);

				Assert.assertEquals(DistributionRegionState.ACTIVE,
						regionAdapter.getStateForDistributionRegion(region));

				final boolean hasChildren = zookeeperClient.getChildren(regionPath).stream()
						.anyMatch(c -> c.startsWith(ZookeeperNodeNames.NAME_CHILDREN));

				Assert.assertFalse("The new regions are not deleted", hasChildren);

				while(! spacePartitioner.isSplitable(region)) {
					Thread.sleep(100);
				}
			}
		} finally {
			registry.shutdown();
		}
	}

	/**
	 * A tuple is inserted during a split that fails. The new regions are deleted,
	 * so the tuple has to be stored in the source region.
	 */
	@Test(timeout=60000)
	public void testInsertDuringFailedSplit() throws Exception {
		EnvironmentHelper.resetTestEnvironment();

		final DistributionGroupConfiguration configuration = DistributionGroupConfigurationBuilder
				.create(2)
				.withReplicationFactor((short) 1)
				.withPlacementStrategy(DummyResourceAllocator.class.getName(), "")
				.build();

		BBoxDBTestHelper.recreateDistributionGroup(null, testGroup, configuration, 2);

		ZookeeperClientFactory.getZookeeperClient().getTupleStoreAdapter()
			.writeTuplestoreConfiguration(table, new TupleStoreConfiguration());

		final SpacePartitioner spacePartitioner = SpacePartitionerCache.getInstance()
				.getSpacePartitionerForGroupName(testGroup);
		final DistributionRegion region = spacePartitioner.getRootNode();

		// One child is also stored on the local instance, the other one on a fake instance
		RedistributionTestHelper.moveRegion(region, ZookeeperClientFactory.getLocalInstanceName());

		final TupleStoreManagerRegistry registry = new TupleStoreManagerRegistry();
		registry.init();

		try {
			final TupleStoreManager manager = registry.createTableIfNotExist(
					table.cloneWithDifferntRegionId(region.getRegionId()), new TupleStoreConfiguration());

			for(int i = 0; i < TUPLES; i++) {
				manager.put(RedistributionTestHelper.buildTuple(i));
			}

			final AtomicBoolean inserted = new AtomicBoolean(false);

			final MembershipConnectionService connectionService 
				= RedistributionTestHelper.getFailingConnectionService(() -> {

				if(inserted.getAndSet(true)) {
					return;
				}

				while(region.getState() != DistributionRegionState.SPLITTING) {
					Thread.sleep(10);
				}

				// The tuples belong to different children
				RedistributionTestHelper.insertTuple(RedistributionTestHelper.buildTuple(-1), table, region, registry);
				RedistributionTestHelper.insertTuple(RedistributionTestHelper.buildTuple(TUPLES), table, region, registry);
			});

			try(final MockedStatic<MembershipConnectionService> service
					= Mockito.mockStatic(MembershipConnectionService.class)) {

				service.when(MembershipConnectionService::getInstance).thenReturn(connectionService);
				new RegionSplitter(registry).splitRegion(region, spacePartitioner, registry);
			}

			Assert.assertTrue(inserted.get());

			while(! region.getDirectChildren().isEmpty()) {
				Thread.sleep(100);
			}

			for(int i = -1; i <= TUPLES; i++) {
				Assert.assertEquals("Tuple " + i, 1, manager.get(Integer.toString(i)).size());
			}
		} finally {
			registry.shutdown();
		}
	}

	/**
	 * A tuple is deleted during a split and the new region is compacted, before the old version 
	 * of the tuple is redistributed. The tuple has to be still deleted after the split.
	 */
	@Test(timeout=60000)
	public void testDeleteAndCompactDuringSplit() throws Exception {
		EnvironmentHelper.resetTestEnvironment();

		final DistributionGroupConfiguration configuration = DistributionGroupConfigurationBuilder
				.create(2)
				.withReplicationFactor((short) 1)
				.withPlacementStrategy(DummyResourceAllocator.class.getName(), "")
				.build();

		BBoxDBTestHelper.recreateDistributionGroup(null, testGroup, configuration, 2);

		ZookeeperClientFactory.getZookeeperClient().getTupleStoreAdapter()
			.writeTuplestoreConfiguration(table, new TupleStoreConfiguration());

		final KDtreeSpacePartitioner spacePartitioner = (KDtreeSpacePartitioner) SpacePartitionerCache
				.getInstance().getSpacePartitionerForGroupName(testGroup);
		final DistributionRegion region = spacePartitioner.getRootNode();

		spacePartitioner.splitNode(region, TUPLES / 2.0);
		spacePartitioner.waitUntilNodeStateIs(region, DistributionRegionState.SPLITTING);

		final TupleStoreManagerRegistry registry = new TupleStoreManagerRegistry();
		registry.init();

		try {
			final TupleStoreManager manager = registry.createTableIfNotExist(
					table.cloneWithDifferntRegionId(region.getChildNumber(0).getRegionId()), 
					new TupleStoreConfiguration());
			final SSTableServiceRunnable compactor = new SSTableServiceRunnable(registry.getAllStorages().get(0));

			final Tuple tuple = RedistributionTestHelper.buildTuple(1);
			manager.put(new DeletedTuple(tuple.getKey(), tuple.getVersionTimestamp() + 1));
			manager.flush();
			compactor.forceMajorCompact(manager);

			// The redistribution of the old version
			manager.put(tuple);
			Assert.assertTrue(manager.get(tuple.getKey()).stream().allMatch(t -> t instanceof DeletedTuple));

			// The deleted tuple is removed after the split
			spacePartitioner.splitComplete(region, region.getDirectChildren());
			spacePartitioner.waitUntilNodeStateIs(region, DistributionRegionState.SPLIT);
			manager.flush();
			compactor.forceMajorCompact(manager);
			Assert.assertTrue(manager.get(tuple.getKey()).isEmpty());
		} finally {
			registry.shutdown();
		}
	}

	/**
	 * A failed network write has to be reported
	 */
	@Test(timeout=60000, expected=StorageManagerException.class)
	public void testFailedNetworkWrite() throws StorageManagerException {
		final NetworkTupleSink tupleSink = getNetworkTupleSink(TestFuture.getFailingNetworkFuture());

		try {
			tupleSink.sinkTuple(RedistributionTestHelper.buildTuple(1));
		} catch(StorageManagerException e) {
			Assert.fail("The error should be reported by waitForCompletion");
		}

		tupleSink.waitForCompletion();
	}

	/**
	 * All pending network writes have to be confirmed
	 */
	@Test(timeout=60000)
	public void testWaitForPendingNetworkWrite() throws Exception {
		final NetworkOperationFutureImpl networkFuture = new NetworkOperationFutureImpl(
				BBoxDBTestHelper.MOCKED_CONNECTION, () -> null);

		final NetworkTupleSink tupleSink = getNetworkTupleSink(networkFuture);
		tupleSink.sinkTuple(RedistributionTestHelper.buildTuple(1));

		final Thread waiter = new Thread(() -> {
			try {
				tupleSink.waitForCompletion();
			} catch (StorageManagerException e) {
				throw new RuntimeException(e);
			}
		});

		waiter.start();
		waiter.join(500);
		Assert.assertTrue(waiter.isAlive());

		networkFuture.fireCompleteEvent();
		waiter.join();
	}

	/**
	 * Build a network sink that uses the given future for the writes
	 */
	private NetworkTupleSink getNetworkTupleSink(final NetworkOperationFutureImpl future) {

		final BBoxDBClient client = Mockito.mock(BBoxDBClient.class);
		Mockito.when(client.insertTuple(Mockito.anyString(), Mockito.any(Tuple.class), Mockito.eq(DESTINATION_ONLY)))
			.thenAnswer(i -> new EmptyResultFuture(() -> Arrays.asList(future),
					FutureRetryPolicy.RETRY_POLICY_NONE));

		final BBoxDBConnection connection = Mockito.mock(BBoxDBConnection.class);
		Mockito.when(connection.getBboxDBClient()).thenReturn(client);

		return new NetworkTupleSink(table, connection, INSTANCE, REGION_ID);
	}
}
