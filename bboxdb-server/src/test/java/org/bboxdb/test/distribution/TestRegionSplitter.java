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

import org.bboxdb.commons.math.Hyperrectangle;
import org.bboxdb.distribution.allocator.DummyResourceAllocator;
import org.bboxdb.distribution.partitioner.DistributionRegionState;
import org.bboxdb.distribution.partitioner.SpacePartitioner;
import org.bboxdb.distribution.partitioner.SpacePartitionerCache;
import org.bboxdb.distribution.partitioner.regionsplit.RegionSplitter;
import org.bboxdb.distribution.partitioner.regionsplit.tuplesink.NetworkTupleSink;
import org.bboxdb.distribution.region.DistributionRegion;
import org.bboxdb.distribution.zookeeper.DistributionRegionAdapter;
import org.bboxdb.distribution.zookeeper.ZookeeperClientFactory;
import org.bboxdb.misc.BBoxDBException;
import org.bboxdb.network.client.BBoxDBClient;
import org.bboxdb.network.client.connection.BBoxDBConnection;
import org.bboxdb.network.client.future.client.EmptyResultFuture;
import org.bboxdb.network.client.future.client.FutureRetryPolicy;
import org.bboxdb.network.client.future.network.NetworkOperationFutureImpl;
import org.bboxdb.storage.StorageManagerException;
import org.bboxdb.storage.entity.DistributionGroupConfiguration;
import org.bboxdb.storage.entity.DistributionGroupConfigurationBuilder;
import org.bboxdb.storage.entity.Tuple;
import org.bboxdb.storage.entity.TupleStoreConfiguration;
import org.bboxdb.storage.entity.TupleStoreName;
import org.bboxdb.storage.tuplestore.manager.TupleStoreManager;
import org.bboxdb.storage.tuplestore.manager.TupleStoreManagerRegistry;
import org.bboxdb.storage.util.EnvironmentHelper;
import org.bboxdb.test.BBoxDBTestEnvironment;
import org.bboxdb.test.BBoxDBTestHelper;
import org.bboxdb.test.TestFuture;
import org.junit.Assert;
import org.junit.Test;
import org.mockito.Mockito;

public class TestRegionSplitter extends BBoxDBTestEnvironment {

	/**
	 * The name of the test group
	 */
	private static final String TEST_GROUP = "regionsplitter";

	/**
	 * The name of the test table
	 */
	private static final TupleStoreName TABLE = new TupleStoreName(TEST_GROUP + "_table");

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

		BBoxDBTestHelper.recreateDistributionGroup(null, TEST_GROUP, configuration, 2);

		ZookeeperClientFactory.getZookeeperClient().getTupleStoreAdapter()
			.writeTuplestoreConfiguration(TABLE, new TupleStoreConfiguration());

		final SpacePartitioner spacePartitioner = SpacePartitionerCache.getInstance()
				.getSpacePartitionerForGroupName(TEST_GROUP);
		final DistributionRegion region = spacePartitioner.getRootNode();

		final TupleStoreManagerRegistry registry = new TupleStoreManagerRegistry();
		registry.init();

		try {
			final TupleStoreName localTable = TABLE.cloneWithDifferntRegionId(region.getRegionId());
			final TupleStoreManager manager = registry.createTableIfNotExist(
					localTable, new TupleStoreConfiguration());

			for(int i = 0; i < TUPLES; i++) {
				manager.put(buildTuple(i));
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

			manager.put(buildTuple(TUPLES));
			Assert.assertEquals(1, manager.get(Integer.toString(TUPLES)).size());
		} finally {
			registry.shutdown();
		}
	}

	/**
	 * A failed network write has to be reported
	 */
	@Test(timeout=60000, expected=StorageManagerException.class)
	public void testFailedNetworkWrite() throws StorageManagerException, BBoxDBException {
		final NetworkTupleSink tupleSink = getNetworkTupleSink(TestFuture.getFailingNetworkFuture());

		try {
			tupleSink.sinkTuple(buildTuple(1));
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
		tupleSink.sinkTuple(buildTuple(1));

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
	private static NetworkTupleSink getNetworkTupleSink(final NetworkOperationFutureImpl future)
			throws BBoxDBException {

		final BBoxDBClient client = Mockito.mock(BBoxDBClient.class);
		Mockito.when(client.put(Mockito.anyString(), Mockito.any(Tuple.class)))
			.thenAnswer(i -> new EmptyResultFuture(() -> Arrays.asList(future),
					FutureRetryPolicy.RETRY_POLICY_NONE));

		final BBoxDBConnection connection = Mockito.mock(BBoxDBConnection.class);
		Mockito.when(connection.getBboxDBClient()).thenReturn(client);

		return new NetworkTupleSink(TABLE, connection);
	}

	/**
	 * Build a test tuple
	 */
	private static Tuple buildTuple(final int id) {
		final double pos = id;
		return new Tuple(Integer.toString(id), new Hyperrectangle(pos, pos, pos, pos), "value".getBytes());
	}
}
