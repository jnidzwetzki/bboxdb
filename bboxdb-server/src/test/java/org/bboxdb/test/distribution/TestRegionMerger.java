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

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import org.bboxdb.commons.math.Hyperrectangle;
import org.bboxdb.distribution.allocator.DummyResourceAllocator;
import org.bboxdb.distribution.membership.BBoxDBInstance;
import org.bboxdb.distribution.membership.BBoxDBInstanceManager;
import org.bboxdb.distribution.membership.MembershipConnectionService;
import org.bboxdb.distribution.partitioner.DistributionRegionState;
import org.bboxdb.distribution.partitioner.KDtreeSpacePartitioner;
import org.bboxdb.distribution.partitioner.SpacePartitionerCache;
import org.bboxdb.distribution.partitioner.regionsplit.RegionMerger;
import org.bboxdb.distribution.region.DistributionRegion;
import org.bboxdb.distribution.zookeeper.DistributionGroupAdapter;
import org.bboxdb.distribution.zookeeper.DistributionRegionAdapter;
import org.bboxdb.distribution.zookeeper.ZookeeperClient;
import org.bboxdb.distribution.zookeeper.ZookeeperClientFactory;
import org.bboxdb.network.client.BBoxDBClient;
import org.bboxdb.network.client.connection.BBoxDBConnection;
import org.bboxdb.network.client.future.client.EmptyResultFuture;
import org.bboxdb.network.client.future.client.FutureRetryPolicy;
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
import org.junit.After;
import org.junit.Assert;
import org.junit.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

public class TestRegionMerger extends BBoxDBTestEnvironment {

	/**
	 * The name of the test group
	 */
	private static final String TEST_GROUP = "regionmerger";

	/**
	 * The name of the test table
	 */
	private static final TupleStoreName TABLE = new TupleStoreName(TEST_GROUP + "_table");

	/**
	 * The number of tuples
	 */
	private static final int TUPLES = 100;

	/**
	 * Some instances without a running server
	 */
	private static final List<BBoxDBInstance> FAKE_INSTANCES = Arrays.asList(
			new BBoxDBInstance("localhost:10000"),
			new BBoxDBInstance("localhost:10001"),
			new BBoxDBInstance("localhost:10002"));

	/**
	 * The storage registry
	 */
	private TupleStoreManagerRegistry registry;

	/**
	 * The space partitioner
	 */
	private KDtreeSpacePartitioner spacePartitioner;

	/**
	 * The merged region
	 */
	private DistributionRegion parent;

	/**
	 * The regions to merge
	 */
	private List<DistributionRegion> children;

	@After
	public void after() {
		if(registry != null) {
			registry.shutdown();
		}
	}

	/**
	 * Merge two regions
	 */
	@Test(timeout=60000)
	public void testMerge() throws Exception {
		createSplitRegion(ZookeeperClientFactory.getLocalInstanceName());

		new RegionMerger(registry).mergeRegion(children, spacePartitioner, registry);

		spacePartitioner.waitUntilNodeStateIs(parent, DistributionRegionState.ACTIVE);

		while(! parent.getDirectChildren().isEmpty()) {
			Thread.sleep(100);
		}

		final TupleStoreManager parentTable = registry.getTupleStoreManager(getLocalTable(parent));

		for(int i = 0; i < TUPLES; i++) {
			Assert.assertFalse(parentTable.get(Integer.toString(i)).isEmpty());
		}
	}

	/**
	 * The merged region rejects the tuples, so the merge has to be
	 * reverted and the data of the children must not be deleted
	 */
	@Test(timeout=60000)
	public void testRejectedLocalWriteKeepsData() throws Exception {
		createSplitRegion(ZookeeperClientFactory.getLocalInstanceName());

		registry.createTableIfNotExist(getLocalTable(parent), new TupleStoreConfiguration())
			.setToReadOnly();

		new RegionMerger(registry).mergeRegion(children, spacePartitioner, registry);

		checkMergeIsReverted();
	}

	/**
	 * The writes to one replica of the merged region fail, so the merge has to be
	 * reverted and the data of the children must not be deleted
	 */
	@Test(timeout=60000)
	public void testFailedNetworkWriteKeepsData() throws Exception {
		createSplitRegion(ZookeeperClientFactory.getLocalInstanceName(), FAKE_INSTANCES.get(0));

		final BBoxDBClient client = Mockito.mock(BBoxDBClient.class);
		Mockito.when(client.put(Mockito.anyString(), Mockito.any(Tuple.class)))
			.thenAnswer(i -> new EmptyResultFuture(() -> Arrays.asList(TestFuture.getFailingNetworkFuture()),
					FutureRetryPolicy.RETRY_POLICY_NONE));

		final BBoxDBConnection connection = Mockito.mock(BBoxDBConnection.class);
		Mockito.when(connection.getBboxDBClient()).thenReturn(client);

		final MembershipConnectionService connectionService = Mockito.mock(MembershipConnectionService.class);
		Mockito.when(connectionService.getConnectionForInstance(Mockito.any())).thenReturn(connection);

		try(final MockedStatic<MembershipConnectionService> service
				= Mockito.mockStatic(MembershipConnectionService.class)) {

			service.when(MembershipConnectionService::getInstance).thenReturn(connectionService);
			new RegionMerger(registry).mergeRegion(children, spacePartitioner, registry);
		}

		Mockito.verify(client, Mockito.atLeastOnce()).put(Mockito.anyString(), Mockito.any(Tuple.class));
		checkMergeIsReverted();
	}

	/**
	 * Check that the children are active and contain all data
	 */
	private void checkMergeIsReverted() throws Exception {
		Assert.assertEquals(DistributionRegionState.SPLIT, ZookeeperClientFactory.getZookeeperClient()
				.getDistributionRegionAdapter().getStateForDistributionRegion(parent));

		spacePartitioner.waitForSplitChildsReadyZookeeperCallback(parent, 2);

		for(int i = 0; i < TUPLES; i++) {
			final TupleStoreName childTable = getLocalTable(getChildForTuple(i));
			Assert.assertTrue(registry.isStorageManagerKnown(childTable));
			Assert.assertEquals(1, registry.getTupleStoreManager(childTable).get(Integer.toString(i)).size());
		}
	}

	/**
	 * Create a region that is split into two children, all regions are stored on the given instances
	 */
	private void createSplitRegion(final BBoxDBInstance... instances) throws Exception {
		EnvironmentHelper.resetTestEnvironment();

		// The split places one of the children on other instances than the parent
		final List<BBoxDBInstance> allInstances = new ArrayList<>(FAKE_INSTANCES);
		allInstances.add(ZookeeperClientFactory.getLocalInstanceName());

		// Use a fixed instance list. The real list could be changed concurrently by
		// a membership observer that was started by another test.
		final BBoxDBInstanceManager instanceManager = Mockito.mock(BBoxDBInstanceManager.class);
		Mockito.when(instanceManager.getInstances()).thenReturn(allInstances);

		try(final MockedStatic<BBoxDBInstanceManager> manager = Mockito.mockStatic(BBoxDBInstanceManager.class)) {
			manager.when(BBoxDBInstanceManager::getInstance).thenReturn(instanceManager);
			createAndSplitGroup((short) instances.length);
		}

		moveRegion(parent, instances);
		moveRegion(children.get(0), instances);
		moveRegion(children.get(1), instances);

		registry = new TupleStoreManagerRegistry();
		registry.init();

		for(int i = 0; i < TUPLES; i++) {
			registry.createTableIfNotExist(getLocalTable(getChildForTuple(i)), new TupleStoreConfiguration())
				.put(buildTuple(i));
		}
	}

	/**
	 * Create the distribution group and split the root region
	 */
	private void createAndSplitGroup(final short replicationFactor) throws Exception {
		final ZookeeperClient zookeeperClient = ZookeeperClientFactory.getZookeeperClient();

		final DistributionGroupConfiguration configuration = DistributionGroupConfigurationBuilder
				.create(2)
				.withReplicationFactor(replicationFactor)
				.withPlacementStrategy(DummyResourceAllocator.class.getName(), "")
				.build();

		final DistributionGroupAdapter groupAdapter = zookeeperClient.getDistributionGroupAdapter();
		final long version = groupAdapter.createDistributionGroup(TEST_GROUP, configuration);
		SpacePartitionerCache.getInstance().resetSpacePartitioner(TEST_GROUP);
		BBoxDBTestHelper.waitForSpacepartitonerUpdate(TEST_GROUP, version);

		zookeeperClient.getTupleStoreAdapter()
			.writeTuplestoreConfiguration(TABLE, new TupleStoreConfiguration());

		spacePartitioner = (KDtreeSpacePartitioner) SpacePartitionerCache.getInstance()
				.getSpacePartitionerForGroupName(TEST_GROUP);

		parent = spacePartitioner.getRootNode();
		spacePartitioner.splitNode(parent, TUPLES / 2.0 - 0.5);
		spacePartitioner.waitForSplitChildsReadyZookeeperCallback(parent, 2);
		spacePartitioner.splitComplete(parent, parent.getDirectChildren());
		spacePartitioner.waitUntilNodeStateIs(parent, DistributionRegionState.SPLIT);
		children = Arrays.asList(parent.getChildNumber(0), parent.getChildNumber(1));
	}

	/**
	 * Store the region on the given instances
	 */
	private static void moveRegion(final DistributionRegion region, final BBoxDBInstance... instances)
			throws Exception {

		final DistributionRegionAdapter adapter = ZookeeperClientFactory.getZookeeperClient()
				.getDistributionRegionAdapter();

		for(final BBoxDBInstance instance : adapter.getSystemsForDistributionRegion(region)) {
			adapter.deleteSystemFromDistributionRegion(region, instance);
		}

		final Set<BBoxDBInstance> newInstances = new HashSet<>(Arrays.asList(instances));
		adapter.allocateSystemsToRegion(adapter.getZookeeperPathForDistributionRegion(region), newInstances);

		while(! new HashSet<>(region.getSystems()).equals(newInstances)) {
			Thread.sleep(100);
		}
	}

	/**
	 * Get the child region for the tuple
	 */
	private DistributionRegion getChildForTuple(final int id) {
		return children.stream()
				.filter(r -> r.getConveringBox().intersects(buildTuple(id).getBoundingBox()))
				.findFirst()
				.orElseThrow(() -> new IllegalStateException("No region for tuple " + id));
	}

	/**
	 * Get the local table for the region
	 */
	private static TupleStoreName getLocalTable(final DistributionRegion region) {
		return TABLE.cloneWithDifferntRegionId(region.getRegionId());
	}

	/**
	 * Build a test tuple
	 */
	private static Tuple buildTuple(final int id) {
		final double pos = id;
		return new Tuple(Integer.toString(id), new Hyperrectangle(pos, pos, pos, pos), "value".getBytes());
	}
}
