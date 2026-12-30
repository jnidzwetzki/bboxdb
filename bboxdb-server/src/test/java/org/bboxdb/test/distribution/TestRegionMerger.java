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
import java.util.concurrent.atomic.AtomicBoolean;

import org.bboxdb.commons.RejectedException;
import org.bboxdb.distribution.allocator.DummyResourceAllocator;
import org.bboxdb.distribution.membership.BBoxDBInstance;
import org.bboxdb.distribution.membership.BBoxDBInstanceManager;
import org.bboxdb.distribution.membership.MembershipConnectionService;
import org.bboxdb.distribution.partitioner.DistributionRegionState;
import org.bboxdb.distribution.partitioner.DynamicgridSpacePartitioner;
import org.bboxdb.distribution.partitioner.KDtreeSpacePartitioner;
import org.bboxdb.distribution.partitioner.SpacePartitionerCache;
import org.bboxdb.distribution.partitioner.SpacePartitionerContext;
import org.bboxdb.distribution.partitioner.regionsplit.RegionMerger;
import org.bboxdb.distribution.region.DistributionRegion;
import org.bboxdb.distribution.region.DistributionRegionIdMapper;
import org.bboxdb.distribution.zookeeper.DistributionGroupAdapter;
import org.bboxdb.distribution.zookeeper.DistributionRegionAdapter;
import org.bboxdb.distribution.zookeeper.ZookeeperClient;
import org.bboxdb.distribution.zookeeper.ZookeeperClientFactory;
import org.bboxdb.distribution.zookeeper.ZookeeperException;
import org.bboxdb.misc.BBoxDBException;
import org.bboxdb.storage.entity.DistributionGroupConfiguration;
import org.bboxdb.storage.entity.DistributionGroupConfigurationBuilder;
import org.bboxdb.storage.entity.TupleStoreConfiguration;
import org.bboxdb.storage.entity.TupleStoreName;
import org.bboxdb.storage.tuplestore.manager.TupleStoreManager;
import org.bboxdb.storage.tuplestore.manager.TupleStoreManagerRegistry;
import org.bboxdb.storage.util.EnvironmentHelper;
import org.bboxdb.test.BBoxDBTestEnvironment;
import org.bboxdb.test.BBoxDBTestHelper;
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
	 * Merge two regions of a dynamic grid. The merged region is a new region.
	 */
	@Test(timeout=60000)
	public void testMergeInDynamicGrid() throws Exception {
		final DynamicgridSpacePartitioner grid = createSplitGrid();

		new RegionMerger(registry).mergeRegion(grid.getMergeCandidates(children.get(1)).get(0), grid, registry);

		// Only the merged region is left
		while(parent.getDirectChildren().size() != 1) {
			Thread.sleep(100);
		}

		final DistributionRegion mergedRegion = parent.getDirectChildren().get(0);
		Assert.assertFalse(children.contains(mergedRegion));
		grid.waitUntilNodeStateIs(mergedRegion, DistributionRegionState.ACTIVE);

		final TupleStoreManager mergedTable = registry.getTupleStoreManager(getLocalTable(mergedRegion));

		for(int i = 0; i < TUPLES; i++) {
			Assert.assertEquals(1, mergedTable.get(Integer.toString(i)).size());
		}
	}

	/**
	 * The merged region of a dynamic grid can not be activated, so it has to be deleted and the 
	 * source regions have to be used
	 */
	@Test(timeout=60000)
	public void testFailedMergeInDynamicGrid() throws Exception {
		final DynamicgridSpacePartitioner grid = Mockito.spy(createSplitGrid());
		Mockito.doThrow(new BBoxDBException("Merge failed")).when(grid).mergeComplete(Mockito.any(), Mockito.any());

		new RegionMerger(registry).mergeRegion(children, grid, registry);

		Mockito.verify(grid).mergeComplete(Mockito.any(), Mockito.any());

		while(! new HashSet<>(parent.getDirectChildren()).equals(new HashSet<>(children))) {
			Thread.sleep(100);
		}

		checkChildrenAreUsed();
	}

	/**
	 * One region of the dynamic grid is already split or merged by another system. The merge must 
	 * not be started and the state of the regions must not be changed.
	 */
	@Test(timeout=60000)
	public void testMergeOfUsedRegionInDynamicGrid() throws Exception {
		final DynamicgridSpacePartitioner grid = createSplitGrid();
		final DistributionRegionAdapter adapter = ZookeeperClientFactory.getZookeeperClient()
				.getDistributionRegionAdapter();
		Assert.assertTrue(adapter.setToFull(children.get(1)));

		new RegionMerger(registry).mergeRegion(children, grid, registry);

		Assert.assertEquals(DistributionRegionState.ACTIVE, adapter.getStateForDistributionRegion(children.get(0)));
		Assert.assertEquals(DistributionRegionState.ACTIVE_FULL, adapter.getStateForDistributionRegion(children.get(1)));
		Assert.assertEquals(new HashSet<>(children), new HashSet<>(parent.getDirectChildren()));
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

		final AtomicBoolean inserted = new AtomicBoolean(false);

		// Insert a new tuple during the merge
		final MembershipConnectionService connectionService 
			= RedistributionTestHelper.getFailingConnectionService(() -> {

			if(inserted.getAndSet(true)) {
				return;
			}

			for(final DistributionRegion child : children) {
				while(child.getState() != DistributionRegionState.MERGING_CHILDREN) {
					Thread.sleep(10);
				}
			}

			RedistributionTestHelper.insertTuple(RedistributionTestHelper.buildTuple(TUPLES), TABLE, parent, registry);
		});

		try(final MockedStatic<MembershipConnectionService> service
				= Mockito.mockStatic(MembershipConnectionService.class)) {

			service.when(MembershipConnectionService::getInstance).thenReturn(connectionService);
			new RegionMerger(registry).mergeRegion(children, spacePartitioner, registry);
		}

		Assert.assertTrue(inserted.get());
		checkMergeIsReverted();

		// The merged region is deleted, so the new tuple has to be stored in the child
		final TupleStoreName childTable = getLocalTable(getChildForTuple(TUPLES));
		Assert.assertEquals(1, registry.getTupleStoreManager(childTable).get(Integer.toString(TUPLES)).size());
	}

	/**
	 * The table of a child is stopped before the data is read, this happens when the server is 
	 * stopped during a merge. The data is not copied, so the children must not be deleted.
	 */
	@Test(timeout=60000)
	public void testStoppedTableKeepsData() throws Exception {
		createSplitRegion(ZookeeperClientFactory.getLocalInstanceName());
		registry.getTupleStoreManager(getLocalTable(children.get(1))).shutdown();

		new RegionMerger(registry).mergeRegion(children, spacePartitioner, registry);

		Assert.assertEquals(DistributionRegionState.SPLIT, ZookeeperClientFactory.getZookeeperClient()
				.getDistributionRegionAdapter().getStateForDistributionRegion(parent));
		spacePartitioner.waitForSplitChildsReadyZookeeperCallback(parent, 2);
	}

	/**
	 * One of the children can not be deleted after the merge. The other child is already 
	 * deleted, so the merged region has to be used.
	 */
	@Test(timeout=60000)
	public void testFailedDeleteKeepsData() throws Exception {
		createSplitRegion(ZookeeperClientFactory.getLocalInstanceName());

		final DistributionRegionAdapter adapter = getAdapterSpy();
		Mockito.doThrow(new ZookeeperException("Delete failed")).when(adapter).deleteChild(children.get(1));

		new RegionMerger(registry).mergeRegion(children, getSpacePartitioner(adapter), registry);

		Mockito.verify(adapter).deleteChild(children.get(0));
		Mockito.verify(adapter).deleteChild(children.get(1));
		Assert.assertEquals(DistributionRegionState.ACTIVE, adapter.getStateForDistributionRegion(parent));
		spacePartitioner.waitUntilNodeStateIs(parent, DistributionRegionState.ACTIVE);

		final TupleStoreManager parentTable = registry.getTupleStoreManager(getLocalTable(parent));

		for(int i = 0; i < TUPLES; i++) {
			Assert.assertEquals(1, parentTable.get(Integer.toString(i)).size());
		}
	}

	/**
	 * The merged region can not be activated, so the merge has to be
	 * reverted and the data of the children must not be deleted
	 */
	@Test(timeout=60000)
	public void testFailedActivationKeepsData() throws Exception {
		createSplitRegion(ZookeeperClientFactory.getLocalInstanceName());

		final DistributionRegionAdapter adapter = getAdapterSpy();
		Mockito.doThrow(new ZookeeperException("Update failed")).when(adapter)
			.setStateForDistributionRegion(parent, DistributionRegionState.ACTIVE);

		new RegionMerger(registry).mergeRegion(children, getSpacePartitioner(adapter), registry);

		checkMergeIsReverted();
	}

	/**
	 * A client with an outdated routing writes only to a child, after the data of the child is 
	 * copied. The write has to be rejected, because the tuple is not part of the merged region.
	 */
	@Test(timeout=60000)
	public void testOutdatedRoutingDuringMerge() throws Exception {
		createSplitRegion(ZookeeperClientFactory.getLocalInstanceName());

		final AtomicBoolean rejected = new AtomicBoolean(false);
		final DistributionRegionAdapter adapter = getAdapterSpy();

		Mockito.doAnswer(i -> {
			try {
				RedistributionTestHelper.insertTupleIntoRegion(RedistributionTestHelper.buildTuple(TUPLES),
						TABLE, getChildForTuple(TUPLES), registry);
			} catch (RejectedException e) {
				rejected.set(true);
			}

			return i.callRealMethod();
		}).when(adapter).setStateForDistributionRegion(parent, DistributionRegionState.ACTIVE);

		new RegionMerger(registry).mergeRegion(children, getSpacePartitioner(adapter), registry);

		spacePartitioner.waitUntilNodeStateIs(parent, DistributionRegionState.ACTIVE);
		Assert.assertTrue("The write is accepted, but the tuple is lost", rejected.get());

		// The routing contains the children until they are deleted
		while(! parent.getDirectChildren().isEmpty()) {
			Thread.sleep(10);
		}

		// The client repeats the write with an updated routing
		RedistributionTestHelper.insertTuple(RedistributionTestHelper.buildTuple(TUPLES), TABLE, parent, registry);
		Assert.assertEquals(1, registry.getTupleStoreManager(getLocalTable(parent))
				.get(Integer.toString(TUPLES)).size());
	}

	/**
	 * Get an adapter whose methods can be replaced
	 */
	private DistributionRegionAdapter getAdapterSpy() {
		return Mockito.spy(ZookeeperClientFactory.getZookeeperClient().getDistributionRegionAdapter());
	}

	/**
	 * Get a space partitioner that uses the given adapter
	 */
	private KDtreeSpacePartitioner getSpacePartitioner(final DistributionRegionAdapter adapter) {
		final ZookeeperClient zookeeperClient = Mockito.mock(ZookeeperClient.class);
		Mockito.when(zookeeperClient.getDistributionRegionAdapter()).thenReturn(adapter);

		final KDtreeSpacePartitioner result = new KDtreeSpacePartitioner();
		result.init(new SpacePartitionerContext("", TEST_GROUP, zookeeperClient, new HashSet<>(),
				new DistributionRegionIdMapper(TEST_GROUP)));

		return result;
	}

	/**
	 * Check that the children are active and contain all data
	 */
	private void checkMergeIsReverted() throws Exception {
		Assert.assertEquals(DistributionRegionState.SPLIT, ZookeeperClientFactory.getZookeeperClient()
				.getDistributionRegionAdapter().getStateForDistributionRegion(parent));

		spacePartitioner.waitForSplitChildsReadyZookeeperCallback(parent, 2);
		checkChildrenAreUsed();
	}

	/**
	 * Check that the children contain all data and accept writes
	 */
	private void checkChildrenAreUsed() throws Exception {
		for(int i = 0; i < TUPLES; i++) {
			final TupleStoreName childTable = getLocalTable(getChildForTuple(i));
			Assert.assertTrue(registry.isStorageManagerKnown(childTable));
			Assert.assertEquals(1, registry.getTupleStoreManager(childTable).get(Integer.toString(i)).size());
		}

		// The children have to accept regular writes again
		for(final DistributionRegion child : children) {
			while(! isWriteAccepted(child)) {
				Thread.sleep(100);
			}
		}
	}

	/**
	 * Is a regular write accepted by the given region?
	 */
	private boolean isWriteAccepted(final DistributionRegion region) {
		try {
			final int id = (region == getChildForTuple(0)) ? 0 : TUPLES - 1;
			RedistributionTestHelper.insertTupleIntoRegion(RedistributionTestHelper.buildTuple(id),
					TABLE, region, registry);
			return true;
		} catch (RejectedException e) {
			return false;
		}
	}

	/**
	 * Create a region that is split into two children, all regions are stored on the given instances
	 */
	private void createSplitRegion(final BBoxDBInstance... instances) throws Exception {
		createSplitRegion(() -> createAndSplitGroup((short) instances.length), instances);
	}

	/**
	 * Create a dynamic grid with one row that is split into two regions
	 */
	private DynamicgridSpacePartitioner createSplitGrid() throws Exception {
		createSplitRegion(this::createAndSplitGrid, ZookeeperClientFactory.getLocalInstanceName());

		return (DynamicgridSpacePartitioner) SpacePartitionerCache.getInstance()
				.getSpacePartitionerForGroupName(TEST_GROUP);
	}

	/**
	 * Create the regions with the given action and store the tuples in the children
	 */
	private void createSplitRegion(final RedistributionTestHelper.RedistributionAction createRegions, 
			final BBoxDBInstance... instances) throws Exception {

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
			createRegions.run();
		}

		// The rows of a grid are not stored on a system
		if(! parent.getSystems().isEmpty()) {
			RedistributionTestHelper.moveRegion(parent, instances);
		}

		RedistributionTestHelper.moveRegion(children.get(0), instances);
		RedistributionTestHelper.moveRegion(children.get(1), instances);

		registry = new TupleStoreManagerRegistry();
		registry.init();

		for(int i = 0; i < TUPLES; i++) {
			registry.createTableIfNotExist(getLocalTable(getChildForTuple(i)), new TupleStoreConfiguration())
				.put(RedistributionTestHelper.buildTuple(i));
		}
	}

	/**
	 * Create the distribution group and split the root region
	 */
	private void createAndSplitGroup(final short replicationFactor) throws Exception {
		createGroup(DistributionGroupConfigurationBuilder
				.create(2)
				.withReplicationFactor(replicationFactor)
				.withPlacementStrategy(DummyResourceAllocator.class.getName(), "")
				.build());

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
	 * Create the distribution group with a dynamic grid and split the only cell
	 */
	private void createAndSplitGrid() throws Exception {
		createGroup(DistributionGroupConfigurationBuilder
				.create(2)
				.withReplicationFactor((short) 1)
				.withSpacePartitioner(DynamicgridSpacePartitioner.class.getName(), "[[0.0,100.0]:[0.0,100.0]];100")
				.withPlacementStrategy(DummyResourceAllocator.class.getName(), "")
				.build());

		final DynamicgridSpacePartitioner grid = (DynamicgridSpacePartitioner) SpacePartitionerCache.getInstance()
				.getSpacePartitionerForGroupName(TEST_GROUP);

		parent = grid.getRootNode().getChildNumber(0);
		final DistributionRegion cell = parent.getChildNumber(0);
		grid.waitUntilNodeStateIs(cell, DistributionRegionState.ACTIVE);
		children = grid.splitNode(cell, TUPLES / 2.0 - 0.5);
		grid.splitComplete(cell, children);

		while(cell.isPartOfTree()) {
			Thread.sleep(10);
		}
	}

	/**
	 * Create the distribution group and the table
	 */
	private void createGroup(final DistributionGroupConfiguration configuration) throws Exception {
		final ZookeeperClient zookeeperClient = ZookeeperClientFactory.getZookeeperClient();
		final DistributionGroupAdapter groupAdapter = zookeeperClient.getDistributionGroupAdapter();
		final long version = groupAdapter.createDistributionGroup(TEST_GROUP, configuration);
		SpacePartitionerCache.getInstance().resetSpacePartitioner(TEST_GROUP);
		BBoxDBTestHelper.waitForSpacepartitonerUpdate(TEST_GROUP, version);

		zookeeperClient.getTupleStoreAdapter()
			.writeTuplestoreConfiguration(TABLE, new TupleStoreConfiguration());
	}

	/**
	 * Get the child region for the tuple
	 */
	private DistributionRegion getChildForTuple(final int id) {
		return children.stream()
				.filter(r -> r.getConveringBox().intersects(RedistributionTestHelper.buildTuple(id).getBoundingBox()))
				.findFirst()
				.orElseThrow(() -> new IllegalStateException("No region for tuple " + id));
	}

	/**
	 * Get the local table for the region
	 */
	private static TupleStoreName getLocalTable(final DistributionRegion region) {
		return TABLE.cloneWithDifferntRegionId(region.getRegionId());
	}
}
