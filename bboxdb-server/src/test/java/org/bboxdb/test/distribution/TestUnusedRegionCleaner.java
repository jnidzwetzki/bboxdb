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
package org.bboxdb.test.distribution;

import java.util.Arrays;
import java.util.HashSet;

import org.bboxdb.commons.math.DoubleInterval;
import org.bboxdb.commons.math.Hyperrectangle;
import org.bboxdb.distribution.membership.BBoxDBInstance;
import org.bboxdb.distribution.membership.MembershipConnectionService;
import org.bboxdb.distribution.partitioner.DistributionRegionState;
import org.bboxdb.distribution.partitioner.DynamicgridSpacePartitioner;
import org.bboxdb.distribution.partitioner.KDtreeSpacePartitioner;
import org.bboxdb.distribution.partitioner.SpacePartitioner;
import org.bboxdb.distribution.partitioner.SpacePartitionerCache;
import org.bboxdb.distribution.partitioner.regionsplit.RegionMergeHelper;
import org.bboxdb.distribution.partitioner.regionsplit.UnusedRegionCleaner;
import org.bboxdb.distribution.region.DistributionRegion;
import org.bboxdb.distribution.zookeeper.DistributionRegionAdapter;
import org.bboxdb.distribution.zookeeper.ZookeeperClient;
import org.bboxdb.distribution.zookeeper.ZookeeperClientFactory;
import org.bboxdb.distribution.zookeeper.ZookeeperException;
import org.bboxdb.storage.entity.DistributionGroupConfigurationBuilder;
import org.bboxdb.storage.entity.TupleStoreConfiguration;
import org.bboxdb.storage.entity.TupleStoreName;
import org.bboxdb.storage.sstable.compact.SSTableServiceRunnable;
import org.bboxdb.storage.tuplestore.manager.TupleStoreManagerRegistry;
import org.bboxdb.storage.util.EnvironmentHelper;
import org.bboxdb.test.BBoxDBTestEnvironment;
import org.bboxdb.test.BBoxDBTestHelper;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.mockito.MockedConstruction;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

public class TestUnusedRegionCleaner extends BBoxDBTestEnvironment {

	/**
	 * The name of the test group
	 */
	private static final String TEST_GROUP = "unusedregions";

	/**
	 * The name of the test table
	 */
	private static final TupleStoreName TABLE = new TupleStoreName(TEST_GROUP + "_table");

	/**
	 * An instance without a running server
	 */
	private static final BBoxDBInstance FAKE_INSTANCE = new BBoxDBInstance("localhost:10000");

	/**
	 * The storage registry
	 */
	private TupleStoreManagerRegistry registry;

	/**
	 * The region adapter
	 */
	private DistributionRegionAdapter adapter;

	@Before
	public void before() throws Exception {
		EnvironmentHelper.resetTestEnvironment();
		adapter = ZookeeperClientFactory.getZookeeperClient().getDistributionRegionAdapter();
		registry = new TupleStoreManagerRegistry();

		// Only the test should delete the regions
		try(final MockedConstruction<SSTableServiceRunnable> service 
				= Mockito.mockConstruction(SSTableServiceRunnable.class)) {

			registry.init();
		}
	}

	@After
	public void after() {
		registry.shutdown();
	}

	/**
	 * The children of a failed split contain data that is missing in the parent
	 */
	@Test(timeout=60000)
	public void testChildrenOfActiveRegion() throws Exception {
		final DistributionRegion root = createTree();
		insertTuple(1, root);
		insertTuple(10, createRegion(root, 0, getBox(0, 50), DistributionRegionState.ACTIVE));
		insertTuple(90, createRegion(root, 1, getBox(50, 100), DistributionRegionState.ACTIVE));

		final SpacePartitioner spacePartitioner = getSpacePartitioner();
		Assert.assertFalse(spacePartitioner.isSplitable(root));

		// The service has to delete the regions
		new SSTableServiceRunnable(registry.getAllStorages().get(0)).execute();

		Assert.assertTrue(root.getDirectChildren().isEmpty());
		Assert.assertTrue(spacePartitioner.isSplitable(root));
		checkState(root, DistributionRegionState.ACTIVE);
		checkTuples(root, 1, 10, 90);
	}

	/**
	 * An unused child is also split. A child without systems contains no data. 
	 */
	@Test(timeout=60000)
	public void testNestedRegions() throws Exception {
		final DistributionRegion root = createTree();
		final DistributionRegion left = createRegion(root, 0, getBox(0, 50), DistributionRegionState.SPLIT);
		createRegion(root, 1, getBox(50, 100), DistributionRegionState.CREATING, new BBoxDBInstance[0]);
		insertTuple(10, createRegion(left, 0, getBox(0, 25), DistributionRegionState.ACTIVE));
		insertTuple(30, createRegion(left, 1, getBox(25, 50), DistributionRegionState.ACTIVE));

		// Regions below an active region are not merged
		Assert.assertFalse(RegionMergeHelper.isMergingSupported(left));

		cleanUp(root);

		Assert.assertTrue(root.getDirectChildren().isEmpty());
		checkTuples(root, 10, 30);
	}

	/**
	 * The data of the child is already merged, the missing tuple was deleted after the merge
	 */
	@Test(timeout=60000)
	public void testMergedChildrenAreNotCopied() throws Exception {
		final DistributionRegion root = createTree();
		insertTuple(1, root);
		insertTuple(10, createRegion(root, 0, getBox(0, 50), DistributionRegionState.MERGING_CHILDREN));

		cleanUp(root);

		Assert.assertTrue(root.getDirectChildren().isEmpty());
		checkTuples(root, 1);
	}

	/**
	 * The regions of a running split or merge are not deleted
	 */
	@Test(timeout=60000)
	public void testRunningOperationInTree() throws Exception {
		final DistributionRegion root = createTree();
		createRegion(root, 0, getBox(0, 50), DistributionRegionState.ACTIVE);
		createRegion(root, 1, getBox(50, 100), DistributionRegionState.ACTIVE);

		for(final DistributionRegionState state : Arrays.asList(DistributionRegionState.ACTIVE_FULL, 
				DistributionRegionState.SPLITTING, DistributionRegionState.SPLIT, 
				DistributionRegionState.SPLIT_MERGING, DistributionRegionState.MERGING_PARENT)) {

			setState(root, state);
			cleanUp(root);
			Assert.assertEquals(2, root.getDirectChildren().size());
			checkState(root, state);
		}
	}

	/**
	 * A split of the parent is started, but this is not known on the local node
	 */
	@Test(timeout=60000)
	public void testOutdatedState() throws Exception {
		final DistributionRegion root = createTree();
		final DistributionRegion left = createRegion(root, 0, getBox(0, 50), DistributionRegionState.ACTIVE);

		final DistributionRegionAdapter adapterSpy = Mockito.spy(adapter);
		Mockito.doReturn(false).when(adapterSpy).setToFull(root);
		new UnusedRegionCleaner(registry, adapterSpy).deleteUnusedRegions(root);

		Mockito.verify(adapterSpy).setToFull(root);
		Assert.assertTrue(left.isPartOfTree());
	}

	/**
	 * The data can not be read from the other node, so the region must not be deleted
	 */
	@Test(timeout=60000)
	public void testFailedCopy() throws Exception {
		final DistributionRegion root = createTree();
		final DistributionRegion left = createRegion(root, 0, getBox(0, 50), 
				DistributionRegionState.ACTIVE, FAKE_INSTANCE);

		final MembershipConnectionService connectionService = Mockito.mock(MembershipConnectionService.class);

		try(final MockedStatic<MembershipConnectionService> service
				= Mockito.mockStatic(MembershipConnectionService.class)) {

			service.when(MembershipConnectionService::getInstance).thenReturn(connectionService);
			cleanUp(root);
		}

		Mockito.verify(connectionService).getConnectionForInstance(FAKE_INSTANCE);
		Assert.assertTrue(left.isPartOfTree());
		checkState(root, DistributionRegionState.ACTIVE);
		checkState(left, DistributionRegionState.ACTIVE);
	}

	/**
	 * The server is stopped, so the data of the region can not be read. Nevertheless, the regions 
	 * have to be unlocked.
	 */
	@Test(timeout=60000)
	public void testStoppedServer() throws Exception {
		final DistributionRegion root = createTree();
		final DistributionRegion left = createRegion(root, 0, getBox(0, 50), DistributionRegionState.ACTIVE);
		insertTuple(10, left);
		registry.getTupleStoreManager(TABLE.cloneWithDifferntRegionId(left.getRegionId())).shutdown();

		cleanUp(root);
		checkState(root, DistributionRegionState.ACTIVE);
		checkState(left, DistributionRegionState.ACTIVE);

		// The thread is interrupted while the region is deleted
		final DistributionRegionAdapter adapterSpy = Mockito.spy(adapter);
		Mockito.doAnswer(i -> {
			Thread.currentThread().interrupt();
			return i.callRealMethod();
		}).when(adapterSpy).setToFull(left);
		new UnusedRegionCleaner(registry, adapterSpy).deleteUnusedRegions(root);

		Assert.assertTrue(Thread.interrupted());
		Mockito.verify(adapterSpy).setToFull(left);
		checkState(root, DistributionRegionState.ACTIVE);
		checkState(left, DistributionRegionState.ACTIVE);
	}

	/**
	 * The region can not be deleted at the first attempt
	 */
	@Test(timeout=60000)
	public void testFailedDelete() throws Exception {
		final DistributionRegion root = createTree();
		final DistributionRegion left = createRegion(root, 0, getBox(0, 50), DistributionRegionState.ACTIVE);
		insertTuple(10, left);

		final DistributionRegionAdapter adapterSpy = Mockito.spy(adapter);
		Mockito.doThrow(new ZookeeperException("Delete failed")).when(adapterSpy).deleteChild(left);
		new UnusedRegionCleaner(registry, adapterSpy).deleteUnusedRegions(root);

		Mockito.verify(adapterSpy).deleteChild(left);
		checkState(root, DistributionRegionState.ACTIVE);
		checkState(left, DistributionRegionState.ACTIVE);

		cleanUp(root);
		Assert.assertTrue(root.getDirectChildren().isEmpty());
		checkTuples(root, 10);
	}

	/**
	 * The active region is stored on another node, this node has to delete the unused region
	 */
	@Test(timeout=60000)
	public void testOtherNodeIsResponsible() throws Exception {
		final DistributionRegion root = createTree();
		createRegion(root, 0, getBox(0, 50), DistributionRegionState.ACTIVE);
		RedistributionTestHelper.moveRegion(root, FAKE_INSTANCE);

		cleanUp(root);
		Assert.assertEquals(1, root.getDirectChildren().size());
	}

	/**
	 * Old merges have created merged regions that are active and never used
	 */
	@Test(timeout=60000)
	public void testMergedRegionsInGrid() throws Exception {
		final DistributionRegion row = createGrid();
		final DistributionRegion left = row.getChildNumber(1);
		final DistributionRegion right = row.getChildNumber(2);
		insertTuple(10, left);
		insertTuple(90, right);
		insertTuple(20, createRegion(row, 3, getBox(0, 100), DistributionRegionState.ACTIVE));
		insertTuple(80, createRegion(row, 4, getBox(0, 100), DistributionRegionState.ACTIVE));

		Assert.assertTrue(getSpacePartitioner().getMergeCandidates(left).isEmpty());

		cleanUp(row.getRootRegion());

		Assert.assertEquals(new HashSet<>(Arrays.asList(1L, 2L)), new HashSet<>(row.getAllChildrenNumbers()));
		checkTuples(left, 10, 20);
		checkTuples(right, 80, 90);
		checkState(left, DistributionRegionState.ACTIVE);
		checkState(right, DistributionRegionState.ACTIVE);

		// The regions can be merged again
		waitUntil(() -> ! getSpacePartitioner().getMergeCandidates(left).isEmpty());
	}

	/**
	 * The source regions of a merge could not be deleted
	 */
	@Test(timeout=60000)
	public void testSourceRegionsInGrid() throws Exception {
		final DistributionRegion row = createGrid();
		insertTuple(10, row.getChildNumber(1));
		setState(row.getChildNumber(1), DistributionRegionState.MERGING_CHILDREN);
		setState(row.getChildNumber(2), DistributionRegionState.MERGING_CHILDREN);
		final DistributionRegion merged = createRegion(row, 3, getBox(0, 100), DistributionRegionState.ACTIVE);
		insertTuple(20, merged);

		cleanUp(row.getRootRegion());

		Assert.assertEquals(Arrays.asList(3L), row.getAllChildrenNumbers());
		checkTuples(merged, 20);
	}

	/**
	 * The regions of a running split or merge are not deleted
	 */
	@Test(timeout=60000)
	public void testRunningOperationInGrid() throws Exception {
		final DistributionRegion row = createGrid();
		final DistributionRegion left = row.getChildNumber(1);
		final DistributionRegion right = row.getChildNumber(2);

		// Merge
		setState(left, DistributionRegionState.ACTIVE_FULL);
		setState(right, DistributionRegionState.ACTIVE_FULL);
		final DistributionRegion merged = createRegion(row, 3, getBox(0, 100), DistributionRegionState.SPLIT);
		cleanUp(row.getRootRegion());
		setState(merged, DistributionRegionState.MERGING_PARENT);
		setState(left, DistributionRegionState.MERGING_CHILDREN);
		setState(right, DistributionRegionState.MERGING_CHILDREN);
		cleanUp(row.getRootRegion());
		Assert.assertEquals(3, row.getDirectChildren().size());

		// Split
		setState(left, DistributionRegionState.ACTIVE);
		setState(right, DistributionRegionState.ACTIVE);

		for(final DistributionRegionState state : Arrays.asList(
				DistributionRegionState.ACTIVE_FULL, DistributionRegionState.SPLITTING)) {

			setState(merged, state);
			cleanUp(row.getRootRegion());
			Assert.assertEquals(3, row.getDirectChildren().size());
		}
	}

	/**
	 * A region is needed when a single position is not covered by the other regions
	 */
	@Test(timeout=60000)
	public void testPartlyCoveredRegionInGrid() throws Exception {
		final DistributionRegion row = createGrid();
		adapter.deleteChild(row.getChildNumber(1));
		waitUntil(() -> row.getDirectChildren().size() == 1);

		// The existing region begins after 50, so the position 50 is only part of the merged region
		createRegion(row, 3, getBox(new DoubleInterval(0, 50, true, false)), DistributionRegionState.ACTIVE);
		createRegion(row, 4, getBox(0, 100), DistributionRegionState.ACTIVE);

		cleanUp(row.getRootRegion());

		Assert.assertEquals(Arrays.asList(4L), row.getAllChildrenNumbers());
	}

	/**
	 * Delete the unused regions
	 */
	private void cleanUp(final DistributionRegion root) {
		new UnusedRegionCleaner(registry).deleteUnusedRegions(root);
	}

	/**
	 * Create a distribution group with a tree
	 * @return the root region, it is stored on the local instance
	 */
	private DistributionRegion createTree() throws Exception {
		createGroup(KDtreeSpacePartitioner.class.getName(), "[[0.0,100.0]:[0.0,100.0]]");
		final DistributionRegion root = getSpacePartitioner().getRootNode();
		RedistributionTestHelper.moveRegion(root, ZookeeperClientFactory.getLocalInstanceName());
		return root;
	}

	/**
	 * Create a distribution group with a dynamic grid that contains the regions [0,50] and (50,100]
	 * @return the parent of the regions
	 */
	private DistributionRegion createGrid() throws Exception {
		createGroup(DynamicgridSpacePartitioner.class.getName(), "[[0.0,100.0]:[0.0,100.0]];100");
		final DistributionRegion row = getSpacePartitioner().getRootNode().getChildNumber(0);

		adapter.deleteChild(row.getChildNumber(0));
		waitUntil(() -> row.getDirectChildren().isEmpty());

		createRegion(row, 1, getBox(0, 50), DistributionRegionState.ACTIVE);
		createRegion(row, 2, getBox(50, 100), DistributionRegionState.ACTIVE);

		return row;
	}

	/**
	 * Create the distribution group and the table
	 */
	private void createGroup(final String spacePartitioner, final String config) throws Exception {
		final ZookeeperClient zookeeperClient = ZookeeperClientFactory.getZookeeperClient();

		// The systems are assigned by the test
		final long version = zookeeperClient.getDistributionGroupAdapter().createDistributionGroup(TEST_GROUP, 
				DistributionGroupConfigurationBuilder.create(2)
					.withReplicationFactor((short) 0)
					.withSpacePartitioner(spacePartitioner, config)
					.build());

		SpacePartitionerCache.getInstance().resetSpacePartitioner(TEST_GROUP);
		BBoxDBTestHelper.waitForSpacepartitonerUpdate(TEST_GROUP, version);

		zookeeperClient.getTupleStoreAdapter().writeTuplestoreConfiguration(TABLE, new TupleStoreConfiguration());
	}

	/**
	 * Create a region that is stored on the local instance
	 */
	private DistributionRegion createRegion(final DistributionRegion parent, final long childNumber, 
			final Hyperrectangle box, final DistributionRegionState state) throws Exception {

		return createRegion(parent, childNumber, box, state, 
				new BBoxDBInstance[] {ZookeeperClientFactory.getLocalInstanceName()});
	}

	/**
	 * Create a region that is stored on the given instances
	 */
	private DistributionRegion createRegion(final DistributionRegion parent, final long childNumber, 
			final Hyperrectangle box, final DistributionRegionState state, final BBoxDBInstance... instances) 
			throws Exception {

		adapter.createNewChild(adapter.getZookeeperPathForDistributionRegion(parent), childNumber, box, TEST_GROUP);
		waitUntil(() -> parent.getAllChildrenNumbers().contains(childNumber));

		final DistributionRegion region = parent.getChildNumber(childNumber);
		RedistributionTestHelper.moveRegion(region, instances);
		setState(region, state);
		return region;
	}

	/**
	 * Get a box. Only the lowest region contains the begin of the interval in the first dimension.
	 */
	private static Hyperrectangle getBox(final double begin, final double end) {
		return getBox(new DoubleInterval(begin, end, begin == 0, true));
	}

	/**
	 * Get a box with the given interval in the first dimension
	 */
	private static Hyperrectangle getBox(final DoubleInterval interval) {
		return new Hyperrectangle(Arrays.asList(interval, new DoubleInterval(0, 100)));
	}

	/**
	 * Change the state of the region
	 */
	private void setState(final DistributionRegion region, final DistributionRegionState state) throws Exception {
		adapter.setStateForDistributionRegion(region, state);
		waitUntil(() -> region.getState() == state);
	}

	/**
	 * Check the state that is stored in zookeeper
	 */
	private void checkState(final DistributionRegion region, final DistributionRegionState state) throws Exception {
		Assert.assertEquals(state, adapter.getStateForDistributionRegion(region));
	}

	/**
	 * Store the tuple only in the given region
	 */
	private void insertTuple(final int id, final DistributionRegion region) throws Exception {
		registry.createTableIfNotExist(TABLE.cloneWithDifferntRegionId(region.getRegionId()), 
				new TupleStoreConfiguration()).put(RedistributionTestHelper.buildTuple(id));
	}

	/**
	 * Check that the region contains exactly the given tuples
	 */
	private void checkTuples(final DistributionRegion region, final Integer... ids) throws Exception {
		for(int id = 0; id <= 100; id++) {
			final boolean found = ! registry
					.getTupleStoreManager(TABLE.cloneWithDifferntRegionId(region.getRegionId()))
					.get(Integer.toString(id))
					.isEmpty();

			Assert.assertEquals("Tuple " + id, Arrays.asList(ids).contains(id), found);
		}
	}

	/**
	 * Get the space partitioner
	 */
	private SpacePartitioner getSpacePartitioner() throws Exception {
		return SpacePartitionerCache.getInstance().getSpacePartitionerForGroupName(TEST_GROUP);
	}
}
