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
package org.bboxdb.test.distribution.partition;

import org.bboxdb.test.BBoxDBTestEnvironment;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.stream.Collectors;

import org.bboxdb.commons.math.DoubleInterval;
import org.bboxdb.commons.math.Hyperrectangle;
import org.bboxdb.distribution.allocator.DummyResourceAllocator;
import org.bboxdb.distribution.allocator.ResourceAllocationException;
import org.bboxdb.distribution.partitioner.DistributionRegionState;
import org.bboxdb.distribution.partitioner.DynamicgridSpacePartitioner;
import org.bboxdb.distribution.region.DistributionRegion;
import org.bboxdb.distribution.region.DistributionRegionEvent;
import org.bboxdb.distribution.region.DistributionRegionHelper;
import org.bboxdb.distribution.region.DistributionRegionIdMapper;
import org.bboxdb.distribution.zookeeper.DistributionGroupAdapter;
import org.bboxdb.distribution.zookeeper.DistributionRegionAdapter;
import org.bboxdb.distribution.zookeeper.ZookeeperClient;
import org.bboxdb.distribution.zookeeper.ZookeeperClientFactory;
import org.bboxdb.distribution.zookeeper.ZookeeperException;
import org.bboxdb.distribution.zookeeper.ZookeeperNodeNames;
import org.bboxdb.distribution.zookeeper.ZookeeperNotFoundException;
import org.bboxdb.misc.BBoxDBException;
import org.bboxdb.storage.entity.DistributionGroupConfiguration;
import org.bboxdb.storage.entity.DistributionGroupConfigurationBuilder;
import org.bboxdb.storage.util.EnvironmentHelper;
import org.bboxdb.test.BBoxDBTestHelper;
import org.junit.Assert;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

public class TestDynamicgridSpacePartitioner extends BBoxDBTestEnvironment {

	/**
	 * The name of the test region
	 */
	private static final String TEST_GROUP = "abc";

	/**
	 * The distribution group adapter
	 */
	private static DistributionGroupAdapter distributionGroupZookeeperAdapter;

	@BeforeClass
	public static void beforeClass() throws ZookeeperException {
		EnvironmentHelper.resetTestEnvironment();

		distributionGroupZookeeperAdapter
			= ZookeeperClientFactory.getZookeeperClient().getDistributionGroupAdapter();
	}

	@Before
	public void before() throws ZookeeperException, BBoxDBException, ResourceAllocationException, InterruptedException {

		final String config = "[[0.0,5.0]:[0.0,6.0]];0.5";

		final DistributionGroupConfiguration configuration = DistributionGroupConfigurationBuilder
				.create(2)
				.withReplicationFactor((short) 1)
				.withSpacePartitioner(DynamicgridSpacePartitioner.class.getName(), config)
				.withPlacementStrategy(DummyResourceAllocator.class.getName(), "")
				.build();

		BBoxDBTestHelper.recreateDistributionGroup(distributionGroupZookeeperAdapter, TEST_GROUP, configuration, 2);
	}

	@Test(timeout=60000)
	public void testRootElement() throws ZookeeperException, ZookeeperNotFoundException, BBoxDBException {
		final DynamicgridSpacePartitioner spacePartitioner = getSpacePartitioner();

		final DistributionRegion rootElement = spacePartitioner.getRootNode();
		Assert.assertEquals(rootElement.getState(), DistributionRegionState.SPLIT);

		final Hyperrectangle box = rootElement.getConveringBox();
		Assert.assertEquals(new Hyperrectangle(0.0, 5.0, 0.0, 6.0), box);
	}

	@Test(timeout=60000)
	public void createGridCells() throws ZookeeperException, ZookeeperNotFoundException, BBoxDBException {
		final DynamicgridSpacePartitioner spacePartitioner = getSpacePartitioner();
		final DistributionRegion rootElement = spacePartitioner.getRootNode();

		final long regions = rootElement
				.getThisAndChildRegions()
				.stream()
				.map(r -> r.getState())
				.filter(DistributionRegionHelper.PREDICATE_REGIONS_FOR_WRITE)
				.count();

		Assert.assertEquals(12, regions);
	}

	/**
	 * Each point has to be stored in exactly one region, also on the borders of the cells
	 */
	@Test(timeout=60000)
	public void testGridCoversSpace() throws ZookeeperException, ZookeeperNotFoundException, BBoxDBException {
		checkGridCoversSpace(getSpacePartitioner().getRootNode());
	}

	/**
	 * Check that each point is stored in exactly one region
	 */
	private void checkGridCoversSpace(final DistributionRegion rootNode) {
		final List<Hyperrectangle> cells = rootNode
				.getThisAndChildRegions()
				.stream()
				.filter(r -> DistributionRegionHelper.PREDICATE_REGIONS_FOR_WRITE.test(r.getState()))
				.map(r -> r.getConveringBox())
				.collect(Collectors.toList());

		for(double x = 0; x <= 5; x += 0.25) {
			for(double y = 0; y <= 6; y += 0.25) {
				final Hyperrectangle point = new Hyperrectangle(x, x, y, y);
				final long regions = cells.stream().filter(c -> c.intersects(point)).count();
				Assert.assertEquals("Regions of " + point, 1, regions);
			}
		}
	}

	/**
	 * Get the merge candidates
	 * @throws ZookeeperNotFoundException
	 * @throws ZookeeperException
	 * @throws BBoxDBException
	 */
	@Test(timeout=60000)
	public void testGetMergeCandidates() throws ZookeeperException,
		ZookeeperNotFoundException, BBoxDBException {

		final DynamicgridSpacePartitioner spacePartitioner = getSpacePartitioner();
		final DistributionRegion rootElement = spacePartitioner.getRootNode();

		// The rows of the grid can not be merged
		final DistributionRegion regionToMerge1 = rootElement.getChildNumber(0);
		final List<List<DistributionRegion>> candidates1 = spacePartitioner.getMergeCandidates(regionToMerge1);
		Assert.assertEquals(0, candidates1.size());

		// Unmergeable child region
		final DistributionRegion regionToMerge2 = rootElement.getChildNumber(0).getChildNumber(0);
		final List<List<DistributionRegion>> candidates2 = spacePartitioner.getMergeCandidates(regionToMerge2);
		Assert.assertEquals(0, candidates2.size());

		// Split root element
		final DistributionRegion regionToMerge3 = rootElement;
		final List<List<DistributionRegion>> candidates3 = spacePartitioner.getMergeCandidates(regionToMerge3);
		Assert.assertEquals(0, candidates3.size());
	}

	/**
	 * When the callbacks are notified about a removed region, the region must not be part of the tree
	 */
	@Test(timeout=60_000)
	public void testRemovedRegionIsNotPartOfTree() throws Exception {
		final DynamicgridSpacePartitioner spacePartitioner = getSpacePartitioner();
		final DistributionRegion region = spacePartitioner.getRootNode().getChildNumber(0).getChildNumber(0);
		final CompletableFuture<Boolean> partOfTree = new CompletableFuture<>();

		spacePartitioner.registerCallback((e, r) -> {
			if(e == DistributionRegionEvent.REMOVED && r.equals(region)) {
				partOfTree.complete(r.isPartOfTree());
			}
		});

		ZookeeperClientFactory.getZookeeperClient().getDistributionRegionAdapter().deleteChild(region);
		Assert.assertFalse(partOfTree.get());
	}

	/**
	 * The new regions of a split can be merged with their neighbors, but not before the split is done
	 */
	@Test(timeout=60_000)
	public void testMergeCandidatesOfSplitRegion() throws Exception {
		final DynamicgridSpacePartitioner spacePartitioner = getSpacePartitioner();
		final DistributionRegion regionToSplit = getActiveRegion(spacePartitioner);
		final List<DistributionRegion> regions = spacePartitioner.splitNode(regionToSplit, 2);
		
		for(final DistributionRegion region : regions) {
			Assert.assertEquals(Arrays.asList(), spacePartitioner.getMergeCandidates(region));
		}
		
		spacePartitioner.splitComplete(regionToSplit, regions);
		waitUntilRemoved(regionToSplit);
		
		final DistributionRegion left = regions.get(0);
		final DistributionRegion right = regions.get(1);
		Assert.assertEquals(Arrays.asList(Arrays.asList(left, right)), spacePartitioner.getMergeCandidates(left));
		Assert.assertEquals(Arrays.asList(Arrays.asList(right, left)), spacePartitioner.getMergeCandidates(right));
	}

	/**
	 * The merged region has to be stored on the systems of the first region and it must not 
	 * overlap with the other cells of the grid
	 */
	@Test(timeout=60_000)
	public void testMergedRegion() throws Exception {
		final DynamicgridSpacePartitioner spacePartitioner = getSpacePartitioner();
		final List<DistributionRegion> regions = splitRegion(spacePartitioner);
		final Hyperrectangle oldBox = new Hyperrectangle(Arrays.asList(
				new DoubleInterval(0, 5, true, true), new DoubleInterval(0, 0.5, true, false)));
		
		final DistributionRegion right = regions.get(1);
		final DistributionRegion destination = spacePartitioner.getDestinationForMerge(
				Arrays.asList(right, regions.get(0)));
		
		Assert.assertEquals(oldBox, destination.getConveringBox());
		Assert.assertEquals(new HashSet<>(right.getSystems()), new HashSet<>(destination.getSystems()));
		
		// The empty region is not used until the merge is started
		checkGridCoversSpace(spacePartitioner.getRootNode());
		
		Assert.assertTrue(ZookeeperClientFactory.getZookeeperClient()
				.getDistributionRegionAdapter().setToSplitMerging(destination));
		
		spacePartitioner.prepareMerge(regions, destination);
		spacePartitioner.mergeComplete(regions, destination);
		
		for(final DistributionRegion region : regions) {
			waitUntilRemoved(region);
		}
		
		spacePartitioner.waitUntilNodeStateIs(destination, DistributionRegionState.ACTIVE);
		checkGridCoversSpace(spacePartitioner.getRootNode());
	}
	
	/**
	 * One of the regions is already used by another system. So the merge can not be started, nothing 
	 * must be changed.
	 */
	@Test(timeout=60_000)
	public void testMergeOfUsedRegion() throws Exception {
		final DynamicgridSpacePartitioner spacePartitioner = getSpacePartitioner();
		final List<DistributionRegion> regions = splitRegion(spacePartitioner);
		final DistributionRegionAdapter adapter = ZookeeperClientFactory.getZookeeperClient().getDistributionRegionAdapter();
		
		for(final DistributionRegion usedRegion : regions) {
			Assert.assertTrue(adapter.setToFull(usedRegion));
			final Set<String> oldNodes = getChildNodes(usedRegion.getParent());
			
			Assert.assertNull(spacePartitioner.getDestinationForMerge(regions));
			
			Assert.assertEquals(oldNodes, getChildNodes(usedRegion.getParent()));
			
			for(final DistributionRegion region : regions) {
				final DistributionRegionState expectedState = (region == usedRegion) 
						? DistributionRegionState.ACTIVE_FULL : DistributionRegionState.ACTIVE;
				Assert.assertEquals(expectedState, adapter.getStateForDistributionRegion(region));
			}
			
			adapter.setStateForDistributionRegion(usedRegion, DistributionRegionState.ACTIVE);
		}
	}
	
	/**
	 * The merged region can not be created, because another system uses the same child number. The 
	 * node of the other system must not be deleted.
	 */
	@Test(timeout=60_000)
	public void testFailedCreationOfMergedRegion() throws Exception {
		final DynamicgridSpacePartitioner spacePartitioner = getSpacePartitioner();
		final List<DistributionRegion> regions = splitRegion(spacePartitioner);
		final DistributionRegion parent = regions.get(0).getParent();
		final ZookeeperClient zookeeperClient = ZookeeperClientFactory.getZookeeperClient();
		final DistributionRegionAdapter adapter = zookeeperClient.getDistributionRegionAdapter();
		
		zookeeperClient.createPersistentNode(adapter.getZookeeperPathForDistributionRegion(parent) + "/" 
				+ ZookeeperNodeNames.NAME_CHILDREN + (parent.getHighestChildNumber() + 1), new byte[0]);
		
		final Set<String> oldNodes = getChildNodes(parent);
		
		try {
			spacePartitioner.getDestinationForMerge(regions);
			Assert.fail("The merge has to fail");
		} catch (BBoxDBException e) {
			// Expected, the node already exists
		}
		
		Assert.assertEquals(oldNodes, getChildNodes(parent));
		
		for(final DistributionRegion region : regions) {
			Assert.assertEquals(DistributionRegionState.ACTIVE, adapter.getStateForDistributionRegion(region));
		}
	}
	
	/**
	 * Get a region that can be split
	 */
	private DistributionRegion getActiveRegion(final DynamicgridSpacePartitioner spacePartitioner) throws Exception {
		final DistributionRegion region = spacePartitioner.getRootNode().getChildNumber(0).getChildNumber(0);
		spacePartitioner.waitUntilNodeStateIs(region, DistributionRegionState.ACTIVE);
		return region;
	}
	
	/**
	 * Split a region into two regions
	 */
	private List<DistributionRegion> splitRegion(final DynamicgridSpacePartitioner spacePartitioner) throws Exception {
		final DistributionRegion regionToSplit = getActiveRegion(spacePartitioner);
		final List<DistributionRegion> regions = spacePartitioner.splitNode(regionToSplit, 2);
		spacePartitioner.splitComplete(regionToSplit, regions);
		waitUntilRemoved(regionToSplit);
		return regions;
	}
	
	/**
	 * Wait until the region is removed from the local tree
	 */
	private static void waitUntilRemoved(final DistributionRegion region) throws InterruptedException {
		while(region.isPartOfTree()) {
			Thread.sleep(10);
		}
	}
	
	/**
	 * Get the nodes of the children from zookeeper
	 */
	private static Set<String> getChildNodes(final DistributionRegion region) throws Exception {
		final ZookeeperClient zookeeperClient = ZookeeperClientFactory.getZookeeperClient();
		final String path = zookeeperClient.getDistributionRegionAdapter().getZookeeperPathForDistributionRegion(region);
		return zookeeperClient.getChildren(path).stream()
				.filter(n -> n.startsWith(ZookeeperNodeNames.NAME_CHILDREN))
				.collect(Collectors.toSet());
	}

	/**
	 * Is the region splitable
	 * @throws ZookeeperNotFoundException
	 * @throws ZookeeperException
	 * @throws BBoxDBException
	 */
	@Test(timeout=60000)
	public void testIsSplitable() throws ZookeeperException, ZookeeperNotFoundException, BBoxDBException {

		final DynamicgridSpacePartitioner spacePartitioner = getSpacePartitioner();
		final DistributionRegion rootElement = spacePartitioner.getRootNode();

		final DistributionRegion regionToSplit = rootElement.getChildNumber(0).getChildNumber(0);

		Assert.assertTrue(spacePartitioner.isSplitable(regionToSplit));
	}

	/**
	 * There are not enough instances for the new regions, so the split fails. The already 
	 * created regions have to be deleted.
	 */
	@Test(timeout=60_000)
	public void testFailedSplitDeletesNewRegions() throws Exception {
		final DistributionGroupConfiguration configuration = DistributionGroupConfigurationBuilder
				.create(2)
				.withReplicationFactor((short) 2)
				.withSpacePartitioner(DynamicgridSpacePartitioner.class.getName(), "[[0.0,5.0]:[0.0,6.0]];0.5")
				.withPlacementStrategy(DummyResourceAllocator.class.getName(), "")
				.build();

		BBoxDBTestHelper.recreateDistributionGroup(distributionGroupZookeeperAdapter, TEST_GROUP, configuration, 2);

		final DynamicgridSpacePartitioner spacePartitioner = getSpacePartitioner();
		final DistributionRegion parent = spacePartitioner.getRootNode().getChildNumber(0);
		final DistributionRegion regionToSplit = parent.getChildNumber(0);
		spacePartitioner.waitUntilNodeStateIs(regionToSplit, DistributionRegionState.ACTIVE);

		final ZookeeperClient zookeeperClient = ZookeeperClientFactory.getZookeeperClient();
		final String parentPath = zookeeperClient.getDistributionRegionAdapter()
				.getZookeeperPathForDistributionRegion(parent);
		final Set<String> oldNodes = new HashSet<>(zookeeperClient.getChildren(parentPath));

		try {
			spacePartitioner.splitRegion(regionToSplit, Arrays.asList(new Hyperrectangle(1d, 2d, 1d, 2d)));
			Assert.fail("The split has to fail");
		} catch (BBoxDBException e) {
			// Expected, both instances are used by the source region
		}

		Assert.assertEquals(oldNodes, new HashSet<>(zookeeperClient.getChildren(parentPath)));
	}

	/**
	 * Split the given region
	 * @throws BBoxDBException
	 * @throws ZookeeperNotFoundException
	 * @throws ZookeeperException
	 * @throws InterruptedException
	 */
	@Test(timeout=60_000)
	public void testSplitAndMergeRegion() throws BBoxDBException, ZookeeperException, ZookeeperNotFoundException, InterruptedException {
		final DynamicgridSpacePartitioner spacePartitioner = getSpacePartitioner();
		final DistributionRegion rootElement = spacePartitioner.getRootNode();
		
		// Wait until is read complete
		spacePartitioner.waitUntilNodeStateIs(rootElement, DistributionRegionState.SPLIT);
		spacePartitioner.waitUntilNodeStateIs(rootElement.getChildNumber(0), DistributionRegionState.SPLIT);
		spacePartitioner.waitUntilNodeStateIs(rootElement.getChildNumber(0).getChildNumber(0), DistributionRegionState.ACTIVE);

		final DistributionRegion regionToSplit = rootElement.getChildNumber(0).getChildNumber(0);

		final int oldChildren = regionToSplit.getParent().getThisAndChildRegions().size();

		final List<Hyperrectangle> samples = Arrays.asList(new Hyperrectangle(1d, 2d, 1d, 2d));
		final List<DistributionRegion> newRegions = spacePartitioner.splitRegion(regionToSplit, samples);
		Assert.assertEquals(2, newRegions.size());

		// During the split, new tuples are stored in the new regions
		spacePartitioner.waitUntilNodeStateIs(regionToSplit, DistributionRegionState.SPLITTING);
		for(final DistributionRegion region : newRegions) {
			Assert.assertEquals(DistributionRegionState.ACTIVE, region.getState());
		}

		final List<DistributionRegion> regions1 = regionToSplit.getParent().getThisAndChildRegions();
		System.out.println("---> testSplitAndMergeRegion:Test-Debug (1): " + regions1);
		final int newChilden1 = regions1.size();
		Assert.assertEquals(oldChildren + 2, newChilden1);

		// Delete old region
		spacePartitioner.splitComplete(regionToSplit, newRegions);
		spacePartitioner.waitUntilNodeIsRemoved(regionToSplit);

		for(final DistributionRegion region : newRegions) {
			spacePartitioner.waitUntilNodeStateIs(region, DistributionRegionState.ACTIVE);
		}

		final List<DistributionRegion> regions2 = regionToSplit.getParent().getThisAndChildRegions();
		System.out.println("---> testSplitAndMergeRegion:Test-Debug (2): " + regions2);
		final int newChilden2 = regions2.size();
		System.out.println("--> oldChildren: " + oldChildren + " / " + newChilden2);
		Assert.assertEquals(oldChildren + 1, newChilden2);

		// Merge failed
		final DistributionRegion mergeRegion1 = spacePartitioner.getDestinationForMerge(newRegions);
		Assert.assertNotNull(mergeRegion1);
		spacePartitioner.mergeFailed(newRegions, mergeRegion1);
		spacePartitioner.waitUntilNodeIsRemoved(mergeRegion1);

		// Merge successfully
		System.out.println("---> testSplitAndMergeRegion:Test-Debug: Waiting for get");
		final DistributionRegion mergeRegion2 = spacePartitioner.getDestinationForMerge(newRegions);
		Assert.assertNotNull(mergeRegion2);
		spacePartitioner.mergeComplete(newRegions, mergeRegion2);
		
		System.out.println("---> testSplitAndMergeRegion: Test done");
	}

	/**
	 * Get the space partitioner
	 * @return
	 * @throws ZookeeperException
	 * @throws ZookeeperNotFoundException
	 */
	private DynamicgridSpacePartitioner getSpacePartitioner() throws ZookeeperException, ZookeeperNotFoundException {
		final DynamicgridSpacePartitioner spacepartitionier = (DynamicgridSpacePartitioner)
				distributionGroupZookeeperAdapter.getSpaceparitioner(TEST_GROUP,
						new HashSet<>(), new DistributionRegionIdMapper(TEST_GROUP));

		return spacepartitionier;
	}
}
