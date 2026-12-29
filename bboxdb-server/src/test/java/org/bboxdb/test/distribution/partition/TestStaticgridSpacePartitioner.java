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
import java.util.HashSet;
import java.util.List;
import java.util.stream.Collectors;

import org.bboxdb.commons.math.Hyperrectangle;
import org.bboxdb.distribution.allocator.DummyResourceAllocator;
import org.bboxdb.distribution.allocator.ResourceAllocationException;
import org.bboxdb.distribution.partitioner.DistributionRegionState;
import org.bboxdb.distribution.partitioner.StaticgridSpacePartitioner;
import org.bboxdb.distribution.region.DistributionRegion;
import org.bboxdb.distribution.region.DistributionRegionHelper;
import org.bboxdb.distribution.region.DistributionRegionIdMapper;
import org.bboxdb.distribution.zookeeper.DistributionGroupAdapter;
import org.bboxdb.distribution.zookeeper.ZookeeperClientFactory;
import org.bboxdb.distribution.zookeeper.ZookeeperException;
import org.bboxdb.distribution.zookeeper.ZookeeperNotFoundException;
import org.bboxdb.misc.BBoxDBException;
import org.bboxdb.storage.entity.DistributionGroupConfiguration;
import org.bboxdb.storage.entity.DistributionGroupConfigurationBuilder;
import org.bboxdb.test.BBoxDBTestHelper;
import org.junit.Assert;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

public class TestStaticgridSpacePartitioner extends BBoxDBTestEnvironment {
	
	/**
	 * The name of the test region
	 */
	private static final String TEST_GROUP = "staticgrid1";
	
	/**
	 * The distribution group adapter
	 */
	private static DistributionGroupAdapter distributionGroupZookeeperAdapter;
	
	@BeforeClass
	public static void beforeClass() throws ZookeeperException {
		distributionGroupZookeeperAdapter 
			= ZookeeperClientFactory.getZookeeperClient().getDistributionGroupAdapter();
	}
	
	@Before
	public void before() throws ZookeeperException, BBoxDBException, ResourceAllocationException, InterruptedException {
		
		final String config = "[[0.0,5.0]:[0.0,6.0]];0.5;0.5"; 
		
		final DistributionGroupConfiguration configuration = DistributionGroupConfigurationBuilder
				.create(2)
				.withReplicationFactor((short) 1)
				.withSpacePartitioner("org.bboxdb.distribution.partitioner.StaticgridSpacePartitioner", config)
				.withPlacementStrategy(DummyResourceAllocator.class.getName(), "")
				.build();

		BBoxDBTestHelper.recreateDistributionGroup(distributionGroupZookeeperAdapter, TEST_GROUP, configuration, 2);
	}

	@Test(timeout=60000)
	public void testRootElement() throws ZookeeperException, ZookeeperNotFoundException, BBoxDBException {
		final StaticgridSpacePartitioner spacePartitioner = getSpacePartitioner();
		
		final DistributionRegion rootElement = spacePartitioner.getRootNode();
		Assert.assertEquals(rootElement.getState(), DistributionRegionState.SPLIT);
		
		final Hyperrectangle box = rootElement.getConveringBox();
		Assert.assertEquals(new Hyperrectangle(0.0, 5.0, 0.0, 6.0), box);
	}
	
	@Test(timeout=60000)
	public void createGridCells() throws ZookeeperException, ZookeeperNotFoundException, BBoxDBException {
		final StaticgridSpacePartitioner spacePartitioner = getSpacePartitioner();
		final DistributionRegion rootElement = spacePartitioner.getRootNode();

		final long regions = rootElement
				.getThisAndChildRegions()
				.stream()
				.map(r -> r.getState())
				.filter(DistributionRegionHelper.PREDICATE_REGIONS_FOR_WRITE)
				.count();
				
		Assert.assertEquals(120, regions);
	}

	/**
	 * Each point has to be stored in exactly one region, also on the borders of the cells
	 */
	@Test(timeout=60000)
	public void testGridCoversSpace() throws ZookeeperException, ZookeeperNotFoundException, BBoxDBException {
		final List<Hyperrectangle> cells = getSpacePartitioner().getRootNode()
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
	 * Get the space partitioner
	 * @return
	 * @throws ZookeeperException
	 * @throws ZookeeperNotFoundException
	 */
	private StaticgridSpacePartitioner getSpacePartitioner() throws ZookeeperException, ZookeeperNotFoundException {
		final StaticgridSpacePartitioner spacepartitionier = (StaticgridSpacePartitioner) 
				distributionGroupZookeeperAdapter.getSpaceparitioner(TEST_GROUP, 
						new HashSet<>(), new DistributionRegionIdMapper(TEST_GROUP));
				
		return spacepartitionier;
	}
	
}
