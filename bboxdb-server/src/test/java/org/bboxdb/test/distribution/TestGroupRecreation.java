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

import java.util.concurrent.CountDownLatch;

import org.bboxdb.distribution.allocator.DummyResourceAllocator;
import org.bboxdb.distribution.partitioner.SpacePartitionerCache;
import org.bboxdb.distribution.region.DistributionRegion;
import org.bboxdb.distribution.zookeeper.ZookeeperClient;
import org.bboxdb.distribution.zookeeper.ZookeeperClientFactory;
import org.bboxdb.storage.entity.DistributionGroupConfiguration;
import org.bboxdb.storage.entity.DistributionGroupConfigurationBuilder;
import org.bboxdb.storage.entity.TupleStoreConfiguration;
import org.bboxdb.storage.entity.TupleStoreName;
import org.bboxdb.storage.tuplestore.manager.TupleStoreManager;
import org.bboxdb.storage.tuplestore.manager.TupleStoreManagerRegistry;
import org.bboxdb.test.BBoxDBTestEnvironment;
import org.bboxdb.test.BBoxDBTestHelper;
import org.junit.Assert;
import org.junit.Test;

public class TestGroupRecreation extends BBoxDBTestEnvironment {

	private static final String TEST_GROUP = "grouprecreation";

	private static final TupleStoreName TABLE = new TupleStoreName(TEST_GROUP + "_table");

	private final ZookeeperClient zookeeperClient = ZookeeperClientFactory.getZookeeperClient();

	/**
	 * The group is deleted and created again before the zookeeper events of the deletion are processed.
	 * Only the data of the old group has to be deleted.
	 */
	@Test(timeout=60000)
	public void testDelayedDeletionEvents() throws Exception {
		final TupleStoreManagerRegistry registry = new TupleStoreManagerRegistry();
		registry.init();

		final CountDownLatch groupIsRecreated = new CountDownLatch(1);

		try {
			final DistributionRegion oldRegion = createGroup();
			final TupleStoreName oldTable = insertTuple(registry, oldRegion, 1);
			BBoxDBTestHelper.processZookeeperEvents(new CountDownLatch(0)).await();

			// Delay the events until the new group contains data
			BBoxDBTestHelper.processZookeeperEvents(groupIsRecreated);
			final DistributionRegion newRegion = createGroup();
			final TupleStoreName newTable = insertTuple(registry, newRegion, 2);

			groupIsRecreated.countDown();
			BBoxDBTestHelper.processZookeeperEvents(new CountDownLatch(0)).await();

			Assert.assertTrue(registry.isStorageManagerKnown(newTable));
			final TupleStoreManager newManager = registry.getTupleStoreManager(newTable);
			Assert.assertEquals(1, newManager.get("2").size());
			Assert.assertEquals(0, newManager.get("1").size());

			Assert.assertNotEquals(oldTable, newTable);
			Assert.assertFalse(registry.isStorageManagerKnown(oldTable));

			// The new regions are used
			Assert.assertEquals(newRegion.getRegionId(), SpacePartitionerCache.getInstance()
					.getSpacePartitionerForGroupName(TEST_GROUP).getRootNode().getRegionId());
		} finally {
			groupIsRecreated.countDown();
			registry.shutdown();
		}
	}

	/**
	 * Delete the group if it exists and create it
	 */
	private DistributionRegion createGroup() throws Exception {
		final DistributionGroupConfiguration configuration = DistributionGroupConfigurationBuilder
				.create(2)
				.withReplicationFactor((short) 0)
				.withPlacementStrategy(DummyResourceAllocator.class.getName(), "")
				.build();

		BBoxDBTestHelper.recreateDistributionGroup(null, TEST_GROUP, configuration, 0);
		zookeeperClient.getTupleStoreAdapter().writeTuplestoreConfiguration(TABLE, new TupleStoreConfiguration());

		return SpacePartitionerCache.getInstance().getSpacePartitionerForGroupName(TEST_GROUP).getRootNode();
	}

	/**
	 * Insert a tuple into the region
	 */
	private TupleStoreName insertTuple(final TupleStoreManagerRegistry registry, final DistributionRegion region, 
			final int tuple) throws Exception {

		final TupleStoreName localTable = TABLE.cloneWithDifferntRegionId(region.getRegionId());
		registry.createTableIfNotExist(localTable, new TupleStoreConfiguration())
			.put(RedistributionTestHelper.buildTuple(tuple));

		return localTable;
	}
}
