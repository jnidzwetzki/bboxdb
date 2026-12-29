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
package org.bboxdb.test.storage;

import org.bboxdb.commons.math.Hyperrectangle;
import org.bboxdb.distribution.partitioner.SpacePartitioner;
import org.bboxdb.distribution.partitioner.SpacePartitionerCache;
import org.bboxdb.distribution.region.DistributionRegion;
import org.bboxdb.distribution.region.DistributionRegionCallback;
import org.bboxdb.distribution.region.DistributionRegionEvent;
import org.bboxdb.storage.entity.TupleStoreName;
import org.bboxdb.storage.tuplestore.manager.TupleStoreManagerRegistry;
import org.bboxdb.storage.tuplestore.manager.TupleStoreZookeeperObserver;
import org.bboxdb.test.BBoxDBTestEnvironment;
import org.junit.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

public class TestTupleStoreZookeeperObserver extends BBoxDBTestEnvironment {

	/**
	 * The name of the test group
	 */
	private static final String GROUP = "observergroup";

	/**
	 * Each change of a region is processed only once, regardless of the number of local 
	 * regions. Otherwise, a server with many regions processes the changes too late.
	 */
	@Test(timeout=60000)
	public void testOneCallbackPerGroup() throws Exception {
		final TupleStoreManagerRegistry registry = Mockito.mock(TupleStoreManagerRegistry.class);
		final SpacePartitioner spacePartitioner = Mockito.mock(SpacePartitioner.class);
		final SpacePartitionerCache cache = Mockito.mock(SpacePartitionerCache.class);
		Mockito.when(cache.getSpacePartitionerForGroupName(GROUP)).thenReturn(spacePartitioner);

		final TupleStoreZookeeperObserver observer = new TupleStoreZookeeperObserver(registry);

		try(final MockedStatic<SpacePartitionerCache> cacheMock = Mockito.mockStatic(SpacePartitionerCache.class)) {
			cacheMock.when(SpacePartitionerCache::getInstance).thenReturn(cache);

			for(int regionId = 1; regionId <= 10; regionId++) {
				observer.registerTable(new TupleStoreName(GROUP + "_table1_" + regionId));
				observer.registerTable(new TupleStoreName(GROUP + "_table2_" + regionId));
			}
		}

		final ArgumentCaptor<DistributionRegionCallback> callback 
			= ArgumentCaptor.forClass(DistributionRegionCallback.class);
		Mockito.verify(spacePartitioner, Mockito.times(1)).registerCallback(callback.capture());

		// Only the data of the removed region is deleted
		callback.getValue().regionChanged(DistributionRegionEvent.REMOVED, buildRegion(3));
		callback.getValue().regionChanged(DistributionRegionEvent.REMOVED, buildRegion(20));

		Mockito.verify(registry, Mockito.times(1)).deleteDataOfDistributionRegion(GROUP, 3);
		Mockito.verify(registry, Mockito.times(1)).deleteDataOfDistributionRegion(
				Mockito.anyString(), Mockito.anyLong());
	}

	/**
	 * Build a region with the given id
	 */
	private DistributionRegion buildRegion(final long regionId) {
		return new DistributionRegion(GROUP, DistributionRegion.ROOT_NODE_ROOT_POINTER, 
				Hyperrectangle.createFullCoveringDimensionBoundingBox(2), regionId);
	}
}
