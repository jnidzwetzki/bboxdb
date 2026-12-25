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
package org.bboxdb.distribution.partitioner.regionsplit;

import org.bboxdb.distribution.partitioner.DistributionRegionState;
import org.bboxdb.distribution.partitioner.SpacePartitioner;
import org.bboxdb.distribution.partitioner.SpacePartitionerCache;
import org.bboxdb.distribution.region.DistributionRegion;
import org.bboxdb.distribution.region.DistributionRegionCallback;
import org.bboxdb.distribution.region.DistributionRegionEvent;
import org.bboxdb.distribution.region.DistributionRegionHelper;
import org.bboxdb.misc.BBoxDBException;
import org.bboxdb.storage.StorageManagerException;
import org.bboxdb.storage.entity.TupleStoreName;
import org.bboxdb.storage.tuplestore.manager.TupleStoreManager;
import org.bboxdb.storage.tuplestore.manager.TupleStoreManagerRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class RedistributionReadHelper {

	/**
	 * The max time to wait until the merge of a region is known on this node
	 */
	private final static long MAX_WAIT_TIME_MS = 10_000;

	/**
	 * The Logger
	 */
	private final static Logger logger = LoggerFactory.getLogger(RedistributionReadHelper.class);

	/**
	 * Prepare the local table of a region for a merge. Clients with an outdated routing could still 
	 * write only to this region. These writes would be missing in the merged region, so they are 
	 * rejected and the client has to retry them with an updated routing. When the merge 
	 * fails, the table accepts writes again.
	 *
	 * @param registry
	 * @param table
	 * @throws BBoxDBException
	 * @throws StorageManagerException
	 * @throws InterruptedException
	 */
	public static void rejectRegularWrites(final TupleStoreManagerRegistry registry, final TupleStoreName table)
			throws BBoxDBException, StorageManagerException, InterruptedException {

		final SpacePartitioner spacePartitioner = SpacePartitionerCache.getInstance()
				.getSpacePartitionerForGroupName(table.getDistributionGroup());

		final long regionId = table.getRegionId().getAsLong();

		// After this state is seen, the table can not be created by a regular write
		waitForMerge(spacePartitioner, regionId);

		if(! registry.isStorageManagerKnown(table)) {
			return;
		}

		final TupleStoreManager tupleStoreManager = registry.getTupleStoreManager(table);

		final DistributionRegionCallback callback = new DistributionRegionCallback() {

			@Override
			public void regionChanged(final DistributionRegionEvent event, final DistributionRegion region) {
				if(region.getRegionId() != regionId) {
					return;
				}

				if(event == DistributionRegionEvent.REMOVED) {
					spacePartitioner.unregisterCallback(this);
				} else if(region.getState() == DistributionRegionState.ACTIVE) {
					logger.info("Merge of {} has failed, accept writes again", table);
					spacePartitioner.unregisterCallback(this);
					tupleStoreManager.setToReadWrite();
				}
			}
		};

		logger.info("Table {} is merged, reject regular writes", table);
		spacePartitioner.registerCallback(callback);
		tupleStoreManager.setToReadOnly();

		// The merge could be already reverted before the callback was registered
		final DistributionRegion region = getRegion(spacePartitioner, regionId);

		if(region != null) {
			callback.regionChanged(DistributionRegionEvent.CHANGED, region);
		}
	}

	/**
	 * Wait until this node knows that the region is merged
	 *
	 * @param spacePartitioner
	 * @param regionId
	 * @throws BBoxDBException
	 * @throws InterruptedException
	 */
	private static void waitForMerge(final SpacePartitioner spacePartitioner, final long regionId)
			throws BBoxDBException, InterruptedException {

		final long endTime = System.nanoTime() + MAX_WAIT_TIME_MS * 1_000_000;

		while(true) {
			final DistributionRegion region = getRegion(spacePartitioner, regionId);

			if(region != null && region.getState() == DistributionRegionState.MERGING_CHILDREN) {
				return;
			}

			if(System.nanoTime() - endTime > 0) {
				throw new BBoxDBException("Region " + regionId + " is not merged: " + region);
			}

			Thread.sleep(10);
		}
	}

	/**
	 * Get the region for the id
	 */
	private static DistributionRegion getRegion(final SpacePartitioner spacePartitioner, final long regionId)
			throws BBoxDBException, InterruptedException {

		return DistributionRegionHelper.getDistributionRegionForNamePrefix(spacePartitioner.getRootNode(), regionId);
	}
}
