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

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Optional;
import java.util.function.BooleanSupplier;
import java.util.stream.Collectors;

import org.bboxdb.commons.math.DoubleInterval;
import org.bboxdb.distribution.membership.BBoxDBInstance;
import org.bboxdb.distribution.partitioner.DistributionRegionState;
import org.bboxdb.distribution.partitioner.regionsplit.RangeQueryExecutor.RegionReadMode;
import org.bboxdb.distribution.partitioner.regionsplit.tuplesink.TupleRedistributor;
import org.bboxdb.distribution.region.DistributionRegion;
import org.bboxdb.distribution.region.DistributionRegionHelper;
import org.bboxdb.distribution.zookeeper.DistributionRegionAdapter;
import org.bboxdb.distribution.zookeeper.TupleStoreAdapter;
import org.bboxdb.distribution.zookeeper.ZookeeperClientFactory;
import org.bboxdb.distribution.zookeeper.ZookeeperException;
import org.bboxdb.distribution.zookeeper.ZookeeperNotFoundException;
import org.bboxdb.storage.StorageManagerException;
import org.bboxdb.storage.entity.TupleStoreName;
import org.bboxdb.storage.tuplestore.manager.TupleStoreManagerRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Delete the regions that are left over by a failed split or merge. The space of these regions is 
 * also covered by other active regions: by a region above them in a tree or by their 
 * siblings in a dynamic grid.
 */
public class UnusedRegionCleaner {

	/**
	 * The max time to wait until a change is known on this node
	 */
	private final static long MAX_WAIT_TIME_MS = 10_000;

	/**
	 * The states of siblings that could be part of a running split or merge
	 */
	private final static List<DistributionRegionState> STATES_BUSY = Arrays.asList(
			DistributionRegionState.ACTIVE_FULL,
			DistributionRegionState.SPLITTING,
			DistributionRegionState.SPLIT_MERGING,
			DistributionRegionState.MERGING_PARENT,
			DistributionRegionState.MERGING_CHILDREN);

	/**
	 * The storage registry
	 */
	private final TupleStoreManagerRegistry registry;

	/**
	 * The region adapter
	 */
	private final DistributionRegionAdapter regionAdapter;

	/**
	 * The Logger
	 */
	private final static Logger logger = LoggerFactory.getLogger(UnusedRegionCleaner.class);

	public UnusedRegionCleaner(final TupleStoreManagerRegistry registry) {
		this(registry, ZookeeperClientFactory.getZookeeperClient().getDistributionRegionAdapter());
	}

	public UnusedRegionCleaner(final TupleStoreManagerRegistry registry, final DistributionRegionAdapter regionAdapter) {
		this.registry = registry;
		this.regionAdapter = regionAdapter;
	}

	/**
	 * Delete all unused regions, whose data has to be stored on this node
	 * 
	 * @param rootRegion
	 */
	public void deleteUnusedRegions(final DistributionRegion rootRegion) {
		final BBoxDBInstance localInstance = ZookeeperClientFactory.getLocalInstanceName();

		// The region ids are increasing. So, children are processed before their parents 
		final List<DistributionRegion> regions = new ArrayList<>(rootRegion.getThisAndChildRegions());
		regions.sort(Comparator.comparingLong(DistributionRegion::getRegionId).reversed());

		for(final DistributionRegion region : regions) {
			if(Thread.currentThread().isInterrupted()) {
				return;
			}

			if(region.isRootElement() || ! region.isPartOfTree() || ! region.isLeafRegion()) {
				continue;
			}

			try {
				final List<DistributionRegion> usedRegions = getUsedRegions(region);

				// Only one node deletes the region
				if(! usedRegions.isEmpty() && usedRegions.get(0).getSystems().get(0).equals(localInstance)) {
					deleteUnusedRegion(region, usedRegions);
				}
			} catch (InterruptedException e) {
				Thread.currentThread().interrupt();
			} catch (Throwable e) {
				logger.warn("Unable to delete unused region {}, retry later", region.getIdentifier(), e);
			}
		}
	}

	/**
	 * Get the active regions that are used instead of the given region
	 * 
	 * @param region
	 * @return an empty list when the region itself is needed
	 */
	private static List<DistributionRegion> getUsedRegions(final DistributionRegion region) {
		final Optional<DistributionRegion> ancestor = DistributionRegionHelper.getTopmostUnsplitAncestor(region);

		final List<DistributionRegion> usedRegions = ancestor.isPresent() 
				? Arrays.asList(ancestor.get()) : getUsedSiblings(region);

		final boolean allUsable = usedRegions.stream()
				.allMatch(r -> r.getState() == DistributionRegionState.ACTIVE && ! r.getSystems().isEmpty());

		return allUsable ? usedRegions : Collections.emptyList();
	}

	/**
	 * Get the active siblings that cover the space of the region
	 * 
	 * @param region
	 * @return
	 */
	private static List<DistributionRegion> getUsedSiblings(final DistributionRegion region) {

		final List<DistributionRegion> siblings = region.getParent().getDirectChildren()
				.stream()
				.filter(r -> ! r.equals(region))
				.filter(r -> r.getConveringBox().intersects(region.getConveringBox()))
				.collect(Collectors.toList());

		final boolean splitRunning = region.getState() == DistributionRegionState.ACTIVE_FULL 
				|| region.getState() == DistributionRegionState.SPLITTING;

		if(splitRunning || siblings.stream().anyMatch(r -> STATES_BUSY.contains(r.getState()))) {
			return Collections.emptyList();
		}

		final List<DistributionRegion> activeSiblings = siblings
				.stream()
				.filter(r -> r.getState() == DistributionRegionState.ACTIVE)
				.sorted(Comparator.comparingLong(DistributionRegion::getRegionId))
				.collect(Collectors.toList());

		return isCovered(region, activeSiblings) ? activeSiblings : Collections.emptyList();
	}

	/**
	 * Is the space of the region completely covered by the other regions? The siblings of 
	 * a dynamic grid differ only in the first dimension.
	 * 
	 * @param region
	 * @param otherRegions
	 * @return
	 */
	private static boolean isCovered(final DistributionRegion region, final List<DistributionRegion> otherRegions) {

		for(int i = 1; i < region.getConveringBox().getDimension(); i++) {
			final DoubleInterval interval = region.getConveringBox().getIntervalForDimension(i);
			final int dimension = i;

			if(! otherRegions.stream().allMatch(
					r -> r.getConveringBox().getIntervalForDimension(dimension).isCovering(interval))) {
				return false;
			}
		}

		final List<DoubleInterval> intervals = otherRegions.stream()
				.map(r -> r.getConveringBox().getIntervalForDimension(0))
				.sorted(Comparator.comparingDouble(DoubleInterval::getBegin)
						.thenComparing(i -> ! i.isBeginIncluded()))
				.collect(Collectors.toList());

		final DoubleInterval space = region.getConveringBox().getIntervalForDimension(0);

		// The space is covered up to this position
		double position = space.getBegin();
		boolean positionCovered = ! space.isBeginIncluded();

		for(final DoubleInterval interval : intervals) {
			final boolean gap = interval.getBegin() > position 
					|| (interval.getBegin() == position && ! positionCovered && ! interval.isBeginIncluded());

			if(gap) {
				return false;
			}

			if(interval.getEnd() > position) {
				position = interval.getEnd();
				positionCovered = interval.isEndIncluded();
			} else if(interval.getEnd() == position) {
				positionCovered = positionCovered || interval.isEndIncluded();
			}
		}

		return position > space.getEnd() 
				|| (position == space.getEnd() && (positionCovered || ! space.isEndIncluded()));
	}

	/**
	 * Copy the data of the region into the used regions and delete the region
	 * 
	 * @param region
	 * @param usedRegions
	 * @throws Exception
	 */
	private void deleteUnusedRegion(final DistributionRegion region, 
			final List<DistributionRegion> usedRegions) throws Exception {

		final DistributionRegionState state = region.getState();
		final List<DistributionRegion> regionsToLock = new ArrayList<>(usedRegions);

		if(state == DistributionRegionState.ACTIVE) {
			regionsToLock.add(region);
		}

		final List<DistributionRegion> lockedRegions = new ArrayList<>();

		try {
			// The locked regions are still used for reads and writes, but they can not be split or merged
			if(! lockRegions(regionsToLock, lockedRegions)) {
				return;
			}

			if(! lockedRegions.contains(region) && regionAdapter.getStateForDistributionRegion(region) != state) {
				logger.info("The state of region {} has changed, don't delete it", region.getIdentifier());
				return;
			}

			logger.info("Deleting unused region {} in state {}, the used regions are {}", 
					region.getIdentifier(), state, usedRegions);

			if(couldContainMissingData(region, state)) {
				copyData(region, usedRegions);
			}

			regionAdapter.deleteChild(region);
			lockedRegions.remove(region);
			
			// Otherwise, the parent has still children
			waitUntil(() -> ! region.isPartOfTree());
		} catch (ZookeeperNotFoundException e) {
			logger.info("Region {} is already deleted", region.getIdentifier());
		} finally {
			unlockRegions(lockedRegions);
		}
	}

	/**
	 * Could the region contain data that is missing in the used regions?
	 * 
	 * @param region
	 * @param state
	 * @return
	 */
	private static boolean couldContainMissingData(final DistributionRegion region, final DistributionRegionState state) {

		if(region.getSystems().isEmpty()) {
			return false;
		}

		// The data is already merged. The region has received no writes since the merge, a 
		// copy would restore tuples that are deleted in the meantime.
		if(state == DistributionRegionState.MERGING_CHILDREN) {
			final DistributionRegionState parentState = region.getParent().getState();

			return parentState == DistributionRegionState.MERGING_PARENT 
					|| parentState == DistributionRegionState.SPLIT_MERGING;
		}

		return DistributionRegionHelper.STATES_READ.contains(state);
	}

	/**
	 * Copy the data of all tables
	 * 
	 * @param region
	 * @param usedRegions
	 * @throws StorageManagerException
	 * @throws ZookeeperException
	 * @throws ZookeeperNotFoundException
	 */
	private void copyData(final DistributionRegion region, final List<DistributionRegion> usedRegions) 
			throws StorageManagerException, ZookeeperException, ZookeeperNotFoundException {

		final TupleStoreAdapter tupleStoreAdapter = ZookeeperClientFactory.getZookeeperClient().getTupleStoreAdapter();

		for(final String table : tupleStoreAdapter.getAllTables(region.getDistributionGroupName())) {
			final TupleStoreName tableName = new TupleStoreName(table)
					.cloneWithDifferntRegionId(usedRegions.get(0).getRegionId());

			final TupleRedistributor tupleRedistributor = new TupleRedistributor(registry, tableName);

			for(final DistributionRegion usedRegion : usedRegions) {
				tupleRedistributor.registerRegion(usedRegion);
			}

			RegionCopyHelper.copyRegion(registry, tableName, region.getConveringBox(), region, 
					RegionReadMode.UNUSED_REGION, tupleRedistributor);

			// The region is deleted afterwards, ensure that all data is stored
			tupleRedistributor.waitForCompletion();

			logger.info("Final statistics for unused region {} ({}): {}", 
					region.getIdentifier(), table, tupleRedistributor.getStatistics());
		}
	}

	/**
	 * Lock the regions
	 * 
	 * @param regions
	 * @param lockedRegions
	 * @return false if one of the regions is already split, merged or deleted
	 * @throws ZookeeperException
	 * @throws ZookeeperNotFoundException
	 */
	private boolean lockRegions(final List<DistributionRegion> regions, final List<DistributionRegion> lockedRegions) 
			throws ZookeeperException, ZookeeperNotFoundException {

		// All systems use the same order, like in a merge
		final List<DistributionRegion> sortedRegions = new ArrayList<>(regions);
		sortedRegions.sort(Comparator.comparingLong(DistributionRegion::getRegionId));

		for(final DistributionRegion region : sortedRegions) {
			if(! region.isPartOfTree() || ! regionAdapter.setToFull(region)) {
				logger.info("Unable to lock region {} to delete an unused region", region.getIdentifier());
				return false;
			}

			lockedRegions.add(region);
		}

		return true;
	}

	/**
	 * Unlock the regions
	 * 
	 * @param regions
	 */
	private void unlockRegions(final List<DistributionRegion> regions) {
		
		// The regions have to be unlocked, even if the server is stopped
		final boolean interrupted = Thread.interrupted();
		
		try {
			for(final DistributionRegion region : regions) {
				try {
					DistributionRegionAdapter.executeWithRetry(() -> regionAdapter.setStateForDistributionRegion(
							region, DistributionRegionState.ACTIVE));
				} catch (ZookeeperException e) {
					logger.error("Unable to unlock region: {}", region.getIdentifier(), e);
				}
			}
			
			// Otherwise, the regions seem to be locked when the next unused region is processed
			if(! interrupted) {
				waitUntil(() -> regions.stream().allMatch(r -> r.getState() == DistributionRegionState.ACTIVE));
			}
		} catch (InterruptedException e) {
			Thread.currentThread().interrupt();
		} finally {
			if(interrupted) {
				Thread.currentThread().interrupt();
			}
		}
	}

	/**
	 * Wait until a change in zookeeper is known on this node
	 * 
	 * @param condition
	 * @throws InterruptedException
	 */
	private static void waitUntil(final BooleanSupplier condition) throws InterruptedException {
		final long startTime = System.nanoTime();

		while(! condition.getAsBoolean() && System.nanoTime() - startTime < MAX_WAIT_TIME_MS * 1_000_000) {
			Thread.sleep(10);
		}
	}
}
