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
package org.bboxdb.distribution.partitioner;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Comparator;
import java.util.List;
import java.util.function.Predicate;

import org.bboxdb.commons.InputParseException;
import org.bboxdb.commons.MathUtil;
import org.bboxdb.commons.math.DoubleInterval;
import org.bboxdb.commons.math.Hyperrectangle;
import org.bboxdb.distribution.allocator.ResourceAllocationException;
import org.bboxdb.distribution.membership.BBoxDBInstance;
import org.bboxdb.distribution.partitioner.regionsplit.SamplingBasedSplitStrategy;
import org.bboxdb.distribution.partitioner.regionsplit.SplitpointStrategy;
import org.bboxdb.distribution.region.DistributionRegion;
import org.bboxdb.distribution.region.DistributionRegionSyncerHelper;
import org.bboxdb.distribution.zookeeper.ZookeeperException;
import org.bboxdb.distribution.zookeeper.ZookeeperNotFoundException;
import org.bboxdb.misc.BBoxDBException;
import org.bboxdb.storage.entity.DistributionGroupConfiguration;

public class DynamicgridSpacePartitioner extends AbstractGridSpacePartitioner {

	@Override
	public boolean isSplitable(final DistributionRegion distributionRegion) {
		return distributionRegion.getState() == DistributionRegionState.ACTIVE;
	}

	@Override
	public List<DistributionRegion> splitRegion(final DistributionRegion regionToSplit, 
			final Collection<Hyperrectangle> samples) throws BBoxDBException {
		
		try {
			final SplitpointStrategy splitpointStrategy = new SamplingBasedSplitStrategy(samples);
			
			final Hyperrectangle regionBox = regionToSplit.getConveringBox();
			final double splitPosition = splitpointStrategy.getSplitPoint(0, regionBox);
			
			return splitNode(regionToSplit, splitPosition);			
		} catch (Exception e) {
			throw new BBoxDBException(e);
		} 	
	}
	
	/**
	 * Split the node at the given split point
	 * @param regionToSplit
	 * @param splitPosition
	 * @return 
	 * @throws BBoxDBException
	 * @throws ResourceAllocationException 
	 */
	public List<DistributionRegion> splitNode(final DistributionRegion regionToSplit, final double splitPosition)
			throws BBoxDBException, ResourceAllocationException {
		
		final List<String> createdRegions = new ArrayList<>();
		boolean regionsReady = false;
		
		try {
			logger.debug("Write split at pos {} into zookeeper", splitPosition);
			final DistributionRegion parent = regionToSplit.getParent();
			
			final String sourcePath 
				= distributionRegionZookeeperAdapter.getZookeeperPathForDistributionRegion(regionToSplit);

			final String parentPath 
				= distributionRegionZookeeperAdapter.getZookeeperPathForDistributionRegion(parent);
			
			// Calculate the covering bounding boxes
			final Hyperrectangle parentBox = regionToSplit.getConveringBox();
			final Hyperrectangle leftBoundingBox = parentBox.splitAndGetLeft(splitPosition, 0, true);
			final Hyperrectangle rightBoundingBox = parentBox.splitAndGetRight(splitPosition, 0, false);
			
			final String fullname = distributionGroupName;
			
			// When another system uses the same child ids, the creation of the regions fails
			final long childNumber = parent.getHighestChildNumber();
			
			final String child1Path = distributionRegionZookeeperAdapter.createNewChild(parentPath, 
					childNumber + 1, leftBoundingBox, fullname);
			createdRegions.add(child1Path);
			
			final String child2Path = distributionRegionZookeeperAdapter.createNewChild(parentPath, 
					childNumber + 2, rightBoundingBox, fullname);
			createdRegions.add(child2Path);

			final DistributionRegion region1 = waitForNewRegion(parent, child1Path);
			final DistributionRegion region2 = waitForNewRegion(parent, child2Path);

			// The first child is stored on the same systems as the parent
			SpacePartitionerHelper.copySystemsToRegion(regionToSplit.getSystems(), 
					child1Path, zookeeperClient);

			final List<BBoxDBInstance> blacklistSystems = regionToSplit.getSystems();
			
			SpacePartitionerHelper.allocateSystemsToRegion(child2Path, fullname, 
					blacklistSystems, zookeeperClient);

			// The new regions have to accept writes, before the writes are redirected
			distributionRegionZookeeperAdapter.setStateForDistributionGroup(child1Path, DistributionRegionState.ACTIVE);
			distributionRegionZookeeperAdapter.setStateForDistributionGroup(child2Path, DistributionRegionState.ACTIVE);
			waitUntilNodeStateIs(region1, DistributionRegionState.ACTIVE);
			waitUntilNodeStateIs(region2, DistributionRegionState.ACTIVE);

			distributionRegionZookeeperAdapter.setStateForDistributionGroup(sourcePath, DistributionRegionState.SPLITTING);
			regionsReady = true;

			return Arrays.asList(region1, region2);
		} catch (ZookeeperException | ZookeeperNotFoundException e) {
			throw new BBoxDBException(e);
		} catch (InterruptedException e) {
			Thread.currentThread().interrupt();
			throw new BBoxDBException(e);
		} finally {
			if(! regionsReady) {
				deleteCreatedRegions(createdRegions);
			}
		}
	}
	
	/**
	 * Delete the already created regions of a failed split or merge. The caller does not know them.
	 * @param createdRegions
	 */
	private void deleteCreatedRegions(final List<String> createdRegions) {
		for(final String regionPath : createdRegions) {
			try {
				logger.info("Deleting region after failed split or merge: {}", regionPath);
				final String parentPath = regionPath.substring(0, regionPath.lastIndexOf('/'));
				distributionRegionZookeeperAdapter.deleteChild(parentPath, regionPath);
			} catch (ZookeeperException e) {
				logger.error("Unable to delete region: " + regionPath, e);
			}
		}
	}

	@Override
	public void splitComplete(final DistributionRegion sourceRegion, 
			final List<DistributionRegion> destination) throws BBoxDBException {
		
		try {
			logger.info("Split done deleting: {}", sourceRegion.getIdentifier());
			
			// The new regions are already active, from now on they could be split or merged
			distributionRegionZookeeperAdapter.deleteChild(sourceRegion);
		} catch (Exception e) {
			throw new BBoxDBException(e);
		} 
	}
	
	/**
	 * The merged region is a new region next to the source regions. The source regions are locked, 
	 * so they can not be split or merged by another system in the meantime.
	 */
	@Override
	public DistributionRegion getDestinationForMerge(final List<DistributionRegion> source) 
			throws BBoxDBException {
		
		assert(source.size() == 2) : "We can only merge 2 regions";
		
		if(! lockRegionsForMerge(source)) {
			return null;
		}
		
		final List<String> createdRegions = new ArrayList<>();
		boolean regionReady = false;

		try {
			final DistributionRegion parent = source.get(0).getParent();
			final String parentPath = distributionRegionZookeeperAdapter.getZookeeperPathForDistributionRegion(parent);
			
			final String childPath = distributionRegionZookeeperAdapter.createNewChild(parentPath, 
					parent.getHighestChildNumber() + 1, getMergedBox(source), distributionGroupName);
			createdRegions.add(childPath);
			
			// The merge is executed by a system of the first region, the merged data has to be stored there
			SpacePartitionerHelper.copySystemsToRegion(source.get(0).getSystems(), childPath, zookeeperClient);
			
			// Like in a tree, the merge starts with a destination that is not used for reads and writes
			distributionRegionZookeeperAdapter.setStateForDistributionGroup(childPath, DistributionRegionState.SPLIT);
	
			final DistributionRegion destination = waitForNewRegion(parent, childPath);
			waitUntilNodeStateIs(destination, DistributionRegionState.SPLIT);
			regionReady = true;
			
			return destination;
		} catch (InterruptedException e) {
			Thread.currentThread().interrupt();
			throw new BBoxDBException(e);
		} catch (ZookeeperException e) {
			throw new BBoxDBException(e);
		} finally {
			if(! regionReady) {
				unlockRegions(source);
				deleteCreatedRegions(createdRegions);
			}
		}
	}

	/**
	 * Lock the regions for the merge. The regions are still used for reads and writes.
	 * @param regions
	 * @return false if one of the regions is already split, merged or deleted
	 * @throws BBoxDBException
	 */
	private boolean lockRegionsForMerge(final List<DistributionRegion> regions) throws BBoxDBException {
		
		// All systems use the same order. So, one of them gets all locks
		final List<DistributionRegion> sortedRegions = new ArrayList<>(regions);
		sortedRegions.sort(Comparator.comparingLong(DistributionRegion::getRegionId));
		
		final List<DistributionRegion> lockedRegions = new ArrayList<>();
		boolean allLocked = false;
		
		try {
			for(final DistributionRegion region : sortedRegions) {
				if(! region.isPartOfTree() || ! distributionRegionZookeeperAdapter.setToFull(region)) {
					logger.info("Unable to lock region {} for merge", region.getIdentifier());
					return false;
				}
				
				lockedRegions.add(region);
			}
			
			allLocked = true;
			return true;
		} catch (ZookeeperNotFoundException e) {
			logger.info("Unable to lock the regions for merge, a region is already deleted");
			return false;
		} catch (ZookeeperException e) {
			throw new BBoxDBException(e);
		} finally {
			if(! allLocked) {
				unlockRegions(lockedRegions);
			}
		}
	}

	/**
	 * Unlock the regions after a merge that could not be started
	 * @param regions
	 */
	private void unlockRegions(final List<DistributionRegion> regions) {
		for(final DistributionRegion region : regions) {
			try {
				setStateWithRetry(region, DistributionRegionState.ACTIVE);
			} catch (ZookeeperException e) {
				logger.error("Unable to unlock region: " + region.getIdentifier(), e);
			}
		}
	}
	
	/**
	 * Get the space of two neighboring regions. The regions differ only in the first dimension. 
	 * The merged box has to exclude the same borders, otherwise it overlaps with other cells. 
	 * @param regions
	 * @return
	 */
	private static Hyperrectangle getMergedBox(final List<DistributionRegion> regions) {
		final Hyperrectangle box = regions.get(0).getConveringBox();
		final DoubleInterval interval1 = box.getIntervalForDimension(0);
		final DoubleInterval interval2 = regions.get(1).getConveringBox().getIntervalForDimension(0);
		
		final DoubleInterval left = interval1.compareTo(interval2) <= 0 ? interval1 : interval2;
		final DoubleInterval right = (left == interval1) ? interval2 : interval1;
		
		final List<DoubleInterval> intervals = new ArrayList<>();
		intervals.add(new DoubleInterval(left.getBegin(), right.getEnd(), left.isBeginIncluded(), right.isEndIncluded()));
		
		for(int i = 1; i < box.getDimension(); i++) {
			intervals.add(box.getIntervalForDimension(i));
		}
		
		return new Hyperrectangle(intervals);
	}
	
	/**
	 * Wait until the new region is read from zookeeper. Other systems could add or remove regions 
	 * of the same parent at the same time, so the number of regions can not be used.
	 * @param parent
	 * @param path
	 * @return
	 * @throws InterruptedException
	 */
	private DistributionRegion waitForNewRegion(final DistributionRegion parent, final String path) 
			throws InterruptedException {
		
		final DistributionRegion root = parent.getRootRegion();
		
		final Predicate<DistributionRegion> predicate 
			= (r) -> distributionRegionZookeeperAdapter.getNodeForPath(root, path) != null;
		
		DistributionRegionSyncerHelper.waitForPredicate(predicate, parent, distributionRegionSyncer);
		
		return distributionRegionZookeeperAdapter.getNodeForPath(root, path);
	}

	@Override
	public void mergeFailed(final List<DistributionRegion> source, final DistributionRegion destination) 
			throws BBoxDBException {
		
		try {
			// Activate the regions first, so there is always a region that accepts new writes
			for(final DistributionRegion childRegion : source) {
				setStateWithRetry(childRegion, DistributionRegionState.ACTIVE);
			}
			
			distributionRegionZookeeperAdapter.deleteChild(destination);
		} catch (ZookeeperException e) {
			throw new BBoxDBException(e);
		}		
	}

	@Override
	public List<List<DistributionRegion>> getMergeCandidates(final DistributionRegion distributionRegion) {
		
		final List<List<DistributionRegion>> result = new ArrayList<>();
		
		if(distributionRegion.isRootElement()) {
			return result;
		}
		
		final List<DistributionRegion> siblings = distributionRegion.getParent().getDirectChildren();
		
		if(! isMergeable(distributionRegion, siblings)) {
			return result;
		}
		
		siblings.sort(Comparator.comparing(r -> r.getConveringBox().getIntervalForDimension(0)));
		
		// Use the left and the right region as merge candidates
		final int pos = siblings.indexOf(distributionRegion);
		
		for(final int neighborPos : new int[] {pos - 1, pos + 1}) {
			if(pos >= 0 && neighborPos >= 0 && neighborPos < siblings.size()) {
				final DistributionRegion neighbor = siblings.get(neighborPos);
				
				if(isMergeable(neighbor, siblings)) {
					result.add(Arrays.asList(distributionRegion, neighbor));
				}
			}
		}
		
		return result;
	}
	
	/**
	 * Can the region be merged? The new regions of a running split are already active, but they 
	 * overlap with the split region and they are incomplete until this region is deleted.
	 * @param region
	 * @param siblings
	 * @return
	 */
	private static boolean isMergeable(final DistributionRegion region, final List<DistributionRegion> siblings) {
		return region.getState() == DistributionRegionState.ACTIVE
				&& siblings.stream()
					.filter(s -> ! s.equals(region))
					.noneMatch(s -> s.getConveringBox().intersects(region.getConveringBox()));
	}

	/**
	 * Create the cell grid
	 * @param splitConfig
	 * @param configuration 
	 * @param rootPath 
	 * @param rootBox 
	 * @throws Exception
	 */
	protected void createCells(final String[] splitConfig, final DistributionGroupConfiguration configuration, 
			final String rootPath, final Hyperrectangle rootBox) throws Exception {
				
		createGridInDimension(splitConfig, rootPath, rootBox, configuration.getDimensions() - 1);	
	}
	
	/**
	 * Create the cell grid
	 * @param splitConfig
	 * @param parentPath
	 * @param box
	 * @param dimension
	 * @throws ZookeeperException
	 * @throws InputParseException
	 * @throws ZookeeperNotFoundException
	 * @throws ResourceAllocationException
	 */
	private void createGridInDimension(final String[] splitConfig, 
			final String parentPath, final Hyperrectangle box, final int dimension) 
					throws ZookeeperException, InputParseException, ZookeeperNotFoundException, ResourceAllocationException {
		
		logger.info("Processing dimension {}", dimension);
				
		if(dimension == 0) {	
			final String childPath = distributionRegionZookeeperAdapter.createNewChild(parentPath, 
					0, box, distributionGroupName);
			
			SpacePartitionerHelper.allocateSystemsToRegion(childPath, distributionGroupName, 
					new ArrayList<BBoxDBInstance>(), zookeeperClient);
			distributionRegionZookeeperAdapter.setStateForDistributionGroup(childPath, DistributionRegionState.ACTIVE);
			
			return;
		}

		final String stepIntervalString = splitConfig[dimension];
		
		final double stepInterval 
			= MathUtil.tryParseDouble(stepIntervalString, () -> "Unable to parse" + stepIntervalString);
			
		Hyperrectangle boundingBoxToSplit = box;
		int childNumber = 0;
		
		while(boundingBoxToSplit != null) {
			final double splitPos = boundingBoxToSplit.getCoordinateLow(dimension) + stepInterval;
			Hyperrectangle nodeBox;
			
			if(splitPos >= boundingBoxToSplit.getCoordinateHigh(dimension)) {
				nodeBox = boundingBoxToSplit;
				boundingBoxToSplit = null;
			} else {
				nodeBox = boundingBoxToSplit.splitAndGetLeft(splitPos, dimension, false);
				boundingBoxToSplit = boundingBoxToSplit.splitAndGetRight(splitPos, dimension, true);
			}
						
			final String childPath = distributionRegionZookeeperAdapter.createNewChild(parentPath, 
					childNumber, nodeBox, distributionGroupName);
			
			distributionRegionZookeeperAdapter.setStateForDistributionGroup(childPath, DistributionRegionState.SPLIT);
			createGridInDimension(splitConfig, childPath, nodeBox, dimension - 1);
			
			childNumber++;
		}
	}
	
	/**
	 * Check the config parameter
	 */
	protected void checkConfigParameter(final DistributionGroupConfiguration configuration, 
			final String[] splitConfig) throws BBoxDBException {
		
		final int dimensions = configuration.getDimensions();
		
		// n-1 dimensions - bounding box
		final int dimensionSizes = splitConfig.length;
		
		if(dimensionSizes != dimensions) {
			throw new BBoxDBException("Got invalid configuration (invlid amount of grid sizes " 
					+ dimensions + " / " + dimensionSizes + ")");
		}
	}
}
