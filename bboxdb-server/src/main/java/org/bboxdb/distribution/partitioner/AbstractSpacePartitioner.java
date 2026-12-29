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

import java.util.List;
import java.util.function.Predicate;

import org.bboxdb.distribution.DistributionGroupConfigurationCache;
import org.bboxdb.distribution.TupleStoreConfigurationCache;
import org.bboxdb.distribution.allocator.ResourceAllocationException;
import org.bboxdb.distribution.membership.BBoxDBInstance;
import org.bboxdb.distribution.region.DistributionRegion;
import org.bboxdb.distribution.region.DistributionRegionCallback;
import org.bboxdb.distribution.region.DistributionRegionIdMapper;
import org.bboxdb.distribution.region.DistributionRegionSyncer;
import org.bboxdb.distribution.region.DistributionRegionSyncerHelper;
import org.bboxdb.distribution.zookeeper.DistributionGroupAdapter;
import org.bboxdb.distribution.zookeeper.DistributionRegionAdapter;
import org.bboxdb.distribution.zookeeper.ZookeeperClient;
import org.bboxdb.distribution.zookeeper.ZookeeperException;
import org.bboxdb.distribution.zookeeper.ZookeeperNotFoundException;
import org.bboxdb.misc.BBoxDBException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.google.common.annotations.VisibleForTesting;

public abstract class AbstractSpacePartitioner implements SpacePartitioner {

	/**
	 * The distribution group adapter
	 */
	protected DistributionGroupAdapter distributionGroupZookeeperAdapter;
	
	/**
	 * The distribution group adapter
	 */
	protected DistributionRegionAdapter distributionRegionZookeeperAdapter;

	/**
	 * The zookeper client
	 */
	protected ZookeeperClient zookeeperClient;
	
	/**
	 * The name of the distribution group
	 */
	protected String distributionGroupName;
	
	/**
	 * The distribution region syncer
	 */
	protected DistributionRegionSyncer distributionRegionSyncer;
	
	/**
	 * The space partitioner context
	 */
	protected SpacePartitionerContext spacePartitionerContext;
	
	/**
	 * Is the space partitioner active?
	 */
	protected volatile boolean active;
	
	/**
	 * The logger
	 */
	final static Logger logger = LoggerFactory.getLogger(AbstractSpacePartitioner.class);
	
	@Override
	public void init(final SpacePartitionerContext spacePartitionerContext) {
		this.zookeeperClient = spacePartitionerContext.getZookeeperClient();
		
		this.distributionGroupZookeeperAdapter 
			= spacePartitionerContext.getZookeeperClient().getDistributionGroupAdapter();
		
		this.distributionRegionZookeeperAdapter 
			= spacePartitionerContext.getZookeeperClient().getDistributionRegionAdapter();
		
		this.distributionGroupName = spacePartitionerContext.getDistributionGroupName();
		this.spacePartitionerContext = spacePartitionerContext;
		this.active = true;
		
		TupleStoreConfigurationCache.getInstance().clear();
		DistributionGroupConfigurationCache.getInstance().clear();
		spacePartitionerContext.getDistributionRegionMapper().clear();
	}

	@Override
	public DistributionRegion getRootNode() throws BBoxDBException {
	
		synchronized (this) {
			if(distributionRegionSyncer == null) {
				this.distributionRegionSyncer = new DistributionRegionSyncer(spacePartitionerContext);
				spacePartitionerContext.getDistributionRegionMapper().clear();
			}
		}
	
		
		if(! active) {
			throw new BBoxDBException("Get root node on a non active space partitoner called");
		}
	
		return distributionRegionSyncer.getRootNode();
	}

	@Override
	public boolean registerCallback(final DistributionRegionCallback callback) {
		return spacePartitionerContext.getCallbacks().add(callback);
	}

	@Override
	public boolean unregisterCallback(final DistributionRegionCallback callback) {
		return spacePartitionerContext.getCallbacks().remove(callback);
	}

	@Override
	public void shutdown() {
		logger.info("Shutdown space partitioner for instance {}", 
				spacePartitionerContext.getDistributionGroupName());
		
		this.active = false;
	}

	@Override
	public DistributionRegionIdMapper getDistributionRegionIdMapper() {
		return spacePartitionerContext.getDistributionRegionMapper();
	}

	/**
	 * Allocate systems to the children
	 * @param regionToSplit
	 * @param numberOfChilden
	 * @throws ZookeeperException
	 * @throws ResourceAllocationException
	 * @throws ZookeeperNotFoundException
	 */
	protected void allocateSystems(final DistributionRegion regionToSplit, final int numberOfChilden)
			throws ZookeeperException, ZookeeperNotFoundException, ResourceAllocationException {

		// The first child is stored on the same systems as the parent
		final DistributionRegion firstRegion = regionToSplit.getDirectChildren().get(0);
		
		final String firstRegionPath 
			= distributionRegionZookeeperAdapter.getZookeeperPathForDistributionRegion(firstRegion);
				
		SpacePartitionerHelper.copySystemsToRegion(regionToSplit.getSystems(), 
				firstRegionPath, zookeeperClient);

		final List<BBoxDBInstance> blacklistSystems = regionToSplit.getSystems();

		// For the remaining node, a new resource allocation is performed
		for(int i = 1; i < numberOfChilden; i++) {
			final DistributionRegion region = regionToSplit.getDirectChildren().get(i);
			
			final String path 
				= distributionRegionZookeeperAdapter.getZookeeperPathForDistributionRegion(region);
			
			final String fullname = region.getDistributionGroupName();
			
			SpacePartitionerHelper.allocateSystemsToRegion(path, fullname, 
					blacklistSystems, zookeeperClient);
		}
	}

	@Override
	public void prepareMerge(final List<DistributionRegion> source, 
			final DistributionRegion destination) throws BBoxDBException {
		
		try {			
			logger.debug("Merging region: {}", destination.getIdentifier());
			
			distributionRegionZookeeperAdapter.setStateForDistributionRegion(destination, 
					DistributionRegionState.MERGING_PARENT);
			
			for(final DistributionRegion childRegion : source) {
				final String zookeeperPathChild = distributionRegionZookeeperAdapter
						.getZookeeperPathForDistributionRegion(childRegion);
				
				distributionRegionZookeeperAdapter.setStateForDistributionGroup(zookeeperPathChild, 
					DistributionRegionState.MERGING_CHILDREN);
			}			
		} catch (ZookeeperException e) {
			throw new BBoxDBException(e);
		}
	}
	@Override
	public void mergeComplete(final List<DistributionRegion> source, 
			final DistributionRegion destination) throws BBoxDBException {
		
		// The merge is done as soon as the destination is active. When this fails, the 
		// merge can be reverted because all source regions still exist.
		try {
			distributionRegionZookeeperAdapter.setStateForDistributionRegion(destination, 
					DistributionRegionState.ACTIVE);
		} catch (ZookeeperException e) {
			throw new BBoxDBException(e);
		}
		
		// From now on, the merge must not be reverted. Otherwise, the data of the already 
		// deleted source regions would be lost.
		for(final DistributionRegion sourceRegion : source) {
			try {
				logger.info("Merge done deleting: {}", sourceRegion.getIdentifier());
				distributionRegionZookeeperAdapter.deleteChild(sourceRegion);
			} catch (Exception e) {
				logger.error("Unable to delete region after merge: " + sourceRegion.getIdentifier(), e);
			}
		}
	}

	
	@Override
	public void splitFailed(final DistributionRegion sourceRegion, final List<DistributionRegion> destination)
			throws BBoxDBException {
		
		try {
			setStateWithRetry(sourceRegion, DistributionRegionState.ACTIVE);
			deleteRegions(destination);
		} catch (ZookeeperException e) {
			throw new BBoxDBException(e);
		}
	}

	/**
	 * Set the state of the region. This is used to revert a failed operation, so the state 
	 * has to be changed even if zookeeper is temporarily not available.
	 * @param region
	 * @param state
	 * @throws ZookeeperException
	 */
	protected void setStateWithRetry(final DistributionRegion region, final DistributionRegionState state) 
			throws ZookeeperException {
		
		DistributionRegionAdapter.executeWithRetry(
				() -> distributionRegionZookeeperAdapter.setStateForDistributionRegion(region, state));
	}
	
	/**
	 * Delete the given regions. When one region can not be deleted, the remaining regions 
	 * are deleted nevertheless.
	 * @param regions
	 * @throws ZookeeperException
	 */
	protected void deleteRegions(final List<DistributionRegion> regions) throws ZookeeperException {
		
		ZookeeperException lastException = null;
		
		for(final DistributionRegion region : regions) {
			try {
				logger.info("Deleting region after failed split: {}", region.getIdentifier());
				distributionRegionZookeeperAdapter.deleteChild(region);
			} catch (ZookeeperException e) {
				logger.error("Unable to delete region: " + region.getIdentifier(), e);
				lastException = e;
			}
		}
		
		if(lastException != null) {
			throw lastException;
		}
	}

	@VisibleForTesting
	public DistributionRegionSyncer getDistributionRegionSyncer() {
		return distributionRegionSyncer;
	}
	
	/**
	 * Wait until the node state is
	 * @param region
	 * @param state
	 * @throws InterruptedException 
	 */
	public void waitUntilNodeStateIs(final DistributionRegion region, final DistributionRegionState state) throws InterruptedException {
		final Predicate<DistributionRegion> predicate = (r) -> r.getState() == state;
		DistributionRegionSyncerHelper.waitForPredicate(predicate, region, distributionRegionSyncer);
	}
	
	/**
	 * Wait until the node is removed
	 * @param region
	 * @param state
	 * @throws InterruptedException 
	 */
	public void waitUntilNodeIsRemoved(final DistributionRegion region) throws InterruptedException {
		DistributionRegionSyncerHelper.waitUntilRegionRemoved(region, distributionRegionSyncer);
	}
}
