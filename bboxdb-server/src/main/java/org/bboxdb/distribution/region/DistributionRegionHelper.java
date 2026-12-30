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
package org.bboxdb.distribution.region;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Optional;
import java.util.concurrent.Callable;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;
import java.util.stream.Collectors;

import org.bboxdb.commons.Retryer;
import org.bboxdb.commons.math.Hyperrectangle;
import org.bboxdb.distribution.OutdatedDistributionRegion;
import org.bboxdb.distribution.membership.BBoxDBInstance;
import org.bboxdb.distribution.partitioner.DistributionRegionState;
import org.bboxdb.distribution.zookeeper.ZookeeperClient;
import org.bboxdb.distribution.zookeeper.ZookeeperClientFactory;
import org.bboxdb.distribution.zookeeper.ZookeeperException;
import org.bboxdb.distribution.zookeeper.ZookeeperNotFoundException;
import org.bboxdb.misc.BBoxDBException;
import org.bboxdb.misc.Const;

import com.google.common.collect.HashMultiset;
import com.google.common.collect.Multiset;

public class DistributionRegionHelper {

	/**
	 * The states for read operations
	 */
	public final static Collection<DistributionRegionState> STATES_READ = Arrays.asList(
			DistributionRegionState.ACTIVE,
			DistributionRegionState.ACTIVE_FULL,
			DistributionRegionState.SPLITTING,
			DistributionRegionState.MERGING_PARENT,
			DistributionRegionState.MERGING_CHILDREN);

	/**
	 * System for read operations
	 */
	public static final Predicate<DistributionRegionState> PREDICATE_REGIONS_FOR_READ
		= (s) -> (STATES_READ.contains(s));

	/**
	 * The states of regions that contain all tuples of their space. The destination of a merge 
	 * is incomplete until the merge is done, the source regions have to be read in the meantime.
	 */
	public final static Collection<DistributionRegionState> STATES_COMPLETE = Arrays.asList(
			DistributionRegionState.ACTIVE,
			DistributionRegionState.ACTIVE_FULL,
			DistributionRegionState.SPLITTING,
			DistributionRegionState.MERGING_CHILDREN);

	/**
	 * Does the region contain all tuples of its space? The new regions of a split are 
	 * incomplete until the split is done, the parent has to be read in the meantime.
	 * 
	 * @param region
	 * @return
	 */
	public static boolean isRegionComplete(final DistributionRegion region) {
		return containsAllTuples(region) 
				&& (region.isRootElement() || ! containsAllTuples(region.getParent()));
	}

	/**
	 * Are all tuples of the space stored in this region? The tuples of a region without 
	 * systems are stored in the children. The root region of a grid could be such a region and 
	 * have the state active.
	 * 
	 * @param region
	 * @return
	 */
	private static boolean containsAllTuples(final DistributionRegion region) {
		return STATES_COMPLETE.contains(region.getState())
				&& (! region.getSystems().isEmpty() || region.getDirectChildren().isEmpty());
	}

	/**
	 * Get the topmost region above the given region that is not split. In this case, the data of 
	 * the ancestor is not completely distributed or the given region is left over by a failed 
	 * split or merge. Regions without data, like the root region of a grid, are ignored.
	 * 
	 * @param region
	 * @return
	 */
	public static Optional<DistributionRegion> getTopmostUnsplitAncestor(final DistributionRegion region) {
		Optional<DistributionRegion> result = Optional.empty();
		
		for(DistributionRegion ancestor = region; ! ancestor.isRootElement(); ) {
			ancestor = ancestor.getParent();
			
			if(ancestor.getState() != DistributionRegionState.SPLIT && ! ancestor.getSystems().isEmpty()) {
				result = Optional.of(ancestor);
			}
		}
		
		return result;
	}

	/**
	 * Get the regions that have to be read for the bounding box. These are the topmost regions 
	 * that contain all tuples of their space.
	 * 
	 * @param region
	 * @param boundingBox
	 * @return
	 */
	public static List<DistributionRegion> getRegionsForRead(final DistributionRegion region, 
			final Hyperrectangle boundingBox) {
		
		while(true) {
			final List<DistributionRegion> result = new ArrayList<>();
			final DistributionRegionState state = region.getState();
			
			if(containsAllTuples(region)) {
				if(region.getConveringBox().intersects(boundingBox)) {
					result.add(region);
				}
				
				return result;
			}
			
			region.getDirectChildren().forEach(c -> result.addAll(getRegionsForRead(c, boundingBox)));
			
			// The children could be already removed when the state was changed in the meantime
			if(region.getState() == state) {
				return result;
			}
		}
	}

	/**
	 * The states for write operations
	 */
	public final static Collection<DistributionRegionState> STATES_WRITE = Arrays.asList(
				DistributionRegionState.ACTIVE,
				DistributionRegionState.ACTIVE_FULL,
				DistributionRegionState.MERGING_PARENT);
	/**
	 * Systems for write operations
	 */
	public static final Predicate<DistributionRegionState> PREDICATE_REGIONS_FOR_WRITE
		= (s) -> (STATES_WRITE.contains(s));
		
	/**
	 * The states for continuous query operations (stream only operations for joins)
	 */
	public final static Collection<DistributionRegionState> STATES_STREAM = Arrays.asList(
				DistributionRegionState.SPLITTING,
				DistributionRegionState.MERGING_CHILDREN);
	
	/**
	 * Systems for stream operations
	 */
	public static final Predicate<DistributionRegionState> PREDICATE_REGIONS_FOR_STREAM
		= (s) -> (STATES_STREAM.contains(s));


	/**
	 * Get the DistributionRegions for a given bounding box
	 * @param boundingBox
	 * @return
	 */
	public static List<DistributionRegion> getDistributionRegionsForBoundingBox(
			final DistributionRegion rootRegion,
			final Hyperrectangle boundingBox) {

		return rootRegion.getThisAndChildRegions((d) -> d.getConveringBox().intersects(boundingBox));
	}

	/**
	 * Find the region for the given name prefix. The method waits for regions that are 
	 * not known yet. For already removed regions, null is returned immediately.
	 * @param searchNameprefix
	 * @return
	 * @throws InterruptedException
	 */
	public static DistributionRegion getDistributionRegionForNamePrefix(
			final DistributionRegion region, final long searchNameprefix) throws InterruptedException {

		if(region == null) {
			return null;
		}

		final Callable<DistributionRegion> getDistributionRegion = new Callable<DistributionRegion>() {

			@Override
			public DistributionRegion call() throws Exception {
				final Optional<DistributionRegion> foundRegion = region
					.getThisAndChildRegions()
					.stream()
					.filter(r -> r.getRegionId() == searchNameprefix)
					.findAny();

				if(! foundRegion.isPresent() && region.isRegionRemoved(searchNameprefix)) {
					return null;
				}

				return foundRegion.orElseThrow(() -> new Exception("Unable to get distribution region"));
			}
		};

		// Retry the operation if needed
		final Retryer<DistributionRegion> retyer = new Retryer<>(Const.OPERATION_RETRY,
				250,
				TimeUnit.MILLISECONDS,
				getDistributionRegion);

		retyer.execute();

		return retyer.getResult();
	}

	/**
	 * Calculate the amount of regions each DistributedInstance is responsible
	 * @param region
	 * @return
	 */
	public static Multiset<BBoxDBInstance> getSystemUtilization(final DistributionRegion region) {

		final Multiset<BBoxDBInstance> utilization = HashMultiset.create();

		if(region != null) {
			region
				.getThisAndChildRegions()
				.stream()
				.map(r -> r.getSystems())
				.flatMap(s -> s.stream())
				.forEach(s -> utilization.add(s));
		}

		return utilization;
	}

	/**
	 * Find the outdated regions for the distributed instance
	 * @param region
	 * @param distributedInstance
	 * @return
	 * @throws BBoxDBException
	 */
	public static List<OutdatedDistributionRegion> getOutdatedRegions(final DistributionRegion region,
			final BBoxDBInstance distributedInstance) throws BBoxDBException {

		final List<OutdatedDistributionRegion> result = new ArrayList<>();

		if(region == null) {
			return result;
		}

		final List<DistributionRegion> regions = region.getThisAndChildRegions().stream()
			.filter(r -> r.getSystems().contains(distributedInstance))
			.collect(Collectors.toList());

		for(final DistributionRegion regionToInspect : regions) {
			try {
				final OutdatedDistributionRegion regionResult
					= processRegion(distributedInstance, ZookeeperClientFactory.getZookeeperClient(),
							regionToInspect);

				if(regionResult != null) {
					result.add(regionResult);
				}
			} catch (ZookeeperException | ZookeeperNotFoundException e) {
				throw new BBoxDBException(e);
			}
		}

		return result;
	}

	/**
	 * Test if there is an outdated region
	 *
	 * @param distributedInstance
	 * @param result
	 * @param distributionGroupZookeeperAdapter
	 * @param regionToInspect
	 * @return
	 * @throws ZookeeperException
	 * @throws BBoxDBException
	 */
	private static OutdatedDistributionRegion processRegion(final BBoxDBInstance distributedInstance,
			final ZookeeperClient zookeeperClient,
			final DistributionRegion regionToInspect) throws ZookeeperException, ZookeeperNotFoundException, BBoxDBException {

		final Map<BBoxDBInstance, Long> versions = new HashMap<>();

		for(final BBoxDBInstance instance : regionToInspect.getSystems()) {
			final long version
				= zookeeperClient.getDistributionRegionAdapter()
					.getCheckpointForDistributionRegion(regionToInspect, instance);

			versions.put(instance, version);
		}

		if(! versions.containsKey(distributedInstance)) {
			throw new BBoxDBException("Unable to find local instance for region: "
					+ distributedInstance + " / "+ regionToInspect);
		}

		final Optional<Entry<BBoxDBInstance, Long>> newestInstanceOptional = versions.entrySet()
				.stream()
				.reduce((a, b) -> a.getValue() > b.getValue() ? a : b);

		if(! newestInstanceOptional.isPresent()) {
			return null;
		}

		final long localVersion = versions.get(distributedInstance);
		final Entry<BBoxDBInstance, Long> newestInstance = newestInstanceOptional.get();

		if(! newestInstance.getKey().equals(distributedInstance)) {
			return new OutdatedDistributionRegion(regionToInspect, newestInstance.getKey(), localVersion);
		}

		return null;
	}
}