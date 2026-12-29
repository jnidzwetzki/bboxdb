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
package org.bboxdb.network.client.tools;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Supplier;
import java.util.stream.Collectors;

import org.bboxdb.commons.math.Hyperrectangle;
import org.bboxdb.distribution.membership.BBoxDBInstance;
import org.bboxdb.distribution.membership.MembershipConnectionService;
import org.bboxdb.distribution.partitioner.SpacePartitionerHelper;
import org.bboxdb.distribution.region.DistributionRegion;
import org.bboxdb.distribution.region.DistributionRegionHelper;
import org.bboxdb.misc.BBoxDBException;
import org.bboxdb.network.client.connection.BBoxDBConnection;
import org.bboxdb.network.client.future.network.NetworkOperationFuture;
import org.bboxdb.network.client.future.network.NetworkOperationFutureMultiImpl;
import org.bboxdb.network.client.future.network.UnavailableRegionFuture;
import org.bboxdb.network.routing.RoutingHeader;
import org.bboxdb.network.routing.RoutingHop;
import org.bboxdb.network.routing.RoutingHopHelper;
import org.bboxdb.network.routing.DistributionRegionHandlingFlag;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import edu.umd.cs.findbugs.annotations.SuppressFBWarnings;

@SuppressFBWarnings(value = "CT_CONSTRUCTOR_THROW",
		justification = "Constructor validates its arguments and may throw; the class defines no finalizer and therefore is not susceptible to a finalizer attack. The class cannot be made final (it is an extensible base class / is mocked in tests).")
public abstract class AbtractClusterFutureBuilder {
	
	/**
	 * The distribution region
	 */
	private final DistributionRegion distributionRegion;
	
	/**
	 * The bounding box
	 */
	private final Hyperrectangle boundingBox;
	
	/**
	 * The routing options
	 */
	private EnumSet<DistributionRegionHandlingFlag> routingOptions;

	/**
	 * The membership connection service
	 */
	private final MembershipConnectionService membershipConnectionService;

	/**
	 * The cluster operation type
	 */
	private ClusterOperationType clusterOperationType;
	
	/**
	 * The Logger
	 */
	private final static Logger logger = LoggerFactory.getLogger(AbtractClusterFutureBuilder.class);

	public AbtractClusterFutureBuilder(final ClusterOperationType clusterOperationType, 
			final String table, final Hyperrectangle boundingBox, final EnumSet<DistributionRegionHandlingFlag> routingOptions) throws BBoxDBException {
		
		this.clusterOperationType = clusterOperationType;
		this.routingOptions = routingOptions;
		this.distributionRegion = SpacePartitionerHelper.getRootNode(table);
		this.boundingBox = boundingBox;
		this.membershipConnectionService = MembershipConnectionService.getInstance();
	}

	public Supplier<List<NetworkOperationFuture>> getSupplier() {
		
		if(clusterOperationType == ClusterOperationType.READ_FROM_NODES_HA_IF_REPLICATED) {
			return getReplicatedSupplier();
		} else {
			return getUnreplicatedSupplier();
		}
	}

	/**
	 * Get the replicated supplier 
	 * Only one read operation per replicate needs to be successful
	 * 
	 * @return
	 */
	private Supplier<List<NetworkOperationFuture>> getReplicatedSupplier() {
		
		final Supplier<List<NetworkOperationFuture>> supplier = () -> {
			
			final List<NetworkOperationFuture> futures = new ArrayList<>();

			final List<DistributionRegion> regions = DistributionRegionHelper.getRegionsForRead(
					distributionRegion, boundingBox);
						
			if(regions.isEmpty()) {
				logger.error("Got empty hop list by bbox {} read {}", boundingBox, clusterOperationType);
			}

			final List<NetworkOperationFuture> unavailableFutures = new ArrayList<>();

			for(final DistributionRegion region : regions) {
				final List<NetworkOperationFuture> futuresPerReplicate = new ArrayList<>();

				for(final BBoxDBInstance instance : region.getSystems()) {
					final BBoxDBConnection connection
						= membershipConnectionService.getConnectionForInstance(instance);
					
					// Node is down
					if(connection == null) {
						logger.debug("Skipping connection for {}", instance.getInetSocketAddress());
						continue;
					}
					
					final Map<Long, EnumSet<DistributionRegionHandlingFlag>> distributionRegions = new HashMap<>();
					distributionRegions.put(region.getRegionId(), routingOptions);
					
					final RoutingHop hop = new RoutingHop(instance, distributionRegions);

					final RoutingHeader routingHeader = new RoutingHeader((short) 0, Arrays.asList(hop));

					final Supplier<List<NetworkOperationFuture>> future = buildFuture(connection, routingHeader);
					futuresPerReplicate.addAll(future.get());
				}
				
				if(futuresPerReplicate.isEmpty()) {
					unavailableFutures.add(getUnavailableFuture(region));
					continue;
				}
				
				// Only one future of the list needs to be successful
				final NetworkOperationFutureMultiImpl future = new NetworkOperationFutureMultiImpl(
						futuresPerReplicate);
				
				futures.add(future);
			}

			// Don't return an incomplete result
			return unavailableFutures.isEmpty() ? futures : unavailableFutures;
		};
		
		return supplier;
	}

	/**
	 * Get the unreplicated supplier
	 * All operations needs to be successful. When a needed region is not available, 
	 * nothing is sent and the operation fails.
	 * 
	 * @return
	 */
	private Supplier<List<NetworkOperationFuture>> getUnreplicatedSupplier() {
		final Supplier<List<NetworkOperationFuture>> supplier = () -> {
			
			final List<NetworkOperationFuture> futures = new ArrayList<>();

			final List<DistributionRegion> neededRegions = getNeededRegions();
			
			if(neededRegions.isEmpty() && clusterOperationType == ClusterOperationType.WRITE_TO_NODES) {
				return Arrays.asList(getFutureForUncoveredBox());
			}

			final Set<Long> availableRegions = new HashSet<>();
			final List<RoutingHop> hops = getHops();

			for(final RoutingHop hop : hops) {
				final BBoxDBInstance instance = hop.getDistributedInstance();

				final BBoxDBConnection connection
					= membershipConnectionService.getConnectionForInstance(instance);

				// Node is down
				if(connection == null) {
					logger.debug("Skipping connection for {}", instance.getInetSocketAddress());
					continue;
				}

				availableRegions.addAll(hop.getDistributionRegions().keySet());

				final RoutingHeader routingHeader = new RoutingHeader((short) 0, Arrays.asList(hop));

				final Supplier<List<NetworkOperationFuture>> future = buildFuture(connection, routingHeader);

				futures.addAll(future.get());
			}

			final List<NetworkOperationFuture> unavailableFutures = neededRegions.stream()
					.filter(r -> ! availableRegions.contains(r.getRegionId()))
					.map(r -> getUnavailableFuture(r))
					.collect(Collectors.toList());

			return unavailableFutures.isEmpty() ? futures : unavailableFutures;
		};
		return supplier;
	}

	/**
	 * Get the regions that have to be accessed by the operation
	 * @return
	 */
	private List<DistributionRegion> getNeededRegions() {
		if(clusterOperationType == ClusterOperationType.WRITE_TO_NODES) {
			return RoutingHopHelper.getRegionsForPredicate(distributionRegion, boundingBox, 
					DistributionRegionHelper.PREDICATE_REGIONS_FOR_WRITE);
		}
		
		return DistributionRegionHelper.getRegionsForRead(distributionRegion, boundingBox);
	}

	/**
	 * Get the future for a region without an available server
	 * @param region
	 * @return
	 */
	private NetworkOperationFuture getUnavailableFuture(final DistributionRegion region) {
		return new UnavailableRegionFuture("No server for region " + region.getIdentifier() 
			+ " is available, systems: " + region.getSystems(), UnavailableRegionFuture.RETRIES);
	}

	/**
	 * Get the future for a tuple that can not be stored in any region
	 * @return
	 */
	private NetworkOperationFuture getFutureForUncoveredBox() {
		final Hyperrectangle space = distributionRegion.getConveringBox();
		
		// The regions inside of the space could be changed at the moment
		final int retries = space.intersects(boundingBox) ? UnavailableRegionFuture.RETRIES : 0;
		
		return new UnavailableRegionFuture("No region for " + boundingBox.toCompactString() 
			+ " exists, the distribution group covers " + space.toCompactString(), retries);
	}
	
	/**
	 * Build the future
	 * @param routingHeader 
	 * @param connection 
	 * @return
	 */
	protected abstract Supplier<List<NetworkOperationFuture>> buildFuture(
			final BBoxDBConnection connection, final RoutingHeader routingHeader);
	
	/**
	 * Get the hop for the operation
	 * @return
	 */
	private List<RoutingHop> getHops() {
		switch(clusterOperationType) {
			case READ_FROM_NODES:
				return RoutingHopHelper.getRoutingHopsForRead(distributionRegion, boundingBox, routingOptions);
			case WRITE_TO_NODES:
				return RoutingHopHelper.getRoutingHopsForWrite(distributionRegion, boundingBox, routingOptions);
			default:
				throw new IllegalArgumentException("Unknown type: " + clusterOperationType);
		}
	}
}