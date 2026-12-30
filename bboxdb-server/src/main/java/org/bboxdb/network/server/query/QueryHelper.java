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
package org.bboxdb.network.server.query;

import java.io.IOException;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

import org.bboxdb.distribution.partitioner.SpacePartitioner;
import org.bboxdb.distribution.partitioner.SpacePartitionerCache;
import org.bboxdb.distribution.region.DistributionRegion;
import org.bboxdb.distribution.region.DistributionRegionHelper;
import org.bboxdb.distribution.zookeeper.TupleStoreAdapter;
import org.bboxdb.distribution.zookeeper.ZookeeperClientFactory;
import org.bboxdb.distribution.zookeeper.ZookeeperException;
import org.bboxdb.misc.BBoxDBException;
import org.bboxdb.network.packets.PacketEncodeException;
import org.bboxdb.network.packets.response.ErrorResponse;
import org.bboxdb.network.routing.DistributionRegionHandlingFlag;
import org.bboxdb.network.routing.RoutingHeader;
import org.bboxdb.network.server.connection.ClientConnectionHandler;
import org.bboxdb.storage.StorageManagerException;
import org.bboxdb.storage.entity.TupleStoreConfiguration;
import org.bboxdb.storage.entity.TupleStoreName;
import org.bboxdb.storage.tuplestore.manager.TupleStoreManager;
import org.bboxdb.storage.tuplestore.manager.TupleStoreManagerRegistry;
import org.bboxdb.storage.tuplestore.manager.TupleStoreManagerRegistryHelper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class QueryHelper {
	
	/**
	 * The Logger
	 */
	private final static Logger logger = LoggerFactory.getLogger(QueryHelper.class);

	
	/**
	 * Get or create the tuple store manager
	 * @param storageRegistry
	 * @param tupleStoreName
	 * @return
	 * @throws ZookeeperException
	 * @throws StorageManagerException
	 * @throws BBoxDBException 
	 * @throws InterruptedException 
	 */
	public static TupleStoreManager getTupleStoreManager(TupleStoreManagerRegistry storageRegistry, 
			final TupleStoreName tupleStoreName) throws ZookeeperException, 
			StorageManagerException, BBoxDBException, InterruptedException {
		
		if(storageRegistry.isStorageManagerKnown(tupleStoreName)) {
			return storageRegistry.getTupleStoreManager(tupleStoreName);
		}
			
		final TupleStoreAdapter tupleStoreAdapter = ZookeeperClientFactory
				.getZookeeperClient().getTupleStoreAdapter();
		
		if(! tupleStoreAdapter.isTableKnown(tupleStoreName)) {
			throw new StorageManagerException("Table: " + tupleStoreName.getFullname() + " is unknown");
		}
		
		if(! TupleStoreManagerRegistryHelper.isDistributionRegionWritable(tupleStoreName)) {
			logger.error("Unable to create tuple store {} wrong region state", tupleStoreName);
			throw new StorageManagerException("Wrong state to create region " + tupleStoreName);
		}
		
		final TupleStoreConfiguration config = tupleStoreAdapter.readTuplestoreConfiguration(tupleStoreName);
		
		return storageRegistry.createTableIfNotExist(tupleStoreName, config);
	}


	/**
	 * Get the tables of the regions that are requested by the client. Other local regions are not 
	 * read, the client sends a separate request for them if needed.
	 * 
	 * All requested regions have to be stored on this node. 
	 * The client might use an outdated routing, e.g., when a region was split. In this case, 
	 * the query has to fail and the client has to retry it with an updated routing.
	 * 
	 * @param routingHeader
	 * @param localTables
	 * @return
	 * @throws BBoxDBException
	 */
	public static List<TupleStoreName> getRequestedTables(final RoutingHeader routingHeader, 
			final List<TupleStoreName> localTables) throws BBoxDBException {
		
		if(! isRoutedQuery(routingHeader)) {
			return localTables;
		}
		
		final Set<Long> requestedRegions = routingHeader.getRoutingHop().getDistributionRegions().keySet();
		final Set<Long> missingRegions = new HashSet<>(requestedRegions);
		
		localTables.forEach(t -> missingRegions.remove(t.getRegionId().getAsLong()));
		
		if(! missingRegions.isEmpty()) {
			throw new BBoxDBException("The requested regions " + missingRegions 
					+ " are not available on this node");
		}
		
		return localTables.stream()
				.filter(t -> requestedRegions.contains(t.getRegionId().getAsLong()))
				.collect(Collectors.toList());
	}

	/**
	 * Has the client requested certain regions?
	 * @param routingHeader
	 * @return
	 */
	public static boolean isRoutedQuery(final RoutingHeader routingHeader) {
		return routingHeader.isRoutedPackage() && routingHeader.getHopCount() > 0;
	}

	/**
	 * Get the regions that are read, even if other regions are used instead of them
	 * @param routingHeader
	 * @return
	 */
	public static Set<Long> getUnusedRegions(final RoutingHeader routingHeader) {
		
		if(! isRoutedQuery(routingHeader)) {
			return new HashSet<>();
		}
		
		return routingHeader.getRoutingHop().getDistributionRegions().entrySet()
				.stream()
				.filter(e -> e.getValue().contains(DistributionRegionHandlingFlag.UNUSED_REGION_READ))
				.map(e -> e.getKey())
				.collect(Collectors.toSet());
	}

	/**
	 * Check that the region of the table contains all tuples of its space. The region could 
	 * be split and created again by a merge, since the client has determined the routing.
	 * 
	 * @param tupleStoreName
	 * @throws BBoxDBException
	 * @throws InterruptedException
	 */
	public static void checkRegionIsComplete(final TupleStoreName tupleStoreName) 
			throws BBoxDBException, InterruptedException {
		
		final SpacePartitioner spacePartitioner = SpacePartitionerCache.getInstance()
				.getSpacePartitionerForGroupName(tupleStoreName.getDistributionGroup());
		
		final DistributionRegion region = DistributionRegionHelper.getDistributionRegionForNamePrefix(
				spacePartitioner.getRootNode(), tupleStoreName.getRegionId().getAsLong());
		
		if(region == null || ! DistributionRegionHelper.isRegionComplete(region)) {
			throw new BBoxDBException("The region of table " + tupleStoreName.getFullname() 
					+ " does not contain all data");
		}
	}

	/**
	 * Handle a non existing table
	 * @param requestTable
	 * @param clientConnectionHandler
	 * @return
	 * @throws PacketEncodeException 
	 * @throws IOException 
	 */
	public static boolean handleNonExstingTable(final TupleStoreName requestTable, 
			final short packageSequence, final ClientConnectionHandler clientConnectionHandler) 
					throws IOException, PacketEncodeException {
		
		
		// Table is locally known, prevent expensive zookeeper call
		final TupleStoreManagerRegistry storageRegistry = clientConnectionHandler.getStorageRegistry();
		
		if(storageRegistry.isStorageManagerKnown(requestTable)) {
			return true;
		}
		
		final TupleStoreAdapter tupleStoreAdapter = ZookeeperClientFactory
				.getZookeeperClient().getTupleStoreAdapter();

		try {
			final boolean tableKnown = tupleStoreAdapter.isTableKnown(requestTable);
			
			if(! tableKnown) {
				clientConnectionHandler.writeResultPackage(new ErrorResponse(packageSequence, ErrorMessages.ERROR_TABLE_NOT_EXIST));	
				return false;
			}
		} catch (ZookeeperException e) {
			logger.error("Got an exception while query for table", e);
			return false;
		}
		
		return true;
	}
}
