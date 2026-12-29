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
package org.bboxdb.network.client.connection;

import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.NetworkInterface;
import java.net.SocketException;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.stream.Collectors;

import org.bboxdb.commons.math.Hyperrectangle;
import org.bboxdb.distribution.partitioner.SpacePartitioner;
import org.bboxdb.distribution.partitioner.SpacePartitionerCache;
import org.bboxdb.distribution.region.DistributionRegion;
import org.bboxdb.distribution.zookeeper.ZookeeperException;
import org.bboxdb.misc.BBoxDBException;
import org.bboxdb.misc.Const;
import org.bboxdb.network.routing.RoutingHeader;
import org.bboxdb.network.routing.RoutingHop;
import org.bboxdb.network.routing.RoutingHopHelper;
import org.bboxdb.network.routing.DistributionRegionHandlingFlag;
import org.bboxdb.storage.entity.TupleStoreName;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class RoutingHeaderHelper {
	
	/**
	 * The Logger
	 */
	private final static Logger logger = LoggerFactory.getLogger(RoutingHeaderHelper.class);

	/**
	 * Get the routing header for the local system
	 * @param table
	 * @param serverAddress 
	 * @param routingOptions 
	 * @param tuple
	 * @throws ZookeeperException
	 * @throws BBoxDBException
	 * @throws InterruptedException
	 */
	public static RoutingHeader getRoutingHeaderForLocalSystem(final String table, Hyperrectangle boundingBox, 
			final boolean allowEmptyHop, final InetSocketAddress serverAddress, final boolean write, 
			final EnumSet<DistributionRegionHandlingFlag> routingOptions) 
			throws ZookeeperException, BBoxDBException, InterruptedException {

		final TupleStoreName ssTableName = new TupleStoreName(table);

		final String distributionGroup = ssTableName.getDistributionGroup();
		final SpacePartitioner spacepartitioner = SpacePartitionerCache.getInstance()
				.getSpacePartitionerForGroupName(distributionGroup);

		final DistributionRegion distributionRegion = spacepartitioner.getRootNode();

		if(boundingBox == null) {
			boundingBox = Hyperrectangle.FULL_SPACE;
		}
		
		final List<RoutingHop> hops = getLocalHops(boundingBox, distributionRegion, write, routingOptions);

		if(hops == null || hops.isEmpty()) {
			if(! allowEmptyHop) {
				throw new BBoxDBException("Got empty result list when query for write: " 
						+ boundingBox + " / in table " + table);
			}
			
			return new RoutingHeader((short) 0, new ArrayList<>());
		}
		
		// Filter the local hop
		final List<RoutingHop> connectionHop = hops.stream()
				.filter(r -> isSameServer(r.getDistributedInstance().getInetSocketAddress(), serverAddress))
				.collect(Collectors.toList());

		if(! allowEmptyHop && connectionHop.isEmpty()) {
			throw new BBoxDBException("Unable to find host " + serverAddress + " in global routing list: " 
					+ hops);
		}

		return new RoutingHeader((short) 0, connectionHop);
	}

	/**
	 * Belongs the address of the instance to the connected server? The connection replaces 
	 * loopback addresses by an external address of this system. So, an instance that is 
	 * registered with a loopback address has a different address than the connection.
	 * 
	 * @param instanceAddress
	 * @param serverAddress
	 * @return
	 */
	private static boolean isSameServer(final InetSocketAddress instanceAddress, 
			final InetSocketAddress serverAddress) {
		
		if(instanceAddress.equals(serverAddress)) {
			return true;
		}
		
		if(instanceAddress.isUnresolved() || serverAddress.isUnresolved()) {
			return false;
		}
		
		return instanceAddress.getPort() == serverAddress.getPort() 
				&& instanceAddress.getAddress().isLoopbackAddress()
				&& isLocalAddress(serverAddress.getAddress());
	}

	/**
	 * Is the address assigned to a network interface of this system?
	 * @param address
	 * @return
	 */
	private static boolean isLocalAddress(final InetAddress address) {
		try {
			return NetworkInterface.getByInetAddress(address) != null;
		} catch (SocketException e) {
			logger.error("Unable to determine the network interface of " + address, e);
			return false;
		}
	}

	/**
	 * @param boundingBox
	 * @param distributionRegion
	 * @param routingOptions 
	 * @return
	 * @throws InterruptedException
	 */
	private static List<RoutingHop> getLocalHops(Hyperrectangle boundingBox, 
			final DistributionRegion distributionRegion, final boolean write, 
			final EnumSet<DistributionRegionHandlingFlag> routingOptions) throws InterruptedException {
		
		for(int retry = 0; retry < Const.OPERATION_RETRY; retry++) {
			final List<RoutingHop> hops;
			
			if(write) {
				hops = RoutingHopHelper.getRoutingHopsForWrite(distributionRegion, boundingBox, routingOptions);
			} else {
				hops = RoutingHopHelper.getRoutingHopsForRead(distributionRegion, boundingBox, routingOptions);
			}
			
			if(hops != null && ! hops.isEmpty()) {
				return hops;
			}
			
			Thread.sleep(100 * retry);
		} 
		
		return null;
	}

	/**
	 * Get local routing header without exception - for write
	 * @param table
	 * @param boundingBox
	 * @param allowEmptyHop
	 * @param routingOptions 
	 * @return
	 */
	public static RoutingHeader getRoutingHeaderForLocalSystemWriteNE(final String table, final Hyperrectangle boundingBox, 
			final boolean allowEmptyHop, final InetSocketAddress serverAddress, final EnumSet<DistributionRegionHandlingFlag> routingOptions) {
		
		try {
			return getRoutingHeaderForLocalSystem(table, boundingBox, allowEmptyHop, serverAddress, true, routingOptions);
		} catch (ZookeeperException | BBoxDBException | InterruptedException e) {
			logger.error("Got exception", e);
			return null;
		}
	}
	
	/**
	 * Get local routing header without exception - for read
	 * @param table
	 * @param boundingBox
	 * @param allowEmptyHop
	 * @return
	 */
	public static RoutingHeader getRoutingHeaderForLocalSystemReadNE(final String table, final Hyperrectangle boundingBox, 
			final boolean allowEmptyHop, final InetSocketAddress serverAddress) {
		
		try {
			return getRoutingHeaderForLocalSystem(table, boundingBox, allowEmptyHop, serverAddress, false, EnumSet.noneOf(DistributionRegionHandlingFlag.class));
		} catch (ZookeeperException | BBoxDBException | InterruptedException e) {
			logger.error("Got exception", e);
			return null;
		}
	}
	
}
