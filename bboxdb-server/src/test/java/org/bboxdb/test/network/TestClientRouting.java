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
package org.bboxdb.test.network;

import java.net.InetSocketAddress;
import java.util.ArrayList;
import java.util.Collections;
import java.util.EnumSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;

import org.bboxdb.commons.math.Hyperrectangle;
import org.bboxdb.commons.service.ServiceState;
import org.bboxdb.distribution.allocator.DummyResourceAllocator;
import org.bboxdb.distribution.membership.BBoxDBInstance;
import org.bboxdb.distribution.partitioner.DistributionRegionState;
import org.bboxdb.distribution.partitioner.KDtreeSpacePartitioner;
import org.bboxdb.distribution.partitioner.SpacePartitionerCache;
import org.bboxdb.distribution.region.DistributionRegion;
import org.bboxdb.distribution.zookeeper.ZookeeperClientFactory;
import org.bboxdb.network.client.BBoxDBClient;
import org.bboxdb.network.client.connection.BBoxDBConnection;
import org.bboxdb.network.client.connection.RoutingHeaderHelper;
import org.bboxdb.network.client.future.client.OperationFuture;
import org.bboxdb.network.client.future.network.NetworkOperationFuture;
import org.bboxdb.network.packets.NetworkRequestPacket;
import org.bboxdb.network.routing.DistributionRegionHandlingFlag;
import org.bboxdb.network.routing.RoutingHeader;
import org.bboxdb.storage.entity.DistributionGroupConfiguration;
import org.bboxdb.storage.entity.DistributionGroupConfigurationBuilder;
import org.bboxdb.storage.entity.Tuple;
import org.bboxdb.storage.entity.TupleStoreConfiguration;
import org.bboxdb.storage.entity.TupleStoreName;
import org.bboxdb.storage.util.EnvironmentHelper;
import org.bboxdb.test.BBoxDBTestEnvironment;
import org.bboxdb.test.BBoxDBTestHelper;
import org.bboxdb.test.distribution.RedistributionTestHelper;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.mockito.Mockito;

public class TestClientRouting extends BBoxDBTestEnvironment {

	/**
	 * The name of the test group and the test table
	 */
	private static final String TEST_GROUP = "clientrouting";
	private static final String TABLE = TEST_GROUP + "_table";

	/**
	 * The tuple is always stored in the left region of a split
	 */
	private static final Hyperrectangle BOX = new Hyperrectangle(1d, 2d, 1d, 2d);

	/**
	 * The regions of the sent packages
	 */
	private final List<Set<Long>> sentRegions = Collections.synchronizedList(new ArrayList<>());

	private KDtreeSpacePartitioner spacePartitioner;

	private DistributionRegion region;

	private BBoxDBClient client;

	/**
	 * An operation of the client
	 */
	@FunctionalInterface
	private interface ClientOperation {
		OperationFuture execute() throws Exception;
	}

	@Before
	public void before() throws Exception {
		EnvironmentHelper.resetTestEnvironment();

		// Late membership events of previous tests would remove the instances of this test
		BBoxDBTestHelper.registerFakeInstance(2);
		BBoxDBTestHelper.processZookeeperEvents(new CountDownLatch(0)).await();

		final DistributionGroupConfiguration configuration = DistributionGroupConfigurationBuilder
				.create(2)
				.withReplicationFactor((short) 1)
				.withPlacementStrategy(DummyResourceAllocator.class.getName(), "")
				.build();

		ZookeeperClientFactory.getZookeeperClient().getDistributionGroupAdapter()
			.createDistributionGroup(TEST_GROUP, configuration);

		ZookeeperClientFactory.getZookeeperClient().getTupleStoreAdapter()
			.writeTuplestoreConfiguration(new TupleStoreName(TABLE), new TupleStoreConfiguration());

		spacePartitioner = (KDtreeSpacePartitioner) SpacePartitionerCache.getInstance()
				.getSpacePartitionerForGroupName(TEST_GROUP);
		region = spacePartitioner.getRootNode();

		while(region.getSystems().isEmpty()) {
			Thread.sleep(10);
		}

		client = new BBoxDBClient(getConnection());
	}

	/**
	 * The region is split after the first execution. The retry has to use the new region.
	 */
	@Test(timeout=60000)
	public void testRetryWithCurrentRouting() throws Exception {
		testOperation(100, () -> client.put(TABLE, new Tuple("1", BOX, "abc".getBytes())));
		testOperation(100, () -> client.delete(TABLE, "1", 1, BOX));
		testOperation(50, () -> client.queryKey(TABLE, "1"));
		testOperation(50, () -> client.queryRectangle(TABLE, BOX, new ArrayList<>()));
		testOperation(25, () -> client.queryRectangleAndTime(TABLE, BOX, 1));
		testOperation(25, () -> client.queryVersionTime(TABLE, 1));
		testOperation(12, () -> client.queryInsertedTime(TABLE, 1));
		testOperation(12, () -> client.querySpatialJoin(List.of(TABLE, TABLE), BOX, new ArrayList<>()));
	}

	/**
	 * The server is registered with a loopback address, but the connection uses the 
	 * external address of the system
	 */
	@Test(timeout=60000)
	public void testServerWithLoopbackAddress() throws Exception {
		final BBoxDBInstance instance = new BBoxDBInstance("127.0.0.1:50599");
		RedistributionTestHelper.moveRegion(region, instance);

		final InetSocketAddress serverAddress 
			= new BBoxDBConnection(instance.getInetSocketAddress()).getServerAddress();

		final RoutingHeader routingHeader = RoutingHeaderHelper.getRoutingHeaderForLocalSystem(
				TABLE, BOX, false, serverAddress, false, EnumSet.noneOf(DistributionRegionHandlingFlag.class));

		Assert.assertEquals(instance, routingHeader.getRoutingHop().getDistributedInstance());
		Assert.assertEquals(Set.of(region.getRegionId()), 
				routingHeader.getRoutingHop().getDistributionRegions().keySet());

		// Another server on the same system
		final InetSocketAddress otherServer = new InetSocketAddress(serverAddress.getAddress(), 50598);
		Assert.assertEquals(0, getHops(otherServer));

		// A server on another system
		Assert.assertEquals(0, getHops(new InetSocketAddress("192.0.2.1", 50599)));
	}

	/**
	 * Get the number of hops for the given server
	 */
	private int getHops(final InetSocketAddress serverAddress) throws Exception {
		return RoutingHeaderHelper.getRoutingHeaderForLocalSystem(TABLE, BOX, true, serverAddress, 
				false, EnumSet.noneOf(DistributionRegionHandlingFlag.class)).getHopCount();
	}

	/**
	 * Execute the operation, the first execution fails because the region is split
	 */
	private void testOperation(final double splitPosition, final ClientOperation operation) throws Exception {
		sentRegions.clear();
		final DistributionRegion oldRegion = region;
		this.nextSplitPosition = splitPosition;

		final OperationFuture future = operation.execute();
		future.waitForCompletion();

		Assert.assertFalse(future.isFailed());
		Assert.assertEquals(2, sentRegions.size());
		Assert.assertTrue(sentRegions.get(0).contains(oldRegion.getRegionId()));
		Assert.assertFalse("Old routing is used", sentRegions.get(1).contains(oldRegion.getRegionId()));
		Assert.assertTrue(sentRegions.get(1).contains(region.getRegionId()));
	}

	private double nextSplitPosition;

	/**
	 * Get a connection to the instance that stores the region
	 */
	private BBoxDBConnection getConnection() {
		final ServiceState serviceState = new ServiceState();
		final AtomicInteger sequenceNumber = new AtomicInteger();

		final BBoxDBConnection connection = Mockito.mock(BBoxDBConnection.class);
		Mockito.when(connection.getServerAddress()).thenReturn(region.getSystems().get(0).getInetSocketAddress());
		Mockito.when(connection.getConnectionState()).thenReturn(serviceState);
		Mockito.when(connection.isConnected()).thenReturn(true);
		Mockito.when(connection.getBboxDBClient()).thenReturn(Mockito.mock(BBoxDBClient.class));
		Mockito.when(connection.getNextSequenceNumber()).thenAnswer(i -> (short) sequenceNumber.incrementAndGet());

		Mockito.doAnswer(i -> {
			final NetworkRequestPacket packet = i.getArgument(0);
			final NetworkOperationFuture future = i.getArgument(1);

			sentRegions.add(packet.getRoutingHeader().getRoutingHop().getDistributionRegions().keySet());

			if(sentRegions.size() == 1) {
				splitRegion();
				future.setFailedState();
			} else {
				future.setOperationResult(new ArrayList<>());
			}

			future.fireCompleteEvent();
			return null;
		}).when(connection).sendPackageToServer(Mockito.any(), Mockito.any());

		return connection;
	}

	/**
	 * Split the region and continue with the left child
	 */
	private void splitRegion() throws Exception {
		spacePartitioner.splitNode(region, nextSplitPosition);
		spacePartitioner.splitComplete(region, region.getDirectChildren());
		spacePartitioner.waitUntilNodeStateIs(region, DistributionRegionState.SPLIT);

		region = region.getDirectChildren().stream()
				.filter(r -> r.getConveringBox().intersects(BOX))
				.findFirst()
				.orElseThrow(() -> new IllegalStateException("No region for " + BOX));
	}
}
