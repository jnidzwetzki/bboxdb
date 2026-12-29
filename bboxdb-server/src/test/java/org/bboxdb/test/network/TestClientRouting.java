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
import org.bboxdb.network.client.future.client.ReadRepair;
import org.bboxdb.network.client.future.network.NetworkOperationFuture;
import org.bboxdb.network.packets.NetworkRequestPacket;
import org.bboxdb.network.routing.DistributionRegionHandlingFlag;
import org.bboxdb.network.routing.RoutingHeader;
import org.bboxdb.query.ContinuousQueryPlan;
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
	 * The routing of an operation can not be determined. In this case, no sequence number must 
	 * be generated, because it would never be released.
	 */
	@Test(timeout=60000)
	public void testUnknownRouting() throws Exception {
		final String unknownTable = "unknowngroup_table";
		final Tuple tuple = new Tuple("1", BOX, "abc".getBytes());

		// The server does not store the region
		final BBoxDBConnection connection = getConnection();
		Mockito.when(connection.getServerAddress()).thenReturn(new InetSocketAddress("192.0.2.1", 50599));
		final BBoxDBClient otherClient = new BBoxDBClient(connection);

		final ContinuousQueryPlan queryPlan = Mockito.mock(ContinuousQueryPlan.class);
		Mockito.when(queryPlan.getStreamTable()).thenReturn(TABLE);
		Mockito.when(queryPlan.getQueryRange()).thenReturn(BOX);

		assertUnknownRouting(() -> otherClient.put(TABLE, tuple));
		assertUnknownRouting(() -> otherClient.queryRectangle(TABLE, BOX, new ArrayList<>()));
		assertUnknownRouting(() -> otherClient.queryRectangleAndTime(TABLE, BOX, 1));
		assertUnknownRouting(() -> otherClient.queryContinuous(queryPlan));
		assertUnknownRouting(() -> otherClient.queryVersionTime(unknownTable, 1));
		assertUnknownRouting(() -> otherClient.lockTuple(unknownTable, tuple, false));

		Mockito.verify(connection, Mockito.never()).getNextSequenceNumber();
	}

	/**
	 * The operation fails with a message
	 */
	private static void assertUnknownRouting(final ClientOperation operation) {
		final IllegalStateException exception = Assert.assertThrows(IllegalStateException.class, 
				() -> operation.execute());
		Assert.assertTrue(exception.getMessage(), exception.getMessage().contains("routing"));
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
	 * Both regions are stored on two servers. The result of a server is only compared
	 * with the tuples of the regions that are requested from this server.
	 */
	@Test(timeout=60000)
	public void testReadRepair() throws Exception {
		final DistributionRegion parent = region;
		nextSplitPosition = 50;
		splitRegion();

		final long left = region.getRegionId();
		final long right = parent.getDirectChildren().stream()
				.mapToLong(DistributionRegion::getRegionId)
				.filter(r -> r != left)
				.findFirst()
				.getAsLong();

		final BBoxDBInstance instance1 = new BBoxDBInstance("192.0.2.1:50599");
		final BBoxDBInstance instance2 = new BBoxDBInstance("192.0.2.2:50599");

		for(final DistributionRegion child : parent.getDirectChildren()) {
			RedistributionTestHelper.moveRegion(child, instance1, instance2);
		}

		final Tuple leftTuple = new Tuple("1", BOX, "abc".getBytes());
		final Tuple leftTuple2 = new Tuple("2", BOX, "abc".getBytes());
		final Tuple rightTuple = new Tuple("3", new Hyperrectangle(60d, 61d, 1d, 2d), "abc".getBytes());

		final BBoxDBConnection connection1 = getReadRepairConnection(instance1);
		final BBoxDBConnection connection2 = getReadRepairConnection(instance2);

		// Both regions are read from the same server
		new ReadRepair(TABLE, List.of(
				getReadyFuture(connection1, left, leftTuple), 
				getReadyFuture(connection1, right, rightTuple)))
			.performReadRepair(List.of(leftTuple, rightTuple));

		// Each region is read from another server
		new ReadRepair(TABLE, List.of(
				getReadyFuture(connection1, left, leftTuple), 
				getReadyFuture(connection2, right, rightTuple)))
			.performReadRepair(List.of(leftTuple, rightTuple));

		Mockito.verify(connection1.getBboxDBClient(), Mockito.never())
			.insertTuple(Mockito.any(), Mockito.any(), Mockito.any(RoutingHeader.class));
		Mockito.verify(connection2.getBboxDBClient(), Mockito.never())
			.insertTuple(Mockito.any(), Mockito.any(), Mockito.any(RoutingHeader.class));

		// The second server has not stored all tuples of the region
		new ReadRepair(TABLE, List.of(
				getReadyFuture(connection1, left, leftTuple, leftTuple2), 
				getReadyFuture(connection2, left, leftTuple)))
			.performReadRepair(List.of(leftTuple, leftTuple2));

		Mockito.verify(connection1.getBboxDBClient(), Mockito.never())
			.insertTuple(Mockito.any(), Mockito.any(), Mockito.any(RoutingHeader.class));
		Mockito.verify(connection2.getBboxDBClient())
			.insertTuple(Mockito.any(), Mockito.any(), Mockito.any(RoutingHeader.class));
		Mockito.verify(connection2.getBboxDBClient())
			.insertTuple(Mockito.eq(TABLE), Mockito.eq(leftTuple2), Mockito.any(RoutingHeader.class));
	}

	/**
	 * The first server does not store the region of the first tuple, the remaining tuples have to be repaired
	 */
	@Test(timeout=60000)
	public void testReadRepairWithTupleOfOtherServer() throws Exception {
		final DistributionRegion parent = region;
		nextSplitPosition = 50;
		splitRegion();

		final BBoxDBInstance instance1 = new BBoxDBInstance("192.0.2.1:50599");
		final BBoxDBInstance instance2 = new BBoxDBInstance("192.0.2.2:50599");
		final DistributionRegion right = parent.getDirectChildren().stream()
				.filter(r -> ! r.equals(region))
				.findFirst()
				.get();

		RedistributionTestHelper.moveRegion(region, instance1, instance2);
		RedistributionTestHelper.moveRegion(right, instance2);

		final Tuple rightTuple = new Tuple("1", new Hyperrectangle(60d, 61d, 1d, 2d), "abc".getBytes());
		final Tuple leftTuple = new Tuple("2", BOX, "abc".getBytes());

		final BBoxDBConnection connection1 = getReadRepairConnection(instance1);
		final BBoxDBConnection connection2 = getReadRepairConnection(instance2);

		new ReadRepair(TABLE, List.of(
				getReadyFuture(connection1, region.getRegionId()), 
				getReadyFuture(connection2, region.getRegionId(), leftTuple),
				getReadyFuture(connection2, right.getRegionId(), rightTuple)))
			.performReadRepair(List.of(rightTuple, leftTuple));

		Mockito.verify(connection1.getBboxDBClient())
			.insertTuple(Mockito.any(), Mockito.any(), Mockito.any(RoutingHeader.class));
		Mockito.verify(connection1.getBboxDBClient())
			.insertTuple(Mockito.eq(TABLE), Mockito.eq(leftTuple), Mockito.any(RoutingHeader.class));
		Mockito.verify(connection2.getBboxDBClient(), Mockito.never())
			.insertTuple(Mockito.any(), Mockito.any(), Mockito.any(RoutingHeader.class));
	}

	/**
	 * Get a connection to the given instance
	 */
	private static BBoxDBConnection getReadRepairConnection(final BBoxDBInstance instance) {
		final BBoxDBClient repairClient = Mockito.mock(BBoxDBClient.class);
		final BBoxDBConnection connection = Mockito.mock(BBoxDBConnection.class);
		Mockito.when(connection.getServerAddress()).thenReturn(instance.getInetSocketAddress());
		Mockito.when(connection.getBboxDBClient()).thenReturn(repairClient);
		return connection;
	}

	/**
	 * Get the result of a query that has read the given region
	 */
	private static NetworkOperationFuture getReadyFuture(final BBoxDBConnection connection, 
			final long regionId, final Tuple... tuples) throws Exception {
		final NetworkOperationFuture future = Mockito.mock(NetworkOperationFuture.class);
		Mockito.when(future.getConnection()).thenReturn(connection);
		Mockito.when(future.getAffectedRegionIDs()).thenReturn(Set.of(regionId));
		Mockito.when(future.get(true)).thenReturn(List.of(tuples));
		return future;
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
