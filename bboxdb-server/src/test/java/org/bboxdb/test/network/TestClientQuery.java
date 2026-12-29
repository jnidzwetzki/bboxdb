/*******************************************************************************
 *
 *    Copyright (C) 2015-2026 the BBoxDB project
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

import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CountDownLatch;

import org.bboxdb.commons.math.Hyperrectangle;
import org.bboxdb.distribution.membership.BBoxDBInstance;
import org.bboxdb.distribution.partitioner.DistributionRegionState;
import org.bboxdb.distribution.partitioner.SpacePartitionerCache;
import org.bboxdb.distribution.region.DistributionRegion;
import org.bboxdb.distribution.zookeeper.ZookeeperClientFactory;
import org.bboxdb.misc.BBoxDBException;
import org.bboxdb.network.NetworkPackageDecoder;
import org.bboxdb.network.packets.request.CancelRequest;
import org.bboxdb.network.packets.response.MultipleTupleEndResponse;
import org.bboxdb.network.routing.DistributionRegionHandlingFlag;
import org.bboxdb.network.routing.RoutingHeader;
import org.bboxdb.network.routing.RoutingHop;
import org.bboxdb.network.server.connection.ClientConnectionHandler;
import org.bboxdb.network.server.connection.handler.request.CancelRequestHandler;
import org.bboxdb.network.server.connection.lock.LockManager;
import org.bboxdb.network.server.query.ClientQuery;
import org.bboxdb.network.server.query.KeyClientQuery;
import org.bboxdb.network.server.query.QueryClosedException;
import org.bboxdb.network.server.query.StreamClientQuery;
import org.bboxdb.query.queryprocessor.operator.FullTablescanOperator;
import org.bboxdb.storage.StorageManagerException;
import org.bboxdb.storage.entity.DistributionGroupConfigurationBuilder;
import org.bboxdb.storage.entity.Tuple;
import org.bboxdb.storage.entity.TupleStoreConfiguration;
import org.bboxdb.storage.entity.TupleStoreName;
import org.bboxdb.storage.tuplestore.manager.TupleStoreManager;
import org.bboxdb.storage.tuplestore.manager.TupleStoreManagerRegistry;
import org.bboxdb.storage.util.EnvironmentHelper;
import org.bboxdb.test.BBoxDBTestEnvironment;
import org.bboxdb.test.BBoxDBTestHelper;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.mockito.ArgumentMatchers;
import org.mockito.Mockito;

public class TestClientQuery extends BBoxDBTestEnvironment {

	/**
	 * The name of the test group
	 */
	private static final String TEST_GROUP = "clientquery";

	/**
	 * The name of the test table
	 */
	private static final TupleStoreName TABLE = new TupleStoreName(TEST_GROUP + "_table");

	/**
	 * The storage registry
	 */
	private TupleStoreManagerRegistry registry;

	/**
	 * The connection handler
	 */
	private ClientConnectionHandler connectionHandler;

	/**
	 * The root region of the test group
	 */
	private DistributionRegion rootRegion;

	@Before
	public void before() throws Exception {
		EnvironmentHelper.resetTestEnvironment();

		BBoxDBTestHelper.recreateDistributionGroup(null, TEST_GROUP,
				DistributionGroupConfigurationBuilder.create(2).withReplicationFactor((short) 0).build(), 1);

		ZookeeperClientFactory.getZookeeperClient().getTupleStoreAdapter()
			.writeTuplestoreConfiguration(TABLE, new TupleStoreConfiguration());

		registry = Mockito.spy(new TupleStoreManagerRegistry());
		registry.init();

		connectionHandler = Mockito.mock(ClientConnectionHandler.class);
		Mockito.when(connectionHandler.getStorageRegistry()).thenReturn(registry);

		rootRegion = SpacePartitionerCache.getInstance()
				.getSpacePartitionerForGroupName(TEST_GROUP).getRootNode();
		
		// Late events would remove the local region
		BBoxDBTestHelper.processZookeeperEvents(new CountDownLatch(0)).await();
		registerLocalRegion(0);

		registry.createTableIfNotExist(TABLE.cloneWithDifferntRegionId(0), new TupleStoreConfiguration())
			.put(new Tuple("key", new Hyperrectangle(1d, 1d, 1d, 1d), "value".getBytes()));
	}

	@After
	public void after() {
		if(registry != null) {
			registry.shutdown();
		}
	}

	/**
	 * The requested region is stored on this node
	 */
	@Test(timeout=60000)
	public void testCompleteResult() throws Exception {
		for(final ClientQuery query : Arrays.asList(getStreamQuery(0), getKeyQuery(0))) {
			Mockito.clearInvocations(connectionHandler);
			query.fetchAndSendNextTuples((short) 1);

			Assert.assertEquals(1, query.getTotalSendTuples());
			Assert.assertTrue(query.isQueryDone());
			Mockito.verify(connectionHandler).writeResultPackage(
					ArgumentMatchers.isA(MultipleTupleEndResponse.class));
		}
	}

	/**
	 * Two regions are stored on this node, only the requested regions are read
	 */
	@Test(timeout=60000)
	public void testOnlyRequestedRegionsAreRead() throws Exception {
		createChildRegions();
		rootRegion.setState(DistributionRegionState.SPLIT);

		Assert.assertEquals(1, getNumberOfTuples(getStreamQuery(1)));
		Assert.assertEquals(2, getNumberOfTuples(getStreamQuery(2)));
		Assert.assertEquals(3, getNumberOfTuples(getStreamQuery(1, 2)));

		Assert.assertEquals(1, getNumberOfTuples(getKeyQuery(1)));
		Assert.assertEquals(0, getNumberOfTuples(getKeyQuery(2)));

		// All regions are read when the package is not routed
		Assert.assertEquals(4, getNumberOfTuples(new StreamClientQuery(m -> new FullTablescanOperator(m.get(0)), 
				false, (short) 0, connectionHandler, (short) 1, Arrays.asList(TABLE), new RoutingHeader(false))));
	}

	/**
	 * A region is filled by a split or a merge. The query has to fail, 
	 * instead of returning an incomplete result.
	 */
	@Test(timeout=60000)
	public void testIncompleteRegionsAreNotRead() throws Exception {
		createChildRegions();
		rootRegion.setSystems(Arrays.asList(ZookeeperClientFactory.getLocalInstanceName()));

		// The children are filled by the split
		rootRegion.setState(DistributionRegionState.SPLITTING);
		Assert.assertEquals(1, getNumberOfTuples(getStreamQuery(0)));
		Assert.assertEquals(1, getNumberOfTuples(getKeyQuery(0)));
		assertQueriesFail(1);
		assertQueriesFail(2);

		// The parent is filled by the merge
		rootRegion.setState(DistributionRegionState.MERGING_PARENT);
		rootRegion.getDirectChildren().forEach(c -> c.setState(DistributionRegionState.MERGING_CHILDREN));
		Assert.assertEquals(3, getNumberOfTuples(getStreamQuery(1, 2)));
		Assert.assertEquals(1, getNumberOfTuples(getKeyQuery(1, 2)));
		assertQueriesFail(0);
	}

	/**
	 * Both queries on the region have to fail
	 */
	private void assertQueriesFail(final long region) {
		Assert.assertThrows(BBoxDBException.class, () -> getNumberOfTuples(getStreamQuery(region)));
		Assert.assertThrows(BBoxDBException.class, () -> getNumberOfTuples(getKeyQuery(region)));
	}

	/**
	 * Create the child regions 1 (one tuple) and 2 (two tuples)
	 */
	private void createChildRegions() throws Exception {
		for(int regionId = 1; regionId <= 2; regionId++) {
			final DistributionRegion child = new DistributionRegion(TEST_GROUP, rootRegion, 
					rootRegion.getConveringBox(), regionId);
			child.setState(DistributionRegionState.ACTIVE);
			rootRegion.addChildren(regionId, child);
			registerLocalRegion(regionId);

			final TupleStoreManager manager = registry.createTableIfNotExist(
					TABLE.cloneWithDifferntRegionId(regionId), new TupleStoreConfiguration());

			for(int i = 0; i < regionId; i++) {
				final String key = regionId == 1 ? "key" : "key" + (i + 2);
				manager.put(new Tuple(key, new Hyperrectangle(1d, 1d, 1d, 1d), "value".getBytes()));
			}
		}
	}

	/**
	 * Execute the query and get the number of sent tuples
	 */
	private static long getNumberOfTuples(final ClientQuery query) throws Exception {
		query.fetchAndSendNextTuples((short) 1);
		Assert.assertTrue(query.isQueryDone());
		return query.getTotalSendTuples();
	}

	/**
	 * Region 5 is requested by the client, but it is not stored on this node (e.g., after a split)
	 */
	@Test(timeout=60000)
	public void testRequestedRegionIsMissing() {
		Assert.assertThrows(BBoxDBException.class, () -> getStreamQuery(0, 5));
		Assert.assertThrows(BBoxDBException.class, () -> getKeyQuery(0, 5));
	}

	/**
	 * The region can not be read, the query has to fail instead of returning an incomplete result
	 */
	@Test(timeout=60000)
	public void testRegionIsNotReadable() throws Exception {
		Mockito.doThrow(new StorageManagerException("Test exception"))
			.when(registry).getTupleStoreManager(Mockito.any());

		final ClientQuery query = getStreamQuery(0);
		Assert.assertThrows(BBoxDBException.class, () -> query.fetchAndSendNextTuples((short) 1));
		Mockito.verify(connectionHandler, Mockito.never()).writeResultPackage(
				ArgumentMatchers.isA(MultipleTupleEndResponse.class));

		Assert.assertThrows(BBoxDBException.class, () -> getKeyQuery(0));
	}

	/**
	 * The table is closed (e.g., the region was split) while the query is reading it
	 */
	@Test(timeout=60000)
	public void testTableIsClosedDuringQuery() throws Exception {
		final TupleStoreManager manager = registry.getTupleStoreManager(TABLE.cloneWithDifferntRegionId(0));
		manager.put(new Tuple("key2", new Hyperrectangle(1d, 1d, 1d, 1d), "value".getBytes()));

		// Close the table after the first tuple is sent
		Mockito.doAnswer(i -> {
			manager.shutdown();
			return null;
		}).when(connectionHandler).writeResultTuple(Mockito.anyShort(), Mockito.any(), Mockito.anyBoolean());

		final ClientQuery query = getStreamQuery(0);
		Assert.assertThrows(IllegalStateException.class, () -> query.fetchAndSendNextTuples((short) 1));
		Assert.assertEquals(1, query.getTotalSendTuples());
		Mockito.verify(connectionHandler, Mockito.never()).writeResultPackage(
				ArgumentMatchers.isA(MultipleTupleEndResponse.class));

		Assert.assertThrows(StorageManagerException.class, () -> manager.getVersionsForTuple("key"));
	}

	/**
	 * The query is canceled while it reads the table
	 */
	@Test(timeout=60000)
	public void testQueryIsClosedDuringRead() throws Exception {
		registry.getTupleStoreManager(TABLE.cloneWithDifferntRegionId(0))
			.put(new Tuple("key2", new Hyperrectangle(1d, 1d, 1d, 1d), "value".getBytes()));

		final ClientQuery query = getStreamQuery(0);

		// Close the query in another thread after the first tuple is sent
		Mockito.doAnswer(i -> {
			final Thread thread = new Thread(() -> query.close());
			thread.start();
			thread.join();
			return null;
		}).when(connectionHandler).writeResultTuple(Mockito.anyShort(), Mockito.any(), Mockito.anyBoolean());

		Assert.assertThrows(QueryClosedException.class, () -> query.fetchAndSendNextTuples((short) 1));
		Assert.assertEquals(1, query.getTotalSendTuples());
		Assert.assertTrue(query.isQueryDone());
		Mockito.verify(connectionHandler, Mockito.never()).writeResultPackage(
				ArgumentMatchers.isA(MultipleTupleEndResponse.class));
	}

	/**
	 * A canceled query is removed, otherwise it would count as running query
	 */
	@Test(timeout=60000)
	public void testCanceledQueryIsRemoved() throws Exception {
		final ClientQuery query = Mockito.mock(ClientQuery.class);
		final Map<Short, ClientQuery> activeQueries = new HashMap<>();
		activeQueries.put((short) 5, query);

		Mockito.when(connectionHandler.getActiveQueries()).thenReturn(activeQueries);
		Mockito.when(connectionHandler.getLockManager()).thenReturn(new LockManager());

		final ByteArrayOutputStream outputStream = new ByteArrayOutputStream();
		new CancelRequest((short) 6, (short) 5).writeToOutputStream(outputStream);
		final ByteBuffer encodedPackage = NetworkPackageDecoder.encapsulateBytes(outputStream.toByteArray());

		new CancelRequestHandler().handleRequest(encodedPackage, (short) 6, connectionHandler);

		Mockito.verify(query).close();
		Assert.assertTrue(activeQueries.isEmpty());
	}

	/**
	 * Store the region on this node
	 */
	private static void registerLocalRegion(final long regionId) throws Exception {
		SpacePartitionerCache.getInstance()
			.getSpacePartitionerForGroupName(TEST_GROUP)
			.getDistributionRegionIdMapper()
			.addMapping(regionId, Hyperrectangle.FULL_SPACE);
	}

	/**
	 * Build a query that reads the complete table
	 */
	private ClientQuery getStreamQuery(final long... regions) throws BBoxDBException {
		return new StreamClientQuery(m -> new FullTablescanOperator(m.get(0)), false, (short) 0,
				connectionHandler, (short) 1, Arrays.asList(TABLE), getRoutingHeader(regions));
	}

	/**
	 * Build a query for a key
	 */
	private ClientQuery getKeyQuery(final long... regions) throws BBoxDBException {
		return new KeyClientQuery("key", false, (short) 0, connectionHandler, (short) 1,
				TABLE, getRoutingHeader(regions));
	}

	/**
	 * Build a routing header that requests the given regions
	 */
	private static RoutingHeader getRoutingHeader(final long... regions) {
		final Map<Long, EnumSet<DistributionRegionHandlingFlag>> regionMap = new HashMap<>();

		for(final long region : regions) {
			regionMap.put(region, EnumSet.noneOf(DistributionRegionHandlingFlag.class));
		}

		final BBoxDBInstance instance = ZookeeperClientFactory.getLocalInstanceName();
		return new RoutingHeader((short) 0, Arrays.asList(new RoutingHop(instance, regionMap)));
	}
}
