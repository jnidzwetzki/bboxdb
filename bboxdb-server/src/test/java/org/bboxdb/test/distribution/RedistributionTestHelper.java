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
package org.bboxdb.test.distribution;

import java.util.Arrays;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

import org.bboxdb.commons.RejectedException;
import org.bboxdb.commons.math.Hyperrectangle;
import org.bboxdb.distribution.membership.BBoxDBInstance;
import org.bboxdb.distribution.membership.MembershipConnectionService;
import org.bboxdb.distribution.region.DistributionRegion;
import org.bboxdb.distribution.zookeeper.DistributionRegionAdapter;
import org.bboxdb.distribution.zookeeper.ZookeeperClientFactory;
import org.bboxdb.network.client.BBoxDBClient;
import org.bboxdb.network.client.connection.BBoxDBConnection;
import org.bboxdb.network.client.future.client.EmptyResultFuture;
import org.bboxdb.network.client.future.client.FutureRetryPolicy;
import org.bboxdb.network.routing.DistributionRegionHandlingFlag;
import org.bboxdb.network.routing.RoutingHeader;
import org.bboxdb.network.routing.RoutingHop;
import org.bboxdb.network.routing.RoutingHopHelper;
import org.bboxdb.network.server.connection.handler.request.InsertTupleHandler;
import org.bboxdb.storage.entity.Tuple;
import org.bboxdb.storage.entity.TupleStoreName;
import org.bboxdb.storage.tuplestore.manager.TupleStoreManagerRegistry;
import org.bboxdb.test.TestFuture;
import org.mockito.Mockito;

public class RedistributionTestHelper {

	/**
	 * Something that is executed during the redistribution
	 */
	@FunctionalInterface
	public interface RedistributionAction {
		public void run() throws Exception;
	}

	/**
	 * Get a connection service, whose clients execute the action and fail on every insert
	 */
	public static MembershipConnectionService getFailingConnectionService(final RedistributionAction action) {
		final BBoxDBClient client = Mockito.mock(BBoxDBClient.class);

		Mockito.when(client.insertTuple(Mockito.anyString(), Mockito.any(Tuple.class), Mockito.any(RoutingHeader.class)))
			.thenAnswer(i -> {
				action.run();
				return new EmptyResultFuture(() -> Arrays.asList(TestFuture.getFailingNetworkFuture()),
						FutureRetryPolicy.RETRY_POLICY_NONE);
			});

		final BBoxDBConnection connection = Mockito.mock(BBoxDBConnection.class);
		Mockito.when(connection.getBboxDBClient()).thenReturn(client);

		final MembershipConnectionService connectionService = Mockito.mock(MembershipConnectionService.class);
		Mockito.when(connectionService.getConnectionForInstance(Mockito.any())).thenReturn(connection);

		return connectionService;
	}

	/**
	 * Insert the tuple like a client. The current routing is used and the
	 * request is processed by the insert handler of the local instance.
	 */
	public static void insertTuple(final Tuple tuple, final TupleStoreName table,
			final DistributionRegion rootRegion, final TupleStoreManagerRegistry registry) throws RejectedException {

		final RoutingHop localHop = RoutingHopHelper.getRoutingHopsForWrite(rootRegion, tuple.getBoundingBox(),
				EnumSet.noneOf(DistributionRegionHandlingFlag.class))
				.stream()
				.filter(h -> h.getDistributedInstance().socketAddressEquals(ZookeeperClientFactory.getLocalInstanceName()))
				.findAny()
				.orElseThrow(() -> new IllegalStateException("The tuple is not sent to the local instance"));

		new LocalInsertTupleHandler().processInsertPackage(tuple, table, registry, localHop.getDistributionRegions());
	}

	/**
	 * Insert the tuple like a client with an outdated routing, that writes only to the given region
	 */
	public static void insertTupleIntoRegion(final Tuple tuple, final TupleStoreName table,
			final DistributionRegion region, final TupleStoreManagerRegistry registry) throws RejectedException {

		final Map<Long, EnumSet<DistributionRegionHandlingFlag>> regions = new HashMap<>();
		regions.put(region.getRegionId(), EnumSet.noneOf(DistributionRegionHandlingFlag.class));

		new LocalInsertTupleHandler().processInsertPackage(tuple, table, registry, regions);
	}

	/**
	 * Store the region on the given instances
	 */
	public static void moveRegion(final DistributionRegion region, final BBoxDBInstance... instances)
			throws Exception {

		final DistributionRegionAdapter adapter = ZookeeperClientFactory.getZookeeperClient()
				.getDistributionRegionAdapter();

		for(final BBoxDBInstance instance : adapter.getSystemsForDistributionRegion(region)) {
			adapter.deleteSystemFromDistributionRegion(region, instance);
		}

		final Set<BBoxDBInstance> newInstances = new HashSet<>(Arrays.asList(instances));
		adapter.allocateSystemsToRegion(adapter.getZookeeperPathForDistributionRegion(region), newInstances);

		while(! new HashSet<>(region.getSystems()).equals(newInstances)) {
			Thread.sleep(100);
		}
	}

	/**
	 * Build a test tuple
	 */
	public static Tuple buildTuple(final int id) {
		final double pos = id;
		return new Tuple(Integer.toString(id), new Hyperrectangle(pos, pos, pos, pos), "value".getBytes());
	}

	/**
	 * Make the processing of an insert accessible
	 */
	private static class LocalInsertTupleHandler extends InsertTupleHandler {

		@Override
		protected void processInsertPackage(final Tuple tuple, final TupleStoreName requestTable,
				final TupleStoreManagerRegistry storageRegistry,
				final Map<Long, EnumSet<DistributionRegionHandlingFlag>> distributionRegions) throws RejectedException {

			super.processInsertPackage(tuple, requestTable, storageRegistry, distributionRegions);
		}
	}
}
