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
package org.bboxdb.distribution.partitioner.regionsplit.tuplesink;

import java.util.Arrays;
import java.util.EnumSet;
import java.util.HashMap;

import org.bboxdb.distribution.membership.BBoxDBInstance;
import org.bboxdb.network.client.connection.BBoxDBConnection;
import org.bboxdb.network.client.tools.FixedSizeFutureStore;
import org.bboxdb.network.routing.DistributionRegionHandlingFlag;
import org.bboxdb.network.routing.RoutingHeader;
import org.bboxdb.network.routing.RoutingHop;
import org.bboxdb.storage.StorageManagerException;
import org.bboxdb.storage.entity.Tuple;
import org.bboxdb.storage.entity.TupleStoreName;

public class NetworkTupleSink extends AbstractTupleSink {
	
	/**
	 * The connection to spread data too
	 */
	private final BBoxDBConnection connection;
	
	/**
	 * The tuples are only written to the destination region. The regular routing would 
	 * also write them to the source region, when it is stored on the same system.
	 */
	private final RoutingHeader routingHeader;
	
	/**
	 * The max number of not yet confirmed writes
	 */
	private final static int MAX_PENDING_WRITES = 1000;
	
	/**
	 * The not yet confirmed writes
	 */
	private final FixedSizeFutureStore pendingWrites;
	
	/**
	 * The error message of the first failed write
	 */
	private volatile String writeError = null;

	public NetworkTupleSink(final TupleStoreName tablename, final BBoxDBConnection connection,
			final BBoxDBInstance instance, final long regionId) {
		
		super(tablename);
		this.connection = connection;
		
		final RoutingHop routingHop = new RoutingHop(instance, new HashMap<>());
		routingHop.addRegion(regionId, EnumSet.noneOf(DistributionRegionHandlingFlag.class));
		this.routingHeader = new RoutingHeader((short) 0, Arrays.asList(routingHop));
		
		this.pendingWrites = new FixedSizeFutureStore(MAX_PENDING_WRITES, false);
		this.pendingWrites.addFailedFutureCallback(f -> {
			if(writeError == null) {
				writeError = f.getAllMessages();
			}
		});
	}

	@Override
	public void sinkTuple(final Tuple tuple) throws StorageManagerException {
		sinkedTuples++;
		
		pendingWrites.put(connection.getBboxDBClient().insertTuple(tablename, tuple, routingHeader));
		throwExceptionOnWriteError();
	}
	
	@Override
	public void waitForCompletion() throws StorageManagerException {
		try {
			pendingWrites.waitForCompletion();
		} catch (InterruptedException e) {
			Thread.currentThread().interrupt();
			throw new StorageManagerException(e);
		}
		
		throwExceptionOnWriteError();
	}

	/**
	 * Throw an exception if a write has failed
	 * @throws StorageManagerException
	 */
	private void throwExceptionOnWriteError() throws StorageManagerException {
		if(writeError != null) {
			throw new StorageManagerException("Unable to write tuple to " 
					+ connection.getConnectionName() + ": " + writeError);
		}
	}
}
