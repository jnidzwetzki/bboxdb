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
package org.bboxdb.network.server.connection.handler.query;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.EnumSet;
import java.util.List;
import java.util.Map.Entry;

import org.bboxdb.commons.math.Hyperrectangle;
import org.bboxdb.distribution.partitioner.regionsplit.RedistributionReadHelper;
import org.bboxdb.misc.BBoxDBException;
import org.bboxdb.network.packets.PacketEncodeException;
import org.bboxdb.network.packets.request.QueryHyperrectangleRequest;
import org.bboxdb.network.packets.response.ErrorResponse;
import org.bboxdb.network.routing.DistributionRegionHandlingFlag;
import org.bboxdb.network.routing.RoutingHeader;
import org.bboxdb.network.server.connection.ClientConnectionHandler;
import org.bboxdb.network.server.query.ErrorMessages;
import org.bboxdb.network.server.query.QueryHelper;
import org.bboxdb.network.server.query.StreamClientQuery;
import org.bboxdb.query.filter.UserDefinedFilterDefinition;
import org.bboxdb.query.queryprocessor.OperatorTreeBuilder;
import org.bboxdb.query.queryprocessor.operator.Operator;
import org.bboxdb.query.queryprocessor.operator.SpatialIndexReadOperator;
import org.bboxdb.query.queryprocessor.operator.UserDefinedFiltersOperator;
import org.bboxdb.storage.StorageManagerException;
import org.bboxdb.storage.entity.TupleStoreName;
import org.bboxdb.storage.tuplestore.manager.TupleStoreManager;
import org.bboxdb.storage.tuplestore.manager.TupleStoreManagerRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class HandleBoundingBoxQuery implements QueryHandler {

	/**
	 * The Logger
	 */
	private final static Logger logger = LoggerFactory.getLogger(HandleBoundingBoxQuery.class);


	@Override
	/**
	 * Handle a bounding box query
	 */
	public void handleQuery(final ByteBuffer encodedPackage,
			final short packageSequence, final ClientConnectionHandler clientConnectionHandler)
					throws IOException, PacketEncodeException {

		try {
			if(clientConnectionHandler.getActiveQueries().containsKey(packageSequence)) {
				logger.error("Query sequence {} is already known, please close old query first", packageSequence);
				return;
			}

			final QueryHyperrectangleRequest queryRequest = QueryHyperrectangleRequest.decodeTuple(encodedPackage);
			final TupleStoreName requestTable = queryRequest.getTable();

			if(! QueryHelper.handleNonExstingTable(requestTable, packageSequence, clientConnectionHandler)) {
				return;
			}

			prepareRedistributionRead(queryRequest, clientConnectionHandler.getStorageRegistry());

			final List<UserDefinedFilterDefinition> udfs = queryRequest.getUdfs();
			
			final OperatorTreeBuilder operatorTreeBuilder = new OperatorTreeBuilder() {

				@Override
				public Operator buildOperatorTree(final List<TupleStoreManager> storageManager) {

					if(storageManager.size() != 1) {
						throw new IllegalArgumentException("This operator tree needs 1 storage manager");
					}

					final Hyperrectangle boundingBox = queryRequest.getBoundingBox();
					final Operator indexReadOperator = new SpatialIndexReadOperator(
							storageManager.get(0), boundingBox);

					// Add the user defined filter operator
					if(! udfs.isEmpty()) {
						try {
							return new UserDefinedFiltersOperator(udfs, indexReadOperator);
						} catch (Exception e) {
							throw new IllegalArgumentException("Unable to load user defined filter", e);
						}
					} else {
						return indexReadOperator;
					}
				}
			};

			final StreamClientQuery clientQuery = new StreamClientQuery(operatorTreeBuilder, queryRequest.isPagingEnabled(),
					queryRequest.getTuplesPerPage(), clientConnectionHandler, packageSequence, Arrays.asList(requestTable),
					queryRequest.getRoutingHeader());

			clientConnectionHandler.getActiveQueries().put(packageSequence, clientQuery);
			clientConnectionHandler.sendNextResultsForQuery(packageSequence, packageSequence);
		} catch (PacketEncodeException | BBoxDBException | StorageManagerException e) {
			logger.warn("Got exception while handling query", e);
			clientConnectionHandler.writeResultPackage(new ErrorResponse(packageSequence, ErrorMessages.ERROR_EXCEPTION));
		} catch (InterruptedException e) {
			Thread.currentThread().interrupt();
			clientConnectionHandler.writeResultPackage(new ErrorResponse(packageSequence, ErrorMessages.ERROR_EXCEPTION));
		}
	}

	/**
	 * Reject regular writes to all regions that are read by a merge
	 *
	 * @param queryRequest
	 * @param registry
	 * @throws BBoxDBException
	 * @throws StorageManagerException
	 * @throws InterruptedException
	 */
	private void prepareRedistributionRead(final QueryHyperrectangleRequest queryRequest,
			final TupleStoreManagerRegistry registry) throws BBoxDBException, StorageManagerException, InterruptedException {

		final RoutingHeader routingHeader = queryRequest.getRoutingHeader();

		if(! routingHeader.isRoutedPackage() || routingHeader.getHopCount() == 0) {
			return;
		}

		for(final Entry<Long, EnumSet<DistributionRegionHandlingFlag>> region
				: routingHeader.getRoutingHop().getDistributionRegions().entrySet()) {

			if(region.getValue().contains(DistributionRegionHandlingFlag.REDISTRIBUTION_READ)) {
				RedistributionReadHelper.rejectRegularWrites(registry,
						queryRequest.getTable().cloneWithDifferntRegionId(region.getKey()));
			}
		}
	}
}
