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

import java.io.Closeable;
import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.locks.ReentrantLock;

import org.bboxdb.commons.CloseableHelper;
import org.bboxdb.distribution.partitioner.SpacePartitioner;
import org.bboxdb.distribution.partitioner.SpacePartitionerCache;
import org.bboxdb.distribution.region.DistributionRegionIdMapper;
import org.bboxdb.distribution.zookeeper.ZookeeperException;
import org.bboxdb.misc.BBoxDBException;
import org.bboxdb.network.packets.PacketEncodeException;
import org.bboxdb.network.packets.response.MultipleTupleEndResponse;
import org.bboxdb.network.packets.response.MultipleTupleStartResponse;
import org.bboxdb.network.packets.response.PageEndResponse;
import org.bboxdb.network.routing.RoutingHeader;
import org.bboxdb.network.server.connection.ClientConnectionHandler;
import org.bboxdb.query.queryprocessor.OperatorTreeBuilder;
import org.bboxdb.query.queryprocessor.operator.Operator;
import org.bboxdb.storage.StorageManagerException;
import org.bboxdb.storage.entity.MultiTuple;
import org.bboxdb.storage.entity.TupleStoreName;
import org.bboxdb.storage.tuplestore.manager.TupleStoreManager;
import org.bboxdb.storage.tuplestore.manager.TupleStoreManagerRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public final class StreamClientQuery implements Closeable, ClientQuery {

	/**
	 * The query plan to execute
	 */
	protected final OperatorTreeBuilder operatorTreeBuilder;

	/**
	 * The active operator
	 */
	protected Operator activeOperator;

	/**
	 * The current iterator
	 */
	protected Iterator<MultiTuple> activeOperatorIterator;

	/**
	 * Page the result
	 */
	protected final boolean pageResult;

	/**
	 * The amount of tuples per page
	 */
	protected final short tuplesPerPage;

	/**
	 * The local tables to query
	 */
	protected final Map<TupleStoreName, List<TupleStoreName>> localTables;

	/**
	 * The client connection handler
	 */
	protected final ClientConnectionHandler clientConnectionHandler;

	/**
	 * The package sequence of the query
	 */
	protected final short querySequence;

	/**
	 * The total amount of send tuples
	 */
	protected long totalSendTuples;

	/**
	 * The request tables
	 */
	private final List<TupleStoreName> requestTables;

	/**
	 * Has the client requested certain regions?
	 */
	private final boolean routedQuery;

	/**
	 * The requested regions that could be incomplete
	 */
	private final Set<Long> unusedRegions;

	/**
	 * The lock for the active operator
	 */
	private final ReentrantLock operatorLock = new ReentrantLock();

	/**
	 * Is the query closed?
	 */
	private volatile boolean closed = false;

	/**
	 * The Logger
	 */
	private final static Logger logger = LoggerFactory.getLogger(StreamClientQuery.class);

	public StreamClientQuery(final OperatorTreeBuilder operatorTreeBuilder, final boolean pageResult,
			final short tuplesPerPage, final ClientConnectionHandler clientConnectionHandler,
			final short querySequence, final List<TupleStoreName> requestTables,
			final RoutingHeader routingHeader) throws BBoxDBException {

		this.operatorTreeBuilder = operatorTreeBuilder;
		this.pageResult = pageResult;
		this.tuplesPerPage = tuplesPerPage;
		this.clientConnectionHandler = clientConnectionHandler;
		this.querySequence = querySequence;
		this.requestTables = requestTables;
		this.routedQuery = QueryHelper.isRoutedQuery(routingHeader);
		this.unusedRegions = QueryHelper.getUnusedRegions(routingHeader);
		this.localTables = new HashMap<TupleStoreName, List<TupleStoreName>>();

		determineLocalTables(requestTables, routingHeader);

		this.totalSendTuples = 0;
	}

	/**
	 * Determine the local tables
	 * @param requestTables
	 * @param routingHeader
	 * @throws BBoxDBException
	 */
	private void determineLocalTables(final List<TupleStoreName> requestTables,
			final RoutingHeader routingHeader) throws BBoxDBException {

		for(final TupleStoreName requestTable : requestTables) {
			final String fullname = requestTable.getDistributionGroup();

			final SpacePartitioner spacePartitioner = SpacePartitionerCache.getInstance()
					.getSpacePartitionerForGroupName(fullname);

			final DistributionRegionIdMapper regionIdMapper = spacePartitioner.getDistributionRegionIdMapper();

			final List<TupleStoreName> localTablesForTable = QueryHelper.getRequestedTables(
					routingHeader, regionIdMapper.getAllLocalTables(requestTable));

			localTablesForTable.sort((c1, c2) -> c1.compareTo(c2));
			localTables.put(requestTable, localTablesForTable);
		}

		// Check all tables have the same amount of local tables
		int elementSize = -1;
		for(final List<TupleStoreName> elements : localTables.values()) {
			if(elementSize == -1) {
				elementSize = elements.size();
			}

			if(elementSize != elements.size()) {
				throw new IllegalArgumentException("Got invalid element size: " + elementSize + " / " + elements.size());
			}
		}
	}

	/**
	 * Get the number of tables to process
	 * @return
	 */
	private int getNumberOfTablesToProcess() {
		return localTables.get(requestTables.get(0)).size();
	}

	/**
	 * Close the iterator
	 */
	protected void closeIteratorNE() {
		CloseableHelper.closeWithoutException(activeOperator,
				(e) -> logger.warn("Got an exception while closing operator", e));

		activeOperator = null;
		activeOperatorIterator = null;
	}

	/* (non-Javadoc)
	 * @see org.bboxdb.network.server.ClientQuery#fetchAndSendNextTuples(short)
	 */
	@Override
	public void fetchAndSendNextTuples(final short packageSequence)
			throws IOException, PacketEncodeException, BBoxDBException {

		operatorLock.lock();

		try {
			readAndSendNextTuples(packageSequence);
		} finally {
			operatorLock.unlock();

			// The query was closed while the operator was in use
			if(closed) {
				close();
			}
		}
	}

	/**
	 * Read and send the next tuples
	 * @param packageSequence
	 */
	private void readAndSendNextTuples(final short packageSequence)
			throws IOException, PacketEncodeException, BBoxDBException {

		long sendTuplesInThisPage = 0;
		clientConnectionHandler.writeResultPackage(new MultipleTupleStartResponse(packageSequence));

		while(! isDataExhausted()) {

			throwExceptionIfClosed();

			if(activeOperatorIterator == null) {
				setupNewIterator();
			}

			while(activeOperatorIterator.hasNext()) {
				// Handle page end
				if(pageResult == true && sendTuplesInThisPage >= tuplesPerPage) {
					clientConnectionHandler.writeResultPackage(new PageEndResponse(packageSequence));
					clientConnectionHandler.flushPendingCompressionPackages();
					return;
				}

				// Send next tuple
				final MultiTuple tuple = activeOperatorIterator.next();

				clientConnectionHandler.writeResultTuple(packageSequence, tuple, false);
				totalSendTuples++;
				sendTuplesInThisPage++;

				throwExceptionIfClosed();
			}

			closeIteratorNE();
		}

		// All tuples are send
		clientConnectionHandler.writeResultPackage(new MultipleTupleEndResponse(packageSequence));
		clientConnectionHandler.flushPendingCompressionPackages();
	}

	/**
	 * Stop the processing when the query is closed by another thread
	 * @throws QueryClosedException
	 */
	private void throwExceptionIfClosed() throws QueryClosedException {
		if(closed) {
			throw new QueryClosedException("Query " + querySequence + " is closed");
		}
	}

	/**
	 * Is the data if the iterator exhausted?
	 * @return
	 */
	protected boolean isDataExhausted() {
		if(getNumberOfTablesToProcess() > 0) {
			return false;
		}

		if(activeOperatorIterator != null && activeOperatorIterator.hasNext()) {
			return false;
		}

		return true;
	}

	/**
	 * Setup a new iterator with the next local table
	 * @throws BBoxDBException when the table can not be read. The query has to fail
	 * in this case, otherwise the client would treat a partial result as complete
	 */
	private void setupNewIterator() throws BBoxDBException {
		try {
			final List<TupleStoreManager> storageManagers = new ArrayList<>();

			final TupleStoreManagerRegistry storageRegistry = clientConnectionHandler
					.getStorageRegistry();

			for(final TupleStoreName tupleStoreName : requestTables) {
				final TupleStoreName sstableName = localTables.get(tupleStoreName).remove(0);

				if(routedQuery && ! unusedRegions.contains(sstableName.getRegionId().getAsLong())) {
					QueryHelper.checkRegionIsComplete(sstableName);
				}

				final TupleStoreManager storageManager
					= QueryHelper.getTupleStoreManager(storageRegistry, sstableName);

				storageManagers.add(storageManager);
			}

			activeOperator = operatorTreeBuilder.buildOperatorTree(storageManagers);
			activeOperatorIterator = activeOperator.iterator();
		} catch (StorageManagerException | ZookeeperException e) {
			throw new BBoxDBException(e);
		} catch (InterruptedException e) {
			Thread.currentThread().interrupt();
			throw new BBoxDBException(e);
		}
	}

	/* (non-Javadoc)
	 * @see org.bboxdb.network.server.ClientQuery#isQueryDone()
	 */
	@Override
	public boolean isQueryDone() {
		return (activeOperatorIterator == null && getNumberOfTablesToProcess() == 0);
	}

	/* (non-Javadoc)
	 * @see org.bboxdb.network.server.ClientQuery#close()
	 */
	@Override
	public void close() {
		logger.debug("Closing query {} (send {} result tuples)", querySequence, totalSendTuples);
		closed = true;

		// The reading thread closes the operator when the operator is in use
		if(operatorLock.tryLock()) {
			try {
				closeIteratorNE();
			} finally {
				operatorLock.unlock();
			}
		}
	}

	/* (non-Javadoc)
	 * @see org.bboxdb.network.server.ClientQuery#getTotalSendTuples()
	 */
	@Override
	public long getTotalSendTuples() {
		return totalSendTuples;
	}
	

	@Override
	public void maintenanceCallback() {
		// Nothing to do
	}
}