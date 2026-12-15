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

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.Socket;
import java.util.concurrent.TimeUnit;

import org.bboxdb.network.server.connection.ClientConnectionHandler;
import org.bboxdb.network.server.connection.ClientConnectionRegistry;
import org.bboxdb.network.server.connection.lock.LockManager;
import org.bboxdb.network.server.query.ClientQuery;
import org.bboxdb.storage.tuplestore.manager.TupleStoreManagerRegistry;
import org.junit.Assert;
import org.junit.Test;
import org.mockito.Mockito;

public class TestClientConnectionHandler {

	/**
	 * A failed query has to be removed. Otherwise, a further query with the
	 * same sequence number is ignored
	 */
	@Test(timeout=60000)
	public void testFailedQueryIsRemoved() throws Exception {
		final Socket socket = Mockito.mock(Socket.class);
		Mockito.when(socket.getInputStream()).thenReturn(new ByteArrayInputStream(new byte[0]));
		Mockito.when(socket.getOutputStream()).thenReturn(new ByteArrayOutputStream());

		final ClientConnectionHandler connectionHandler = new ClientConnectionHandler(
				Mockito.mock(TupleStoreManagerRegistry.class), socket,
				Mockito.mock(LockManager.class), Mockito.mock(ClientConnectionRegistry.class));

		final ClientQuery query = Mockito.mock(ClientQuery.class);
		Mockito.doThrow(new IOException("Test exception")).when(query).fetchAndSendNextTuples(Mockito.anyShort());

		final short sequenceNumber = 1;
		connectionHandler.getActiveQueries().put(sequenceNumber, query);
		connectionHandler.sendNextResultsForQuery(sequenceNumber, sequenceNumber);

		connectionHandler.getThreadPool().shutdown();
		Assert.assertTrue(connectionHandler.getThreadPool().awaitTermination(30, TimeUnit.SECONDS));

		Assert.assertTrue(connectionHandler.getActiveQueries().isEmpty());
		Mockito.verify(query).close();
	}
}
