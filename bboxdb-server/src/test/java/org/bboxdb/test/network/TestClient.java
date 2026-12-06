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

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;

import org.bboxdb.network.client.connection.BBoxDBConnection;
import org.bboxdb.network.client.future.network.NetworkOperationFutureImpl;
import org.bboxdb.network.packets.request.KeepAliveRequest;
import org.junit.Assert;
import org.junit.Test;
import org.mockito.Mockito;

public class TestClient {

	/**
	 * Test the settle requests method
	 */
	@Test(timeout=10000)
	public void testSettleRequests1() {
		final BBoxDBConnection client = Mockito.spy(BBoxDBConnection.class);
		client.settlePendingCalls(1000);
		Mockito.verify(client, Mockito.atLeast(1)).getInFlightCalls();
	}
	
	/**
	 * Test the settle requests method 2
	 */
	@Test(timeout=10000)
	public void testSettleRequests2() {
		final BBoxDBConnection client = Mockito.spy(BBoxDBConnection.class);
		Mockito.when(client.getInFlightCalls()).thenReturn(10);
		client.settlePendingCalls(1000);
		Mockito.verify(client, Mockito.atLeast(1)).getInFlightCalls();
	}
	
	/**
	 * Test misc methods
	 */
	@Test(timeout=10000)
	public void testMisc() {
		final BBoxDBConnection bBoxDBConnection = new BBoxDBConnection();
		bBoxDBConnection.setMaxInFlightCalls((short) 1000);
		Assert.assertEquals(1000, bBoxDBConnection.getMaxInFlightCalls());
	}
	
	/**
	 * Terminate a connection that was never opened
	 */
	@Test(timeout=10000)
	public void testTerminateUnopenedConnection() {
		final BBoxDBConnection connection = new BBoxDBConnection();
		connection.terminateConnection();
		Assert.assertTrue(connection.getConnectionState().isInTerminatedState());
		Assert.assertFalse(connection.isConnected());
	}
	
	/**
	 * The first package is sent to a server that is not reachable
	 */
	@Test(timeout=60000)
	public void testSendToUnreachableServer() throws IOException {
		final int unusedPort;
		
		try(final ServerSocket serverSocket = new ServerSocket(0)) {
			unusedPort = serverSocket.getLocalPort();
		}
		
		final BBoxDBConnection connection = new BBoxDBConnection(
				new InetSocketAddress("localhost", unusedPort));
		
		final NetworkOperationFutureImpl future = new NetworkOperationFutureImpl(connection, 
				() -> new KeepAliveRequest(connection.getNextSequenceNumber()));
		
		future.execute();
		
		Assert.assertTrue(future.isDone());
		Assert.assertTrue(future.isFailed());
		Assert.assertTrue(connection.getConnectionState().isInFailedState());
		Assert.assertFalse(connection.isConnected());
	}
}
