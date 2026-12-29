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
package org.bboxdb.test;

import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

import org.bboxdb.network.client.future.client.OperationFutureImpl;
import org.bboxdb.network.client.future.network.NetworkOperationFuture;
import org.bboxdb.network.client.future.network.NetworkOperationFutureImpl;
import org.bboxdb.network.client.future.network.NetworkOperationFutureMultiImpl;
import org.junit.Assert;
import org.junit.Test;
import org.mockito.Mockito;

public class TestMultiFuture {

	@Test(timeout=60000)
	public void testTwoNotFailed() throws InterruptedException {
		final NetworkOperationFuture future1 = Mockito.mock(NetworkOperationFuture.class);
		Mockito.when(future1.isFailed()).thenReturn(false);
		Mockito.when(future1.isDone()).thenReturn(true);
		
		final NetworkOperationFuture future2 = Mockito.mock(NetworkOperationFuture.class);
		Mockito.when(future2.isFailed()).thenReturn(false);
		Mockito.when(future2.isDone()).thenReturn(true);
		
		// One Future
		final NetworkOperationFutureMultiImpl multiFuture1 = new NetworkOperationFutureMultiImpl(
				Arrays.asList(future1));
		
		Assert.assertTrue(multiFuture1.isDone());
		Assert.assertFalse(multiFuture1.isFailed());
		
		// Two futures
		final NetworkOperationFutureMultiImpl multiFuture2 = new NetworkOperationFutureMultiImpl(
				Arrays.asList(future1, future2));
		
		Assert.assertTrue(multiFuture2.isDone());
		Assert.assertFalse(multiFuture2.isFailed());
	}
	
	@Test(timeout=60000)
	public void testTwoFailed() throws InterruptedException {
		final NetworkOperationFuture future1 = Mockito.mock(NetworkOperationFuture.class);
		Mockito.when(future1.isFailed()).thenReturn(false);
		Mockito.when(future1.isDone()).thenReturn(true);
		
		final NetworkOperationFuture future2 = Mockito.mock(NetworkOperationFuture.class);
		Mockito.when(future2.isFailed()).thenReturn(true);
		Mockito.when(future2.isDone()).thenReturn(true);
		
		// One Future
		final NetworkOperationFutureMultiImpl multiFuture1 = new NetworkOperationFutureMultiImpl(
				Arrays.asList(future1));
		
		Assert.assertTrue(multiFuture1.isDone());
		Assert.assertFalse(multiFuture1.isFailed());
		
		final NetworkOperationFutureMultiImpl multiFuture11 = new NetworkOperationFutureMultiImpl(
				Arrays.asList(future2));
		
		Assert.assertTrue(multiFuture11.isDone());
		Assert.assertTrue(multiFuture11.isFailed());
		
		// Two futures
		final NetworkOperationFutureMultiImpl multiFuture2 = new NetworkOperationFutureMultiImpl(
				Arrays.asList(future1, future2));
		
		// Only one future needs to be successful
		Assert.assertTrue(multiFuture2.isDone());
		Assert.assertFalse(multiFuture2.isFailed());
		
		final NetworkOperationFutureMultiImpl multiFuture3 = new NetworkOperationFutureMultiImpl(
				Arrays.asList(future2, future2));
		
		Assert.assertTrue(multiFuture3.isDone());
		Assert.assertTrue(multiFuture3.isFailed());
	}
	
	@Test(timeout=60000)
	public void testSuccessCallback() throws InterruptedException {
		final NetworkOperationFutureImpl future1 = new NetworkOperationFutureImpl(null, null);
		final NetworkOperationFutureImpl future2 = new NetworkOperationFutureImpl(null, null);

		final NetworkOperationFutureMultiImpl multiFuture2 = new NetworkOperationFutureMultiImpl(
				Arrays.asList(future1, future2));
		
		final CountDownLatch latch = new CountDownLatch(1);
		
		multiFuture2.setDoneCallback((c) -> {
			if(c == future1) {
				latch.countDown();
			}
		});
		
		Assert.assertFalse(multiFuture2.isDone());
		future1.fireCompleteEvent();
		Assert.assertTrue(multiFuture2.isDone());

		latch.await();
	}
	
	/**
	 * Both replicates answer the operation, the callbacks must only be executed once
	 */
	@Test(timeout=60000)
	public void testTwoSuccessful() throws InterruptedException {
		final NetworkOperationFutureImpl future1 = getPendingNetworkFuture();
		final NetworkOperationFutureImpl future2 = getPendingNetworkFuture();
		
		final OperationFutureImpl<Boolean> future = new OperationFutureImpl<>(
				() -> Arrays.asList(new NetworkOperationFutureMultiImpl(Arrays.asList(future1, future2))));
		
		final AtomicInteger successCallbacks = new AtomicInteger(0);
		future.addSuccessCallbackConsumer(c -> successCallbacks.incrementAndGet());
		
		future1.fireCompleteEvent();
		future2.fireCompleteEvent();
		future.waitForCompletion();
		
		Assert.assertFalse(future.isFailed());
		Assert.assertEquals(1, successCallbacks.get());
	}
	
	/**
	 * One replicate fails, after another replicate has answered the operation
	 */
	@Test(timeout=60000)
	public void testFailureAfterSuccess() throws InterruptedException {
		final NetworkOperationFutureImpl future1 = getPendingNetworkFuture();
		final NetworkOperationFutureImpl future2 = getPendingNetworkFuture();
		
		final OperationFutureImpl<Boolean> future = new OperationFutureImpl<>(
				() -> Arrays.asList(new NetworkOperationFutureMultiImpl(Arrays.asList(future1, future2))));
		
		final AtomicInteger successCallbacks = new AtomicInteger(0);
		final AtomicInteger failureCallbacks = new AtomicInteger(0);
		future.addSuccessCallbackConsumer(c -> successCallbacks.incrementAndGet());
		future.addFailureCallbackConsumer(c -> failureCallbacks.incrementAndGet());
		
		future1.fireCompleteEvent();
		future.waitForCompletion();
		Assert.assertFalse(future.isFailed());
		
		future2.setFailedState();
		Assert.assertFalse(future.isFailed());
		
		future2.fireCompleteEvent();
		Assert.assertFalse(future.isFailed());
		Assert.assertEquals(1, successCallbacks.get());
		Assert.assertEquals(0, failureCallbacks.get());
	}
	
	/**
	 * A failed operation has to be re-executed, even when the failed 
	 * network future is wrapped in a multi future
	 */
	@Test(timeout=60000)
	public void testRetryAfterFailure() throws InterruptedException {
		final AtomicInteger executions = new AtomicInteger(0);
		
		final Supplier<List<NetworkOperationFuture>> supplier = () -> {
			final boolean firstExecution = executions.getAndIncrement() == 0;
			
			return Arrays.asList(new NetworkOperationFutureMultiImpl(Arrays.asList(
					firstExecution ? TestFuture.getFailingNetworkFuture() : TestFuture.getReadyNetworkFuture())));
		};
		
		final OperationFutureImpl<Boolean> future = new OperationFutureImpl<>(supplier);
		
		future.waitForCompletion();
		Assert.assertTrue(future.isDone());
		Assert.assertFalse(future.isFailed());
		Assert.assertEquals(2, future.getNeededExecutions());
		Assert.assertEquals(2, executions.get());
	}
	
	/**
	 * The re-execution has to work, when the futures of other 
	 * regions are still pending
	 */
	@Test(timeout=60000)
	public void testRetryWithPendingFuture() throws InterruptedException {
		final AtomicInteger executions = new AtomicInteger(0);
		
		final Supplier<List<NetworkOperationFuture>> supplier = () -> {
			final boolean firstExecution = executions.getAndIncrement() == 0;
			
			return Arrays.asList(
				new NetworkOperationFutureMultiImpl(Arrays.asList(
					firstExecution ? getPendingNetworkFuture() : TestFuture.getReadyNetworkFuture())),
				new NetworkOperationFutureMultiImpl(Arrays.asList(
					firstExecution ? TestFuture.getFailingNetworkFuture() : TestFuture.getReadyNetworkFuture())));
		};
		
		final OperationFutureImpl<Boolean> future = new OperationFutureImpl<>(supplier);
		
		future.waitForCompletion();
		Assert.assertFalse(future.isFailed());
		Assert.assertEquals(2, future.getNeededExecutions());
	}
	
	/**
	 * The operation has to fail, when all retries are failing
	 */
	@Test(timeout=60000)
	public void testAllRetriesFailed() throws InterruptedException {
		final OperationFutureImpl<Boolean> future = new OperationFutureImpl<>(
				() -> Arrays.asList(new NetworkOperationFutureMultiImpl(Arrays.asList(
						TestFuture.getFailingNetworkFuture(), TestFuture.getFailingNetworkFuture()))));
		
		future.waitForCompletion();
		Assert.assertTrue(future.isDone());
		Assert.assertTrue(future.isFailed());
		
		final int totalRetries = TestFuture.getFailingNetworkFuture().getTotalRetries();
		Assert.assertEquals(totalRetries + 1, future.getNeededExecutions());
	}
	
	/**
	 * One failed replicate should not lead to a re-execution, 
	 * when another replicate is able to answer the operation
	 */
	@Test(timeout=60000)
	public void testOneReplicateFailed() throws InterruptedException {
		final NetworkOperationFutureImpl pendingFuture = getPendingNetworkFuture();
		final NetworkOperationFutureImpl failingFuture = TestFuture.getFailingNetworkFuture();
		
		final OperationFutureImpl<Boolean> future = new OperationFutureImpl<>(
				() -> Arrays.asList(new NetworkOperationFutureMultiImpl(
						Arrays.asList(failingFuture, pendingFuture))));
		
		Assert.assertFalse(future.isDone());
		pendingFuture.fireCompleteEvent();
		
		future.waitForCompletion();
		Assert.assertFalse(future.isFailed());
		Assert.assertEquals(1, future.getNeededExecutions());
		Assert.assertEquals(1, failingFuture.getExecutions());
	}
	
	/**
	 * Get a network future that does not complete on its own
	 * @return
	 */
	private static NetworkOperationFutureImpl getPendingNetworkFuture() {
		return new NetworkOperationFutureImpl(BBoxDBTestHelper.MOCKED_CONNECTION, () -> null);
	}
	
}
