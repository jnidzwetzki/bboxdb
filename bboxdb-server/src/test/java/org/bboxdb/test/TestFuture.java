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

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.function.Supplier;

import org.bboxdb.commons.StacktraceHelper;
import org.bboxdb.network.client.future.client.EmptyResultFuture;
import org.bboxdb.network.client.future.client.FutureRetryPolicy;
import org.bboxdb.network.client.future.client.OperationFuture;
import org.bboxdb.network.client.future.client.OperationFutureImpl;
import org.bboxdb.network.client.future.network.NetworkOperationFuture;
import org.bboxdb.network.client.future.network.NetworkOperationFutureImpl;
import org.bboxdb.network.packets.NetworkRequestPacket;
import org.junit.Assert;
import org.junit.Test;
import org.mockito.Mockito;

public class TestFuture {

	/**
	 * Get the retries for the test
	 */
	private final static int RETRIES_IN_TEST = 5;	
	
	/**
	 * The message of the exception that is thrown by a retry
	 */
	private final static String RETRY_ERROR = "Exception in retry";
	
	/**
	 * The result of a successful operation
	 */
	private final static String RESULT = "result";
	
	@Test(timeout=60000)
	public void testNoRetry1() throws InterruptedException {
		final NetworkOperationFutureImpl networkFuture = getFailingNetworkFuture();

		final OperationFutureImpl<Boolean> future = new OperationFutureImpl<>(() -> Arrays.asList(networkFuture),
				FutureRetryPolicy.RETRY_POLICY_NONE);

		future.waitForCompletion();
		Assert.assertTrue(future.isDone());
		Assert.assertTrue(future.isFailed());
		Assert.assertEquals(1, networkFuture.getExecutions());
	}

	@Test(timeout=60000)
	public void testNoRetry2() throws InterruptedException {
		final NetworkOperationFuture networkFuture1 = getFailingNetworkFuture();
		final NetworkOperationFuture networkFuture2 = getReadyNetworkFuture();

		final Supplier<List<NetworkOperationFuture>> supplier
			= () -> (Arrays.asList(networkFuture1, networkFuture2));

		final OperationFutureImpl<Boolean> future = new OperationFutureImpl<>(supplier,
				FutureRetryPolicy.RETRY_POLICY_NONE);

		future.waitForCompletion();
		Assert.assertTrue(future.isDone());
		Assert.assertTrue(future.isFailed());
		Assert.assertEquals(1, networkFuture1.getExecutions());
		Assert.assertEquals(1, networkFuture2.getExecutions());
	}

	@Test(timeout=60000)
	public void testOneRetry1() throws InterruptedException {
		final NetworkOperationFutureImpl networkFuture = getFailingNetworkFuture();

		final OperationFutureImpl<Boolean> future = new OperationFutureImpl<>(() -> Arrays.asList(networkFuture),
				FutureRetryPolicy.RETRY_POLICY_ONE_FUTURE);

		future.waitForCompletion();
		Assert.assertTrue(future.isDone());
		Assert.assertTrue(future.isFailed());
		Assert.assertEquals(networkFuture.getTotalRetries() + 1, networkFuture.getExecutions());
	}

	@Test(timeout=60000)
	public void testOneRetry2() throws InterruptedException {
		final NetworkOperationFutureImpl networkFuture1 = getFailingNetworkFuture();
		final NetworkOperationFutureImpl networkFuture2 = getReadyNetworkFuture();

		final Supplier<List<NetworkOperationFuture>> supplier
			= () -> (Arrays.asList(networkFuture1, networkFuture2));

		final OperationFutureImpl<Boolean> future = new OperationFutureImpl<>(supplier,
				FutureRetryPolicy.RETRY_POLICY_ONE_FUTURE);

		future.waitForCompletion();
		Assert.assertTrue(future.isDone());
		Assert.assertTrue(future.isFailed());
		Assert.assertEquals(networkFuture1.getTotalRetries() + 1, networkFuture1.getExecutions());
		Assert.assertEquals(1, networkFuture2.getExecutions());
	}


	@Test(timeout=60000)
	public void testAllRetry1() throws InterruptedException {
		final NetworkOperationFutureImpl networkFuture = getFailingNetworkFuture();

		final Supplier<List<NetworkOperationFuture>> supplier
		= () -> (Arrays.asList(networkFuture));
		
		final AtomicInteger errorCalls = new AtomicInteger(0);
		final Consumer<OperationFuture> errorConsumer = new Consumer<OperationFuture>() {

			@Override
			public void accept(OperationFuture c) {
				errorCalls.incrementAndGet();
			}
		};
		
		final AtomicInteger successCalls = new AtomicInteger(0);
		final Consumer<OperationFuture> sucessConsumer = new Consumer<OperationFuture>() {

			@Override
			public void accept(OperationFuture c) {
				System.out.println(StacktraceHelper.getFormatedStacktrace());
				successCalls.incrementAndGet();
			}
		};

		final OperationFutureImpl<Boolean> future = new OperationFutureImpl<>(supplier,
				FutureRetryPolicy.RETRY_POLICY_ALL_FUTURES, 
				Arrays.asList(sucessConsumer), Arrays.asList(errorConsumer));

		future.waitForCompletion();
		Assert.assertTrue(future.isDone());
		Assert.assertTrue(future.isFailed());
		Assert.assertEquals(networkFuture.getTotalRetries() + 1, networkFuture.getExecutions());
		Assert.assertEquals(1, errorCalls.get());
		Assert.assertEquals(0, successCalls.get());
	}
	
	@Test(timeout=60000)
	public void testAllRetry3() throws InterruptedException {
		final NetworkOperationFutureImpl networkFuture = getFailingNetworkFuture();

		final Supplier<List<NetworkOperationFuture>> supplier
		= () -> (Arrays.asList(networkFuture));
		
		final AtomicInteger errorCalls = new AtomicInteger(0);
		final Consumer<OperationFuture> errorConsumer = new Consumer<OperationFuture>() {

			@Override
			public void accept(OperationFuture c) {
				errorCalls.incrementAndGet();
			}
		};
		
		final AtomicInteger successCalls = new AtomicInteger(0);
		final Consumer<OperationFuture> sucessConsumer = new Consumer<OperationFuture>() {

			@Override
			public void accept(OperationFuture c) {
				System.out.println(StacktraceHelper.getFormatedStacktrace());
				successCalls.incrementAndGet();
			}
		};

		final OperationFutureImpl<Boolean> future = new OperationFutureImpl<>(supplier,
				FutureRetryPolicy.RETRY_POLICY_ALL_FUTURES);

		future.waitForCompletion();
		
		// Register late
		future.addSuccessCallbackConsumer(sucessConsumer);
		future.addFailureCallbackConsumer(errorConsumer);
		
		Assert.assertTrue(future.isDone());
		Assert.assertTrue(future.isFailed());
		Assert.assertEquals(networkFuture.getTotalRetries() + 1, networkFuture.getExecutions());
		Assert.assertEquals(1, errorCalls.get());
		Assert.assertEquals(0, successCalls.get());
	}

	@Test(timeout=60000)
	public void testAllRetry2() throws InterruptedException {
		final NetworkOperationFutureImpl networkFuture1 = getFailingNetworkFuture();
		final NetworkOperationFutureImpl networkFuture2 = getReadyNetworkFuture();

		final Supplier<List<NetworkOperationFuture>> supplier
			= () -> (Arrays.asList(networkFuture1, networkFuture2));

		final OperationFutureImpl<Boolean> future = new OperationFutureImpl<>(supplier,
				FutureRetryPolicy.RETRY_POLICY_ALL_FUTURES);

		future.waitForCompletion();
		Assert.assertTrue(future.isDone());
		Assert.assertTrue(future.isFailed());

		final int totalRetries = networkFuture1.getTotalRetries() + 1;

		final int executions1 = networkFuture1.getExecutions();
		final int executions2 = networkFuture2.getExecutions();

		Assert.assertTrue(executions1 == totalRetries || executions2 == totalRetries);
	}

	/**
	 * Two futures of the first execution fail. The futures have to be executed only once again, 
	 * and the second execution must not be canceled by another one.
	 */
	@Test(timeout=60000)
	public void testAllRetryTwoFailures() throws InterruptedException {
		final AtomicInteger executions = new AtomicInteger();
		final NetworkOperationFutureImpl runningFuture = new NetworkOperationFutureImpl(
				BBoxDBTestHelper.MOCKED_CONNECTION, () -> null) {

			@Override
			public void execute() {
				// The result is received later
			}
		};

		final Supplier<List<NetworkOperationFuture>> supplier = () -> {
			if(executions.incrementAndGet() == 1) {
				return Arrays.asList(getFailingNetworkFuture(), getFailingNetworkFuture());
			}

			return Arrays.asList(runningFuture);
		};

		final OperationFutureImpl<Boolean> future = new OperationFutureImpl<>(supplier,
				FutureRetryPolicy.RETRY_POLICY_ALL_FUTURES);

		// A further execution would be started 200 ms after the failures
		Thread.sleep(1000);
		Assert.assertEquals(2, executions.get());
		Assert.assertEquals(2, future.getNeededExecutions());

		runningFuture.fireCompleteEvent();
		future.waitForCompletion();
		Assert.assertFalse(future.isFailed());
	}

	@Test(timeout=60000)
	public void testAllSuccess() throws InterruptedException {
		final NetworkOperationFutureImpl networkFuture = getReadyNetworkFuture();

		final Supplier<List<NetworkOperationFuture>> supplier
		= () -> (Arrays.asList(networkFuture));
		
		final AtomicInteger errorCalls = new AtomicInteger(0);
		final Consumer<OperationFuture> errorConsumer = new Consumer<OperationFuture>() {

			@Override
			public void accept(OperationFuture c) {
				errorCalls.incrementAndGet();
			}
		};
		
		final AtomicInteger successCalls = new AtomicInteger(0);
		final Consumer<OperationFuture> sucessConsumer = new Consumer<OperationFuture>() {

			@Override
			public void accept(OperationFuture c) {
				System.out.println(StacktraceHelper.getFormatedStacktrace());
				successCalls.incrementAndGet();
			}
		};

		final OperationFutureImpl<Boolean> future = new OperationFutureImpl<>(supplier,
				FutureRetryPolicy.RETRY_POLICY_ALL_FUTURES);

		future.waitForCompletion();
		
		// Register late
		future.addSuccessCallbackConsumer(sucessConsumer);
		future.addFailureCallbackConsumer(errorConsumer);
		
		Assert.assertTrue(future.isDone());
		Assert.assertFalse(future.isFailed());
		Assert.assertEquals(0, errorCalls.get());
		Assert.assertEquals(1, successCalls.get());
	}
	
	/**
	 * The failure callback is only called once, even if several futures fail
	 */
	@Test(timeout=60000)
	public void testCallbacksOfFailedOperation1() throws InterruptedException {
		assertOnlyOneFailureCallback(FutureRetryPolicy.RETRY_POLICY_NONE, 
				getFailingNetworkFuture(), getFailingNetworkFuture(), getFailingNetworkFuture());
		assertOnlyOneFailureCallback(FutureRetryPolicy.RETRY_POLICY_ONE_FUTURE, 
				getFailingNetworkFuture(), getFailingNetworkFuture());
		assertOnlyOneFailureCallback(FutureRetryPolicy.RETRY_POLICY_ALL_FUTURES, 
				getFailingNetworkFuture(), getFailingNetworkFuture());
	}
	
	/**
	 * The success callback is not called when only some of the futures are successful
	 */
	@Test(timeout=60000)
	public void testCallbacksOfFailedOperation2() throws InterruptedException {
		assertOnlyOneFailureCallback(FutureRetryPolicy.RETRY_POLICY_NONE, 
				getFailingNetworkFuture(), getReadyNetworkFuture());
		assertOnlyOneFailureCallback(FutureRetryPolicy.RETRY_POLICY_NONE, 
				getReadyNetworkFuture(), getFailingNetworkFuture());
	}
	
	/**
	 * The operation fails when the futures of the retry can not be created
	 */
	@Test(timeout=60000)
	public void testExceptionInRetry1() throws InterruptedException {
		final AtomicInteger executions = new AtomicInteger();
		
		assertRetryFails(FutureRetryPolicy.RETRY_POLICY_ALL_FUTURES, () -> {
			if(executions.incrementAndGet() > 1) {
				throw new IllegalStateException(RETRY_ERROR);
			}
			
			return Arrays.asList(getFailingNetworkFuture(), getReadyNetworkFuture());
		});
		
		Assert.assertEquals(2, executions.get());
	}
	
	/**
	 * The operation fails when the package of the retry can not be created
	 */
	@Test(timeout=60000)
	public void testExceptionInRetry2() throws InterruptedException {
		for(final FutureRetryPolicy retryPolicy : Arrays.asList(
				FutureRetryPolicy.RETRY_POLICY_ONE_FUTURE, FutureRetryPolicy.RETRY_POLICY_ALL_FUTURES)) {
			
			final AtomicInteger executions = new AtomicInteger();
			
			final NetworkOperationFutureImpl networkFuture = new NetworkOperationFutureImpl(
					BBoxDBTestHelper.MOCKED_CONNECTION, () -> {
						if(executions.incrementAndGet() > 1) {
							throw new IllegalStateException(RETRY_ERROR);
						}
						
						return null;
					}) {
				
				@Override
				public void execute() {
					super.execute();
					setFailedState();
					fireCompleteEvent();
				}
			};
			
			assertRetryFails(retryPolicy, () -> Arrays.asList(networkFuture, getReadyNetworkFuture()));
			Assert.assertEquals(2, executions.get());
		}
	}
	
	/**
	 * The operation is finished and keeps the result, even if a callback throws an exception
	 */
	@Test(timeout=60000)
	public void testExceptionInCallback() throws InterruptedException {
		final AtomicInteger executions = new AtomicInteger();
		final AtomicInteger errorCalls = new AtomicInteger();
		
		final Supplier<List<NetworkOperationFuture>> supplier = () -> Arrays.asList(
				executions.incrementAndGet() == 1 ? getFailingNetworkFuture() : getReadyNetworkFuture());
		
		final OperationFutureImpl<Boolean> future = new OperationFutureImpl<>(supplier, 
				FutureRetryPolicy.RETRY_POLICY_ALL_FUTURES, 
				Arrays.asList(f -> { throw new IllegalStateException("Exception in callback"); }),
				Arrays.asList(f -> errorCalls.incrementAndGet()));
		
		future.waitForCompletion();
		
		Assert.assertTrue(future.isDone());
		Assert.assertFalse(future.isFailed());
		Assert.assertEquals(2, executions.get());
		
		// The scheduler has only one thread, wait until the retry is completely processed
		new OperationFutureImpl<>(() -> Arrays.asList(getFailingNetworkFuture()), 
				FutureRetryPolicy.RETRY_POLICY_ALL_FUTURES).waitForCompletion();
		
		Assert.assertFalse(future.isFailed());
		Assert.assertEquals(0, errorCalls.get());
	}
	
	/**
	 * The result is requested before the operation is executed again
	 */
	@Test(timeout=60000)
	public void testGetDuringRetry() throws InterruptedException {
		final OperationFutureImpl<String> future = new OperationFutureImpl<>(getSupplierWithOneFailure());
		Assert.assertEquals(RESULT, future.get(0));
		Assert.assertEquals(2, future.getNeededExecutions());
		
		final EmptyResultFuture emptyResultFuture = new EmptyResultFuture(getSupplierWithOneFailure());
		Assert.assertTrue(emptyResultFuture.get(0));
		
		// All executions fail
		final EmptyResultFuture failedFuture = new EmptyResultFuture(
				() -> Arrays.asList(getFailingNetworkFuture()));
		Assert.assertFalse(failedFuture.get(0));
	}
	
	/**
	 * The result can be accessed by the callbacks
	 */
	@Test(timeout=60000)
	public void testGetInCallback() throws InterruptedException {
		final List<String> results = Collections.synchronizedList(new ArrayList<>());
		final List<Consumer<OperationFuture>> callbacks = Arrays.asList(f -> {
			try {
				results.add((String) ((OperationFutureImpl<?>) f).get(0));
			} catch (InterruptedException e) {
				Thread.currentThread().interrupt();
			}
		});
		
		final OperationFutureImpl<String> future = new OperationFutureImpl<>(getSupplierWithOneFailure(), 
				FutureRetryPolicy.RETRY_POLICY_ALL_FUTURES, callbacks, new ArrayList<>());
		
		future.waitForCompletion();
		Assert.assertEquals(Arrays.asList(RESULT), results);
	}
	
	/**
	 * Only the first execution of the operation fails
	 */
	private static Supplier<List<NetworkOperationFuture>> getSupplierWithOneFailure() {
		final AtomicInteger executions = new AtomicInteger();
		
		return () -> {
			if(executions.incrementAndGet() == 1) {
				return Arrays.asList(getFailingNetworkFuture());
			}
			
			final NetworkOperationFuture readyFuture = getReadyNetworkFuture();
			readyFuture.setOperationResult(RESULT);
			return Arrays.asList(readyFuture);
		};
	}
	
	/**
	 * Execute an operation whose retry throws an exception
	 */
	private static void assertRetryFails(final FutureRetryPolicy retryPolicy, 
			final Supplier<List<NetworkOperationFuture>> supplier) throws InterruptedException {
		
		final AtomicInteger successCalls = new AtomicInteger();
		final AtomicInteger errorCalls = new AtomicInteger();
		
		final OperationFutureImpl<Boolean> future = new OperationFutureImpl<>(supplier, retryPolicy, 
				Arrays.asList(f -> successCalls.incrementAndGet()), 
				Arrays.asList(f -> errorCalls.incrementAndGet()));
		
		future.waitForCompletion();
		
		Assert.assertTrue(future.isDone());
		Assert.assertTrue(future.isFailed());
		Assert.assertTrue(future.getAllMessages(), future.getAllMessages().contains(RETRY_ERROR));
		Assert.assertTrue(future.getAffectedRegionIDs().isEmpty());
		Assert.assertEquals(1, errorCalls.get());
		Assert.assertEquals(0, successCalls.get());
	}
	
	/**
	 * Only queries that are known by the server have to be canceled
	 */
	@Test(timeout=60000)
	public void testCancel() {
		// The query is still processed, it is only canceled once
		final NetworkOperationFutureImpl runningFuture = getQueryFuture();
		Assert.assertFalse(runningFuture.tryToCancel());
		runningFuture.execute();
		Assert.assertTrue(runningFuture.tryToCancel());
		Assert.assertFalse(runningFuture.tryToCancel());
		
		// The server waits until the next page is requested
		final NetworkOperationFutureImpl pagedFuture = getQueryFuture();
		pagedFuture.execute();
		pagedFuture.setCompleteResult(false);
		pagedFuture.fireCompleteEvent();
		Assert.assertTrue(pagedFuture.tryToCancel());
		
		// All tuples are sent
		final NetworkOperationFutureImpl completeFuture = getQueryFuture();
		completeFuture.execute();
		completeFuture.setCompleteResult(true);
		completeFuture.fireCompleteEvent();
		Assert.assertFalse(completeFuture.tryToCancel());
		
		// The query is failed and will be executed again
		final NetworkOperationFutureImpl failedFuture = getQueryFuture();
		failedFuture.setErrorCallback(f -> true);
		failedFuture.execute();
		failedFuture.setFailedState();
		failedFuture.fireCompleteEvent();
		Assert.assertFalse(failedFuture.tryToCancel());
		failedFuture.execute();
		Assert.assertTrue(failedFuture.tryToCancel());
		
		// Other operations are not canceled
		final NetworkOperationFutureImpl otherFuture = getReadyNetworkFuture();
		otherFuture.execute();
		Assert.assertFalse(otherFuture.tryToCancel());
	}
	
	/**
	 * Get the future of a query
	 */
	private static NetworkOperationFutureImpl getQueryFuture() {
		final NetworkRequestPacket packet = Mockito.mock(NetworkRequestPacket.class);
		Mockito.when(packet.needsToBeCanceled()).thenReturn(true);
		return new NetworkOperationFutureImpl(BBoxDBTestHelper.MOCKED_CONNECTION, () -> packet);
	}
	
	/**
	 * Execute the futures and check the callbacks
	 */
	private static void assertOnlyOneFailureCallback(final FutureRetryPolicy retryPolicy, 
			final NetworkOperationFuture... futures) throws InterruptedException {
		
		final AtomicInteger successCalls = new AtomicInteger(0);
		final AtomicInteger errorCalls = new AtomicInteger(0);
		final List<Consumer<OperationFuture>> successCallbacks = new ArrayList<>();
		final List<Consumer<OperationFuture>> failureCallbacks = new ArrayList<>();
		successCallbacks.add(f -> successCalls.incrementAndGet());
		failureCallbacks.add(f -> errorCalls.incrementAndGet());
		
		final OperationFutureImpl<Boolean> future = new OperationFutureImpl<>(() -> Arrays.asList(futures), 
				retryPolicy, successCallbacks, failureCallbacks);
		
		future.waitForCompletion();
		
		Assert.assertTrue(future.isFailed());
		Assert.assertEquals(1, errorCalls.get());
		Assert.assertEquals(0, successCalls.get());
	}
	
	/**
	 * Get a failing network future
	 *
	 * @return
	 */
	public static NetworkOperationFutureImpl getFailingNetworkFuture() {
		final Supplier<NetworkRequestPacket> supplier = () -> (null);

		final NetworkOperationFutureImpl resultFuture = 
				new NetworkOperationFutureImpl(BBoxDBTestHelper.MOCKED_CONNECTION, supplier) {
			
			public void execute() {
				super.execute();
				setFailedState();
				fireCompleteEvent();
			};
		};
		
		resultFuture.setTotalRetries(RETRIES_IN_TEST);
		
		return resultFuture;
	}

	/**
	 * Get a new network future
	 *
	 * @return
	 */
	public static NetworkOperationFutureImpl getReadyNetworkFuture() {
		final Supplier<NetworkRequestPacket> supplier = () -> (null);

		final NetworkOperationFutureImpl resultFuture = 
				new NetworkOperationFutureImpl(BBoxDBTestHelper.MOCKED_CONNECTION, supplier) {
			
			public void execute() {
				super.execute();
				fireCompleteEvent();
			};
		};
		
		resultFuture.setTotalRetries(RETRIES_IN_TEST);
		
		return resultFuture;
	}
}
