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
package org.bboxdb.network.client.future.network;

import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.stream.Collectors;

import org.bboxdb.network.client.connection.BBoxDBConnection;
import org.bboxdb.network.client.future.client.FutureErrorCallback;
import org.bboxdb.network.packets.NetworkRequestPacket;

public class NetworkOperationFutureMultiImpl implements NetworkOperationFuture {
	
	/**
	 * The futures
	 */
	private final List<NetworkOperationFuture> futures;
	
	/**
	 * The first completed future
	 */
	private volatile NetworkOperationFuture completeFuture = null;

	/**
	 * The futures that have failed in the current execution
	 */
	private final Set<NetworkOperationFuture> failedFutures = new HashSet<>();

	/**
	 * The original error callback
	 */
	private FutureErrorCallback errorCallback;

	/**
	 * The original success callback
	 */
	private volatile Consumer<NetworkOperationFuture> successCallback;
	
	public NetworkOperationFutureMultiImpl(final List<NetworkOperationFuture> futures) {
		this.futures = futures;
		
		this.futures.forEach(f -> f.setErrorCallback(this::handleErrorCallback));
		this.futures.forEach(f -> f.setDoneCallback(this::handleSuccessCallback));
	}
	
	public boolean handleErrorCallback(final NetworkOperationFuture future) {
		final NetworkOperationFuture readyFuture = this.completeFuture;
		
		if(readyFuture != null) {
			// Ignore the error when the operation is already successful
			return ! readyFuture.isFailed();
		}
		
		if(errorCallback == null) {
			return false;
		}
		
		synchronized (this) {
			failedFutures.add(future);
			
			// Only one future needs to be successful, wait for the remaining ones
			if(failedFutures.size() < futures.size()) {
				return true;
			}
		}
		
		return errorCallback.handleError(future);
	}

	public synchronized void handleSuccessCallback(final NetworkOperationFuture future) {
		// Another replicate has already answered the operation
		if(this.completeFuture != null) {
			return;
		}
		
		this.completeFuture = future;
		
		// Cancel all other operations
		final List<NetworkOperationFuture> futuresToCancel = futures.stream()
			.filter(f -> ! f.equals(completeFuture))
			.collect(Collectors.toList());
		
		for(final NetworkOperationFuture futureToCancel : futuresToCancel) {
			final BBoxDBConnection connection = futureToCancel.getConnection();
			
			if(connection == null || ! futureToCancel.tryToCancel()) {
				continue;
			}
			
			final short requestId = futureToCancel.getRequestId();
			
			connection.getBboxDBClient().cancelRequest(requestId);
		}
		
		if(successCallback != null) {
			successCallback.accept(future);
		}
	}
	
	/* (non-Javadoc)
	 * @see org.bboxdb.network.client.future.NetworkOperationFuture#isDone()
	 */
	@Override
	public boolean isDone() {
		return futures.stream()
			.anyMatch(f -> f.isDone());
	}

	/* (non-Javadoc)
	 * @see org.bboxdb.network.client.future.NetworkOperationFuture#execute()
	 */
	@Override
	public void execute() {
		synchronized (this) {
			failedFutures.clear();
		}
		
		futures.forEach(f -> f.execute());
	}

	/* (non-Javadoc)
	 * @see org.bboxdb.network.client.future.NetworkOperationFuture#get()
	 */
	@Override
	public Object get(final boolean waitForCompletion) throws InterruptedException {
		if(! waitForCompletion) {
			return futures.get(0).get(waitForCompletion);
		}
		
		return getReadyFuture().get(waitForCompletion);
	}

	/**
	 * @return
	 */
	private NetworkOperationFuture getReadyFuture() {
		
		if(completeFuture == null) {
			throw new IllegalStateException("No future is ready");
		}
		
		return completeFuture;
	}

	/* (non-Javadoc)
	 * @see org.bboxdb.network.client.future.NetworkOperationFuture#getRequestId()
	 */
	@Override
	public short getRequestId() {
		 return getReadyFuture().getRequestId();
	}

	/* (non-Javadoc)
	 * @see org.bboxdb.network.client.future.NetworkOperationFuture#setOperationResult(java.lang.Object)
	 */
	@Override
	public void setOperationResult(final Object result) {
		throw new IllegalArgumentException("Unable to set result on multi future");
	}

	/* (non-Javadoc)
	 * @see org.bboxdb.network.client.future.NetworkOperationFuture#isFailed()
	 */
	@Override
	public boolean isFailed() {
		final NetworkOperationFuture readyFuture = this.completeFuture;
		
		if(readyFuture != null) {
			return readyFuture.isFailed();
		}
		
		// Only one future needs to be successful
		return ! futures.isEmpty() && futures.stream()
				.allMatch(f -> f.isFailed());
	}

	/* (non-Javadoc)
	 * @see org.bboxdb.network.client.future.NetworkOperationFuture#setFailedState()
	 */
	@Override
	public void setFailedState() {
		futures.forEach(f -> f.setFailedState());
	}

	/* (non-Javadoc)
	 * @see org.bboxdb.network.client.future.NetworkOperationFuture#fireCompleteEvent()
	 */
	@Override
	public void fireCompleteEvent() {
		throw new IllegalArgumentException("Unable to fireCompleteEvent on multi future");
	}

	/* (non-Javadoc)
	 * @see org.bboxdb.network.client.future.NetworkOperationFuture#getMessage()
	 */
	@Override
	public String getMessage() {
		return getReadyFuture().getMessage();
	}

	/* (non-Javadoc)
	 * @see org.bboxdb.network.client.future.NetworkOperationFuture#setMessage(java.lang.String)
	 */
	@Override
	public void setMessage(String message) {
		throw new IllegalArgumentException("Unable to setMessage on multi future");
	}

	/* (non-Javadoc)
	 * @see org.bboxdb.network.client.future.NetworkOperationFuture#isCompleteResult()
	 */
	@Override
	public boolean isCompleteResult() {
		return getReadyFuture().isCompleteResult();
	}

	/* (non-Javadoc)
	 * @see org.bboxdb.network.client.future.NetworkOperationFuture#setCompleteResult(boolean)
	 */
	@Override
	public void setCompleteResult(boolean complete) {
		throw new IllegalArgumentException("Unable to setCompleteResult on multi future");
	}

	/* (non-Javadoc)
	 * @see org.bboxdb.network.client.future.NetworkOperationFuture#getCompletionTime(java.util.concurrent.TimeUnit)
	 */
	@Override
	public long getCompletionTime(final TimeUnit timeUnit) {
		return getReadyFuture().getCompletionTime(timeUnit);
	}

	/* (non-Javadoc)
	 * @see org.bboxdb.network.client.future.NetworkOperationFuture#getConnection()
	 */
	@Override
	public BBoxDBConnection getConnection() {
		return getReadyFuture().getConnection();
	}

	/* (non-Javadoc)
	 * @see org.bboxdb.network.client.future.NetworkOperationFuture#getTransmittedPackage()
	 */
	@Override
	public NetworkRequestPacket getTransmittedPackage() {
		return getReadyFuture().getTransmittedPackage();
	}

	/* (non-Javadoc)
	 * @see org.bboxdb.network.client.future.NetworkOperationFuture#getMessageWithConnectionName()
	 */
	@Override
	public String getMessageWithConnectionName() {
		return getReadyFuture().getMessageWithConnectionName();
	}

	/* (non-Javadoc)
	 * @see org.bboxdb.network.client.future.NetworkOperationFuture#setErrorCallback(org.bboxdb.network.client.future.FutureErrorCallback)
	 */
	@Override
	public void setErrorCallback(final FutureErrorCallback errorCallback) {
		this.errorCallback = errorCallback;
	}

	/* (non-Javadoc)
	 * @see org.bboxdb.network.client.future.NetworkOperationFuture#setSuccessCallback(java.util.function.Consumer)
	 */
	@Override
	public void setDoneCallback(final Consumer<NetworkOperationFuture> successCallback) {
		this.successCallback = successCallback;
	}

	/* (non-Javadoc)
	 * @see org.bboxdb.network.client.future.NetworkOperationFuture#getExecutions()
	 */
	@Override
	public int getExecutions() {
		return getReadyFuture().getExecutions();
	}
	
	/**
	 * Get the total number of retries before the future fails
	 */
	public int getTotalRetries() {
		return futures.get(0).getTotalRetries();
	}

	@Override
	public boolean tryToCancel() {
		throw new IllegalArgumentException("Unable to cancel multi future, cancel the executed futures");
	}

	@Override
	public Set<Long> getAffectedRegionIDs() {
		final Set<Long> regions = new HashSet<>();
		
		for(final NetworkOperationFuture future : futures) {
			regions.addAll(future.getAffectedRegionIDs());
		}
		
		return regions;
	}

	@Override
	public List<NetworkOperationFuture> getExecutedFutures() {
		return Collections.unmodifiableList(futures);
	}

}
