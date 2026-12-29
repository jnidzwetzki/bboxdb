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
import java.util.Set;

/**
 * The future of an operation that can not be sent, because the needed region is not 
 * available. The execution of this future always fails.
 */
public final class UnavailableRegionFuture extends NetworkOperationFutureImpl {

	/**
	 * The number of retries, the region could become available in the meantime
	 */
	public static final int RETRIES = 10;

	/**
	 * @param message
	 * @param retries - The number of retries until the operation fails
	 */
	public UnavailableRegionFuture(final String message, final int retries) {
		super(null, () -> null);
		setMessage(message);
		setTotalRetries(retries);
	}

	@Override
	public void execute() {
		setFailedState();
		fireCompleteEvent();
	}

	@Override
	public Set<Long> getAffectedRegionIDs() {
		return Collections.emptySet();
	}
}
