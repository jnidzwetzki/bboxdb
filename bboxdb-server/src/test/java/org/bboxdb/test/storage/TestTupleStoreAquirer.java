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
package org.bboxdb.test.storage;

import java.util.Arrays;

import org.bboxdb.commons.service.ServiceState;
import org.bboxdb.storage.StorageManagerException;
import org.bboxdb.storage.entity.TupleStoreName;
import org.bboxdb.storage.tuplestore.ReadOnlyTupleStore;
import org.bboxdb.storage.tuplestore.manager.TupleStoreAquirer;
import org.bboxdb.storage.tuplestore.manager.TupleStoreManager;
import org.junit.Assert;
import org.junit.Test;
import org.mockito.Mockito;

public class TestTupleStoreAquirer {

	/**
	 * When one storage can not be acquired, the already acquired storages have to be released
	 * @throws StorageManagerException
	 */
	@Test(timeout=60000)
	public void testReleaseAfterFailedAcquire() throws StorageManagerException {
		final ReadOnlyTupleStore storage1 = Mockito.mock(ReadOnlyTupleStore.class);
		final ReadOnlyTupleStore storage2 = Mockito.mock(ReadOnlyTupleStore.class);
		final TupleStoreManager tupleStoreManager = Mockito.mock(TupleStoreManager.class);

		final ServiceState serviceState = new ServiceState();
		serviceState.dipatchToStarting();
		serviceState.dispatchToRunning();

		Mockito.when(tupleStoreManager.getServiceState()).thenReturn(serviceState);
		Mockito.when(tupleStoreManager.getAllTupleStorages()).thenReturn(Arrays.asList(storage1, storage2));
		Mockito.when(storage1.acquire()).thenReturn(true);

		// The first attempt fails, the second attempt is successful
		Mockito.when(storage2.acquire()).thenReturn(false, true);

		try(final TupleStoreAquirer tupleStoreAquirer = new TupleStoreAquirer(tupleStoreManager)) {
			Assert.assertEquals(Arrays.asList(storage1, storage2), tupleStoreAquirer.getTupleStores());
			Mockito.verify(storage1, Mockito.times(2)).acquire();
			Mockito.verify(storage1, Mockito.times(1)).release();
			Mockito.verify(storage2, Mockito.never()).release();
		}

		Mockito.verify(storage1, Mockito.times(2)).release();
		Mockito.verify(storage2, Mockito.times(1)).release();
	}

	/**
	 * The table is stopped while the storages are acquired, some of them could be missing
	 */
	@Test(timeout=60000)
	public void testStoppedTable() {
		final ServiceState serviceState = new ServiceState();
		serviceState.dipatchToStarting();
		serviceState.dispatchToRunning();
		serviceState.dispatchToStopping();

		final ReadOnlyTupleStore storage = Mockito.mock(ReadOnlyTupleStore.class);
		Mockito.when(storage.acquire()).thenReturn(true);

		final TupleStoreManager tupleStoreManager = Mockito.mock(TupleStoreManager.class);
		Mockito.when(tupleStoreManager.getServiceState()).thenReturn(serviceState);
		Mockito.when(tupleStoreManager.getAllTupleStorages()).thenReturn(Arrays.asList(storage));
		Mockito.when(tupleStoreManager.getTupleStoreName()).thenReturn(new TupleStoreName("testgroup_table_1"));

		Assert.assertThrows(StorageManagerException.class, () -> new TupleStoreAquirer(tupleStoreManager));
		Mockito.verify(storage).release();
	}
}
