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

import org.bboxdb.test.BBoxDBTestEnvironment;
import java.io.File;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CountDownLatch;

import org.bboxdb.commons.RejectedException;
import org.bboxdb.commons.math.Hyperrectangle;
import org.bboxdb.distribution.allocator.DummyResourceAllocator;
import org.bboxdb.distribution.allocator.ResourceAllocationException;
import org.bboxdb.distribution.zookeeper.DistributionGroupAdapter;
import org.bboxdb.distribution.zookeeper.ZookeeperClient;
import org.bboxdb.distribution.zookeeper.ZookeeperClientFactory;
import org.bboxdb.distribution.zookeeper.ZookeeperException;
import org.bboxdb.misc.BBoxDBConfiguration;
import org.bboxdb.misc.BBoxDBConfigurationManager;
import org.bboxdb.misc.BBoxDBException;
import org.bboxdb.storage.StorageManagerException;
import org.bboxdb.storage.entity.DistributionGroupConfiguration;
import org.bboxdb.storage.entity.DistributionGroupConfigurationBuilder;
import org.bboxdb.storage.entity.Tuple;
import org.bboxdb.storage.entity.TupleStoreConfiguration;
import org.bboxdb.storage.entity.TupleStoreName;
import org.bboxdb.storage.sstable.SSTableHelper;
import org.bboxdb.storage.tuplestore.manager.TupleStoreManager;
import org.bboxdb.storage.tuplestore.manager.TupleStoreManagerRegistry;
import org.bboxdb.storage.tuplestore.manager.TupleStoreUtil;
import org.bboxdb.test.BBoxDBTestHelper;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

public class TestStorageRegistry extends BBoxDBTestEnvironment {
	
	/**
	 * The name of the test relation
	 */
	private static final TupleStoreName RELATION_NAME = new TupleStoreName("grouptest5_table100_2");

	/**
	 * The storage registry
	 */
	private static TupleStoreManagerRegistry storageRegistry;
	
	/**
	 * The storage directory for tests with an own registry
	 */
	@Rule
	public TemporaryFolder temporaryFolder = new TemporaryFolder();
	
	@BeforeClass
	public static void beforeClass() 
			throws InterruptedException, BBoxDBException, ZookeeperException, ResourceAllocationException {
		
		storageRegistry = new TupleStoreManagerRegistry();
		storageRegistry.init();
		
		final ZookeeperClient zookeeperClient = ZookeeperClientFactory.getZookeeperClient();
		final DistributionGroupAdapter adapter = new DistributionGroupAdapter(zookeeperClient);
		
		final DistributionGroupConfiguration configuration = DistributionGroupConfigurationBuilder
				.create(2)
				.withPlacementStrategy(DummyResourceAllocator.class.getName(), "")
				.build();
		
		// Add fake instances for testing
		BBoxDBTestHelper.registerFakeInstance(2);
		
		adapter.createDistributionGroup(RELATION_NAME.getDistributionGroup(), configuration);
	}
	
	@AfterClass
	public static void afterClass() {
		if(storageRegistry != null) {
			storageRegistry.shutdown();
			storageRegistry = null;
		}
	}
	
	/**
	 * Test registering and unregistering the storage manager
	 * @throws StorageManagerException 
	 * 
	 * @throws Exception
	 */
	@Test(timeout=60000)
	public void testRegisterAndUnregister() throws StorageManagerException {
		storageRegistry.deleteTable(RELATION_NAME);
		Assert.assertFalse(storageRegistry.isStorageManagerActive(RELATION_NAME));
		storageRegistry.createTable(RELATION_NAME, new TupleStoreConfiguration());
		storageRegistry.getTupleStoreManager(RELATION_NAME);
		Assert.assertTrue(storageRegistry.isStorageManagerActive(RELATION_NAME));
		storageRegistry.shutdownSStable(RELATION_NAME);
		Assert.assertFalse(storageRegistry.isStorageManagerActive(RELATION_NAME));
	}
	
	/**
	 * Test delete table
	 * @throws StorageManagerException 
	 * @throws InterruptedException 
	 * @throws RejectedException 
	 */
	@Test(timeout=60000)
	public void testDeleteTable() throws StorageManagerException, InterruptedException, RejectedException {
		storageRegistry.deleteTable(RELATION_NAME);
		Assert.assertFalse(storageRegistry.isStorageManagerActive(RELATION_NAME));
		storageRegistry.createTable(RELATION_NAME, new TupleStoreConfiguration());
		
		final TupleStoreManager storageManager = storageRegistry.getTupleStoreManager(RELATION_NAME);
		
		for(int i = 0; i < 50000; i++) {
			final Tuple createdTuple = new Tuple(Integer.toString(i), Hyperrectangle.FULL_SPACE, Integer.toString(i).getBytes());
			storageManager.put(createdTuple);
		}
		
		// Wait for requests to settle
		storageManager.flush();
		
		storageRegistry.deleteTable(RELATION_NAME);
		
		Assert.assertTrue(storageManager.isShutdownComplete());
		
		// Check the removal of the directory
		final BBoxDBConfiguration configuration = BBoxDBConfigurationManager.getConfiguration();
		final String storageDirectory = configuration.getStorageDirectories().get(0);

		final String pathname = SSTableHelper.getSSTableDir(storageDirectory, RELATION_NAME);
		final File directory = new File(pathname);
		
		System.out.println("Check for " + directory);
		
		Assert.assertFalse(directory.exists());
	}
	
	/**
	 * Calculate the size of a distribution group
	 * @throws StorageManagerException
	 * @throws InterruptedException
	 * @throws RejectedException 
	 */
	@Test(timeout=60000)
	public void testCalculateSize() throws StorageManagerException, InterruptedException, RejectedException {
		
		storageRegistry.deleteTable(RELATION_NAME);
		Assert.assertFalse(storageRegistry.isStorageManagerActive(RELATION_NAME));
		storageRegistry.createTable(RELATION_NAME, new TupleStoreConfiguration());
		
		final TupleStoreManager storageManager = storageRegistry.getTupleStoreManager(RELATION_NAME);
		
		for(int i = 0; i < 50000; i++) {
			final Tuple createdTuple = new Tuple(Integer.toString(i), Hyperrectangle.FULL_SPACE, Integer.toString(i).getBytes());
			storageManager.put(createdTuple);
		}
		
		// Wait for requests to settle
		storageManager.flush();
		
		final List<TupleStoreName> tablesBeforeDelete = storageRegistry.getAllTables();
		System.out.println(tablesBeforeDelete);
		Assert.assertTrue(tablesBeforeDelete.contains(RELATION_NAME));
				
		final long size1 = TupleStoreUtil.getSizeOfDistributionGroupAndRegionId(
				storageRegistry, RELATION_NAME.getDistributionGroup(), 2);
		
		Assert.assertTrue(size1 > 0);
		
		storageRegistry.deleteTable(RELATION_NAME);
		
		final List<TupleStoreName> tablesAfterDelete = storageRegistry.getAllTables();
		System.out.println(tablesAfterDelete);
		Assert.assertFalse(tablesAfterDelete.contains(RELATION_NAME));
		
		final long size2 = TupleStoreUtil.getSizeOfDistributionGroupAndRegionId(
				storageRegistry, RELATION_NAME.getDistributionGroup(), 2);
		
		Assert.assertTrue(size2 == 0);
	}

	/**
	 * Shutdown the registry while another thread closes a table and waits for the flush 
	 * of the memtable. The flush threads have to run until the table is closed.
	 */
	@Test(timeout=60000)
	public void testShutdownDuringTableClose() throws Exception {
		final BBoxDBConfiguration configuration = new BBoxDBConfiguration();
		configuration.setStorageDirectories(Arrays.asList(temporaryFolder.getRoot().getAbsolutePath()));
		configuration.setMemtableFlushThreadsPerStorage(1);
		
		final TupleStoreManagerRegistry registry = new TupleStoreManagerRegistry(configuration);
		registry.init();
		
		final TupleStoreName blockingTable = new TupleStoreName("grouptest5_blocking_1");
		final TupleStoreName closedTable = new TupleStoreName("grouptest5_closed_1");
		final Tuple tuple = new Tuple("1", Hyperrectangle.FULL_SPACE, "abc".getBytes());
		
		// Keep the flush thread busy
		final CountDownLatch flushThreadBusy = new CountDownLatch(1);
		final CountDownLatch continueFlush = new CountDownLatch(1);
		
		registry.registerSSTableFlushCallback((table, timestamp) -> {
			if(table.equals(blockingTable)) {
				flushThreadBusy.countDown();
				
				try {
					continueFlush.await();
				} catch (InterruptedException e) {
					Thread.currentThread().interrupt();
				}
			}
		});
		
		final TupleStoreManager blockingManager = registry.createTable(blockingTable, new TupleStoreConfiguration());
		blockingManager.put(tuple);
		blockingManager.initNewMemtable();
		flushThreadBusy.await();
		
		// This table should not wait for the flush thread on shutdown
		blockingManager.setToReadOnly();
		
		final TupleStoreManager closedManager = registry.createTable(closedTable, new TupleStoreConfiguration());
		closedManager.put(tuple);
		
		final Thread closeThread = new Thread(() -> registry.shutdownSStable(closedTable));
		closeThread.setDaemon(true);
		closeThread.start();
		
		while(closedManager.getServiceState().isInRunningState()) {
			Thread.sleep(10);
		}
		
		final Thread shutdownThread = new Thread(() -> registry.shutdown());
		shutdownThread.setDaemon(true);
		shutdownThread.start();
		
		// Wait until the shutdown needs the lock of the registry
		while(shutdownThread.isAlive() && shutdownThread.getState() != Thread.State.BLOCKED) {
			Thread.sleep(10);
		}
		
		continueFlush.countDown();
		
		closeThread.join(10000);
		Assert.assertFalse("Table is not closed", closeThread.isAlive());
		
		shutdownThread.join(10000);
		Assert.assertFalse("Registry is not stopped", shutdownThread.isAlive());
		Assert.assertTrue(closedManager.isShutdownComplete());
	}
	
}
