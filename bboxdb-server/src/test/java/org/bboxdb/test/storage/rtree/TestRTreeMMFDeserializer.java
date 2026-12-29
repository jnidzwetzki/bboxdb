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
package org.bboxdb.test.storage.rtree;

import java.io.File;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;

import org.bboxdb.commons.math.Hyperrectangle;
import org.bboxdb.storage.StorageManagerException;
import org.bboxdb.storage.sstable.spatialindex.SpatialIndexBuilder;
import org.bboxdb.storage.sstable.spatialindex.rtree.AbstractRTreeReader;
import org.bboxdb.storage.sstable.spatialindex.rtree.RTreeBuilder;
import org.bboxdb.storage.sstable.spatialindex.rtree.mmf.RTreeMMFReader;
import org.junit.Assert;
import org.junit.Test;

public class TestRTreeMMFDeserializer extends TestRTreeMemoryDeserializer {

	@Override
	protected AbstractRTreeReader getRTreeReader() {
		return new RTreeMMFReader();
	}

	/**
	 * The index is closed while it is read, the reader has to notice this
	 */
	@Test(timeout=60000)
	public void testCloseDuringRead() throws Exception {
		final SpatialIndexBuilder index = new RTreeBuilder();
		index.bulkInsert(RTreeTestHelper.generateRandomTupleList(1, 1000));

		final File tempFile = File.createTempFile("rtree-", "-test");
		tempFile.deleteOnExit();

		try(final RandomAccessFile raf = new RandomAccessFile(tempFile, "rw")) {
			index.writeToFile(raf);
		}

		for(int i = 0; i < 20; i++) {
			assertReadFailsAfterClose(tempFile);
		}
	}

	/**
	 * Read the index until it is closed
	 */
	private void assertReadFailsAfterClose(final File file) 
			throws StorageManagerException, IOException, InterruptedException, ExecutionException {

		final AbstractRTreeReader reader = getRTreeReader();

		try(final RandomAccessFile raf = new RandomAccessFile(file, "r")) {
			reader.readFromFile(raf);
		}

		final CountDownLatch readStarted = new CountDownLatch(1);

		final CompletableFuture<Void> readResult = CompletableFuture.runAsync(() -> {
			Assert.assertThrows(StorageManagerException.class, () -> {
				while(true) {
					Assert.assertEquals(1000, reader.getEntriesForRegion(Hyperrectangle.FULL_SPACE).size());
					readStarted.countDown();
				}
			});
		});

		readStarted.await();
		reader.close();
		readResult.get();
	}

}
