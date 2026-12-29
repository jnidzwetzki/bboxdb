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

import java.io.File;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

import org.bboxdb.commons.io.FileUtil;
import org.bboxdb.commons.math.Hyperrectangle;
import org.bboxdb.misc.BBoxDBConfigurationManager;
import org.bboxdb.storage.StorageManagerException;
import org.bboxdb.storage.entity.DeletedTuple;
import org.bboxdb.storage.entity.Tuple;
import org.bboxdb.storage.entity.TupleStoreName;
import org.bboxdb.storage.sstable.SSTableCreator;
import org.bboxdb.storage.sstable.SSTableHelper;
import org.bboxdb.storage.sstable.SSTableWriter;
import org.bboxdb.storage.sstable.reader.SSTableFacade;
import org.bboxdb.storage.sstable.reader.SSTableKeyIndexReader;
import org.bboxdb.storage.sstable.reader.SSTableReader;
import org.bboxdb.storage.tuplestore.ReadOnlyTupleStore;
import org.junit.Assert;
import org.junit.Test;

public class TestSSTable {
	
	/**
	 * The directory for the output
	 */
	private static final String STORAGE_DIRECTORY = BBoxDBConfigurationManager.getConfiguration().getStorageDirectories().get(0);
	
	/**
	 * The name of the test relation
	 */
	protected final static TupleStoreName TEST_RELATION = new TupleStoreName("testgroup1_relation3");
	
	/**
	 * The max number of expected tuples in the sstable
	 */
	protected final static int EXPECTED_TUPLES = 100;
	
	/**
	 * Test written files
	 * @throws Exception
	 */
	@Test(timeout=60000)
	public void testWrittenFiles() throws Exception {
		final String relationDirectory = SSTableHelper.getSSTableDir(STORAGE_DIRECTORY, TEST_RELATION);
		final File relationDirectoryFile = new File(relationDirectory);
		FileUtil.deleteRecursive(relationDirectoryFile.toPath());
		
		Assert.assertFalse(relationDirectoryFile.exists());
		
		relationDirectoryFile.mkdirs();
			
		final List<Tuple> tupleList = createTupleList();
		
		final SSTableWriter ssTableWriter = new SSTableWriter(STORAGE_DIRECTORY, TEST_RELATION, 1, EXPECTED_TUPLES, SSTableCreator.MEMTABLE);
		ssTableWriter.open();
		ssTableWriter.addTuples(tupleList);
		final File sstableFile = ssTableWriter.getSstableFile();
		final File sstableIndexFile = ssTableWriter.getSstableIndexFile();
		ssTableWriter.close();
		
		Assert.assertTrue(sstableFile.exists());
		Assert.assertTrue(sstableIndexFile.exists());		
	}
	
	/**
	 * Test written files - version with exception handling
	 * @throws Exception
	 */
	@Test(timeout=60000)
	public void testWrittenFilesWithException() throws Exception {
		final String relationDirectory = SSTableHelper.getSSTableDir(STORAGE_DIRECTORY, TEST_RELATION);
		final File relationDirectoryFile = new File(relationDirectory);
		FileUtil.deleteRecursive(relationDirectoryFile.toPath());
		
		Assert.assertFalse(relationDirectoryFile.exists());
		
		relationDirectoryFile.mkdirs();
			
		final List<Tuple> tupleList = createTupleList();
		
		final SSTableWriter ssTableWriter = new SSTableWriter(STORAGE_DIRECTORY, TEST_RELATION, 1, EXPECTED_TUPLES, SSTableCreator.MEMTABLE);
		ssTableWriter.open();
		ssTableWriter.addTuples(tupleList);
		final File sstableFile = ssTableWriter.getSstableFile();
		final File sstableIndexFile = ssTableWriter.getSstableIndexFile();
		
		Assert.assertFalse(ssTableWriter.isErrorFlagSet());
		ssTableWriter.setErrorFlag();
		Assert.assertTrue(ssTableWriter.isErrorFlagSet());
		
		ssTableWriter.close();
		
		Assert.assertFalse(sstableFile.exists());
		Assert.assertFalse(sstableIndexFile.exists());		
	}
	
	
	/**
	 * Test the tuple iterator
	 * @throws Exception
	 */
	@Test(timeout=60000)
	public void testIndexIterator() throws Exception {
		final String relationDirectory = SSTableHelper.getSSTableDir(STORAGE_DIRECTORY, TEST_RELATION);
		final File relationDirectoryFile = new File(relationDirectory);
		FileUtil.deleteRecursive(relationDirectoryFile.toPath());
		relationDirectoryFile.mkdirs();
	
		final List<Tuple> tupleList = createTupleList();
		
		final SSTableWriter ssTableWriter = new SSTableWriter(STORAGE_DIRECTORY, TEST_RELATION, 1, EXPECTED_TUPLES, SSTableCreator.MEMTABLE);
		ssTableWriter.open();
		ssTableWriter.addTuples(tupleList);
		final File sstableIndexFile = ssTableWriter.getSstableIndexFile();
		ssTableWriter.close();
		
		final SSTableReader sstableReader = new SSTableReader(STORAGE_DIRECTORY, TEST_RELATION, 1);
		sstableReader.init();
		final SSTableKeyIndexReader ssTableIndexReader = new SSTableKeyIndexReader(sstableReader);
		ssTableIndexReader.init();
		
		Assert.assertEquals(1, sstableReader.getTablebumber());
		Assert.assertEquals(1, ssTableIndexReader.getTablebumber());
		Assert.assertEquals(sstableIndexFile, ssTableIndexReader.getFile());
		
		Assert.assertTrue(sstableReader.getLastModifiedTimestamp() > 0);
		Assert.assertTrue(ssTableIndexReader.getLastModifiedTimestamp() > 0);

		Assert.assertTrue(ssTableIndexReader.getSize() > 0);
		Assert.assertTrue(sstableReader.getSize() > 0);
		
		int tupleCounter = 0;
		
		for(Tuple tuple : ssTableIndexReader) {
			Assert.assertEquals(tupleList.get(tupleCounter), tuple);
			tupleCounter++;
		}
		
		Assert.assertEquals(tupleList.size(), tupleCounter);
	}

	/**
	 * A failed read must not block the shutdown of the reader
	 * @throws Exception
	 */
	@Test(timeout=60000)
	public void testShutdownAfterFailedRead() throws Exception {
		final String relationDirectory = SSTableHelper.getSSTableDir(STORAGE_DIRECTORY, TEST_RELATION);
		final File relationDirectoryFile = new File(relationDirectory);
		FileUtil.deleteRecursive(relationDirectoryFile.toPath());
		relationDirectoryFile.mkdirs();
		
		final SSTableWriter ssTableWriter = new SSTableWriter(STORAGE_DIRECTORY, TEST_RELATION, 1, EXPECTED_TUPLES, SSTableCreator.MEMTABLE);
		ssTableWriter.open();
		ssTableWriter.addTuples(createTupleList());
		ssTableWriter.close();
		
		final SSTableReader sstableReader = new SSTableReader(STORAGE_DIRECTORY, TEST_RELATION, 1);
		sstableReader.init();
		final SSTableKeyIndexReader ssTableIndexReader = new SSTableKeyIndexReader(sstableReader);
		ssTableIndexReader.init();
		
		// This entry does not exist
		Assert.assertThrows(IllegalArgumentException.class, () -> ssTableIndexReader.getTupleForIndexEntry(10000));
		
		ssTableIndexReader.shutdown();
		sstableReader.shutdown();
		
		// The readers are stopped
		Assert.assertThrows(IOException.class, () -> ssTableIndexReader.getTupleForIndexEntry(0));
		Assert.assertThrows(StorageManagerException.class, () -> sstableReader.scanForTuple("1"));
		Assert.assertNull(sstableReader.getTupleAtPosition(0));
	}

	/**
	 * Helper method for creating some test tuples
	 * 
	 * @return
	 */
	protected List<Tuple> createTupleList() {
		final List<Tuple> tupleList = new ArrayList<Tuple>();
		tupleList.add(new Tuple("1", Hyperrectangle.FULL_SPACE, "abc".getBytes()));
		tupleList.add(new Tuple("2", Hyperrectangle.FULL_SPACE, "def".getBytes()));
		tupleList.add(new Tuple("3", Hyperrectangle.FULL_SPACE, "geh".getBytes()));
		tupleList.add(new Tuple("4", Hyperrectangle.FULL_SPACE, "ijk".getBytes()));
		tupleList.add(new DeletedTuple("4"));
		return tupleList;
	}
	
	/**
	 * Test delayed deletion
	 * @throws Exception
	 */
	@Test(timeout=60000)
	public void testDelayedDeletion() throws Exception {	
		final String relationDirectory = SSTableHelper.getSSTableDir(STORAGE_DIRECTORY, TEST_RELATION);
		final File relationDirectoryFile = new File(relationDirectory);
		FileUtil.deleteRecursive(relationDirectoryFile.toPath());

		// Directory should be empty
		Assert.assertFalse(relationDirectoryFile.isDirectory());
		relationDirectoryFile.mkdirs();
		
		final List<Tuple> tupleList = createTupleList();
		
		final SSTableWriter ssTableWriter = new SSTableWriter(STORAGE_DIRECTORY, TEST_RELATION, 1, EXPECTED_TUPLES, SSTableCreator.MEMTABLE);
		ssTableWriter.open();
		ssTableWriter.addTuples(tupleList);
		final File sstableFile = ssTableWriter.getSstableFile();
		final File sstableIndexFile = ssTableWriter.getSstableIndexFile();
		ssTableWriter.close();
		
		Assert.assertTrue(sstableFile.exists());
		Assert.assertTrue(sstableIndexFile.exists());
		
		final ReadOnlyTupleStore ssTableFacade = new SSTableFacade(STORAGE_DIRECTORY, TEST_RELATION, 1, 0);
		ssTableFacade.acquire();
		ssTableFacade.deleteOnClose();
		
		// Directory should contain at least the sstable, the key index and the meta data file
		Assert.assertTrue(relationDirectoryFile.listFiles().length >= 3);
		Assert.assertTrue(sstableFile.exists());
		Assert.assertTrue(sstableIndexFile.exists());
		
		// After calling release, the files can be deleted
		ssTableFacade.release();
		Assert.assertFalse(sstableFile.exists());
		Assert.assertFalse(sstableIndexFile.exists());
		
		// Directory should be empty
		Assert.assertEquals(0, relationDirectoryFile.listFiles().length);
	}
	
}
