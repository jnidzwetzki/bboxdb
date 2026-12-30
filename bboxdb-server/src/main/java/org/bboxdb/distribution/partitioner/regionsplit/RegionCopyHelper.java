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
package org.bboxdb.distribution.partitioner.regionsplit;

import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

import org.bboxdb.commons.math.Hyperrectangle;
import org.bboxdb.distribution.partitioner.regionsplit.RangeQueryExecutor.ExecutionPolicy;
import org.bboxdb.distribution.partitioner.regionsplit.RangeQueryExecutor.RegionReadMode;
import org.bboxdb.distribution.partitioner.regionsplit.tuplesink.TupleRedistributor;
import org.bboxdb.distribution.region.DistributionRegion;
import org.bboxdb.storage.StorageManagerException;
import org.bboxdb.storage.entity.Tuple;
import org.bboxdb.storage.entity.TupleStoreName;
import org.bboxdb.storage.tuplestore.manager.TupleStoreManagerRegistry;

class RegionCopyHelper {

	/**
	 * Read the data of the source region and send it to the redistributor
	 * 
	 * @param registry
	 * @param tupleStoreName
	 * @param queryBox
	 * @param source
	 * @param readMode
	 * @param tupleRedistributor
	 * @throws StorageManagerException
	 */
	static void copyRegion(final TupleStoreManagerRegistry registry, final TupleStoreName tupleStoreName, 
			final Hyperrectangle queryBox, final DistributionRegion source, final RegionReadMode readMode, 
			final TupleRedistributor tupleRedistributor) throws StorageManagerException {

		// The consumer can not throw checked exceptions, so the first error is stored
		final AtomicReference<StorageManagerException> redistributeError = new AtomicReference<>();
		
		try {
			final Consumer<Tuple> tupleConsumer = (t) -> {
				
				// The redistribution has already failed, ignore the remaining tuples
				if(redistributeError.get() != null) {
					return;
				}
				
				try {
					tupleRedistributor.redistributeTuple(t);
				} catch (StorageManagerException e) {
					redistributeError.set(e);
				}
			};
			
			final RangeQueryExecutor rangeQueryExecutor = new RangeQueryExecutor(tupleStoreName, 
					queryBox, tupleConsumer, registry, ExecutionPolicy.ALL);

			rangeQueryExecutor.performRegionRead(source, readMode);
			
		} catch (InterruptedException e) {
			Thread.currentThread().interrupt();
			throw new StorageManagerException(e);
		} catch (Exception e) {
			throw new StorageManagerException(e);
		}
		
		if(redistributeError.get() != null) {
			throw redistributeError.get();
		}
	}
}
