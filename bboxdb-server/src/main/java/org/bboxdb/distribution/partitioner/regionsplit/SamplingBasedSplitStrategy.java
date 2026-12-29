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

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;

import org.bboxdb.commons.MathUtil;
import org.bboxdb.commons.math.Hyperrectangle;
import org.bboxdb.commons.math.DoubleInterval;
import org.bboxdb.storage.StorageManagerException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public final class SamplingBasedSplitStrategy implements SplitpointStrategy {

	/**
	 * The samples
	 */
	private final Collection<Hyperrectangle> samples;
	
	/**
	 * The Logger
	 */
	private final static Logger logger = LoggerFactory.getLogger(SamplingBasedSplitStrategy.class);

	public SamplingBasedSplitStrategy(final Collection<Hyperrectangle> samples) {
		this.samples = samples;
		assert (! samples.isEmpty()) : "Samples list is empty";
	}

	@Override
	public double getSplitPoint(final int splitDimension, final Hyperrectangle coveringBox) 
			throws StorageManagerException {
		
		final List<Double> pointSamples = preprocessSamples(splitDimension, coveringBox);
		
		if(pointSamples.isEmpty()) {
			throw new StorageManagerException("Unable to determine split point, samples list is empty");
		}
		
		// A region can not be split on its border
		final DoubleInterval regionInterval = coveringBox.getIntervalForDimension(splitDimension);
		pointSamples.removeIf(p -> ! isInside(p, regionInterval));
		
		if(pointSamples.isEmpty()) {
			final double middle = regionInterval.getMidpoint();
			
			if(! isInside(middle, regionInterval)) {
				throw new StorageManagerException("Unable to determine split point, region is too small");
			}
			
			// All samples are on the border, e.g., because all tuples cover the whole region
			return middle;
		}
		
		// Sort points
		pointSamples.sort((i1, i2) -> Double.compare(i1,i2));
		
		// Calculate point
		final int midpoint = pointSamples.size() / 2;
		final double splitPosition = pointSamples.get(midpoint);
		final double splitPositonRound = MathUtil.round(splitPosition, 5);
		
		// The rounded position can be outside of a small region
		if(! isInside(splitPositonRound, regionInterval)) {
			return splitPosition;
		}
		
		return splitPositonRound;
	}
	
	/**
	 * Is the point inside of the interval and not on the border?
	 * @param point
	 * @param interval
	 * @return
	 */
	private boolean isInside(final double point, final DoubleInterval interval) {
		return point > interval.getBegin() && point < interval.getEnd();
	}

	/**
	 * Preprocess the samples
	 * @param splitDimension
	 * @param coveringBox
	 * @return
	 */
	private List<Double> preprocessSamples(final int splitDimension, final Hyperrectangle coveringBox) {
		
		final List<Double> pointSamples = new ArrayList<>();
		
		for(final Hyperrectangle sampleBox : samples) {
			// Add the begin and end pos to the lists, if the begin / end is in the 
			// covering box
			final DoubleInterval tupleInterval = sampleBox.getIntervalForDimension(splitDimension);
			final DoubleInterval groupInterval = coveringBox.getIntervalForDimension(splitDimension);
			
			if(groupInterval.isPointIncluded(tupleInterval.getBegin())) {
				pointSamples.add(tupleInterval.getBegin());
			}
			
			if(groupInterval.isPointIncluded(tupleInterval.getEnd())) {
				pointSamples.add(tupleInterval.getEnd());
			}
		}
		
		logger.info("Samples list has a size of {}, usable elements {}", 
				samples.size(), pointSamples.size());
		
		return pointSamples;
	}

}
