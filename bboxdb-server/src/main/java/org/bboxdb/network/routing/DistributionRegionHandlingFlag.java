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
package org.bboxdb.network.routing;

import java.util.EnumSet;

public enum DistributionRegionHandlingFlag {
	
	/**
	 * Only execute the continuous queries, don't store the tuple
	 */
	STREAMING_ONLY(1<<0),
	
	/**
	 * The data of the region is currently redistributed (split or merge). The tuple is also
	 * written to the new regions, but it has to be stored in the old region as well. Otherwise,
	 * it is lost when the redistribution fails and the old region is used again.
	 */
	REDISTRIBUTION_SOURCE(1<<1),
	
	/**
	 * The data of the region is read to merge it into another region. Regular writes to the 
	 * region have to be rejected from now on, they would be missing in the merged region.
	 */
	REDISTRIBUTION_READ(1<<2),
	
	/**
	 * The data of a region that is left over by a failed split or merge is read. Other regions 
	 * are used instead of this region, so the region could be incomplete.
	 */
	UNUSED_REGION_READ(1<<3);
	
    private final int statusFlagValue;
	
	DistributionRegionHandlingFlag(final int statusFlagValue) {
            this.statusFlagValue = statusFlagValue;
	}

	/**
	 * Get the status flag value
	 * @return
	 */
    public int getStatusFlagValue(){
        return statusFlagValue;
    } 
    
    /**
     * Convert a set of options into a value 
     * @param options
     * @return
     */
    public static int toValue(final EnumSet<DistributionRegionHandlingFlag> options) {
    	int result = 0;
    	
    	for(final DistributionRegionHandlingFlag option : options) {
    		result = result | option.getStatusFlagValue();
    	}
    	
    	return result;
    }
    
    /**
     * Convert a value into a set of options
     */
    public static EnumSet<DistributionRegionHandlingFlag> fromValue(final int options) {
    	final EnumSet<DistributionRegionHandlingFlag> result = EnumSet.noneOf(DistributionRegionHandlingFlag.class);
    	
    	for(final DistributionRegionHandlingFlag option : DistributionRegionHandlingFlag.values()) {
    		final int flag = option.getStatusFlagValue();
			if((options & flag) == flag) {
    			result.add(option);
    		}
    	}
    	
    	return result;
    }
}