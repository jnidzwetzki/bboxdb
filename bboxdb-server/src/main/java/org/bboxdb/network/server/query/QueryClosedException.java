/*******************************************************************************
 *
 *    Copyright (C) 2015-2026 the BBoxDB project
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
package org.bboxdb.network.server.query;

import org.bboxdb.misc.BBoxDBException;

/**
 * The query was closed (e.g., canceled by the client) while the tuples were read
 */
public class QueryClosedException extends BBoxDBException {

	private static final long serialVersionUID = 1L;

	public QueryClosedException(final String message) {
		super(message);
	}
}
