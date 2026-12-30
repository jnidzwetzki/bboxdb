#!/bin/bash
#*******************************************************************************
#
#    Copyright (C) 2015-2026 the BBoxDB project
#  
#    Licensed under the Apache License, Version 2.0 (the "License");
#    you may not use this file except in compliance with the License.
#    You may obtain a copy of the License at
#  
#      http://www.apache.org/licenses/LICENSE-2.0
#  
#    Unless required by applicable law or agreed to in writing, software
#    distributed under the License is distributed on an "AS IS" BASIS,
#    WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#    See the License for the specific language governing permissions and
#    limitations under the License. 
#    
#*******************************************************************************
#
# Entry point for Docker
#
# The comma separated ZooKeeper nodes are read from the variable ZK_HOSTS.
#
#########################################

if [ -z "$ZK_HOSTS" ]; then
   echo "Error: Environment variable ZK_HOSTS is not set" >&2
   exit 1
fi

echo "$ZK_HOSTS" | tr -d '[:blank:]' | tr ',' '\n' > "$BBOXDB_HOME/conf/zookeeper-nodes"

# The server does not handle signals. Without a proper shutdown on 'docker stop', 
# the data that is only stored in memory would be lost.
stop_server() {
   echo "Stopping the BBoxDB"
   (
      . "$BBOXDB_HOME/bin/bootstrap.sh"
      java -cp "$classpath" org.bboxdb.Shutdown "$jmx_port" "$jmx_password"
   ) || kill "$server_pid"
}

trap stop_server TERM INT

BBOXDB_FOREGROUND=true "$BBOXDB_HOME/bin/manage_instance.sh" bboxdb_start &
server_pid=$!

# A signal interrupts the wait command, the server could be still running
while kill -0 "$server_pid" 2> /dev/null; do
   wait "$server_pid"
   exit_code=$?
done

exit $exit_code
