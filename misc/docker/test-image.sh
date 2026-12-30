#!/bin/bash
#
# Test a built BBoxDB container image.
#
# Starts ZooKeeper and one BBoxDB server, and uses the command line client of 
# the image to store, query and delete data. The server is also restarted, to 
# test that no data is lost when the container is stopped.
#
# Usage: test-image.sh [image, default "bboxdb"]
#
#########################################

set -uo pipefail

image=${1:-bboxdb}
name="bboxdb-test-$$"
failed=0

cleanup() {
   docker rm -f -v "$name" "$name-zk" > /dev/null 2>&1
   docker network rm "$name" > /dev/null 2>&1
}
trap cleanup EXIT

cli() {
   docker exec "$name" /bboxdb/bin/cli.sh "$@" 2>&1
}

check() {
   local description=$1 expected=$2 actual=$3
   if [[ "$actual" == *"$expected"* ]]; then
      echo "PASS: $description"
   else
      echo "FAIL: $description"
      echo "      expected to contain: $expected"
      echo "      got: ${actual:0:1000}"
      failed=$((failed + 1))
   fi
}

wait_until_ready() {
   for _ in $(seq 1 60); do
      if [[ "$(docker inspect -f '{{.State.Running}}' "$name")" != "true" ]]; then
         break
      fi
      if [[ "$(cli -action show_instances)" == *"state=READY"* ]]; then
         return
      fi
      sleep 1
   done
   echo "The server is not ready:"
   docker logs --tail 100 "$name"
   exit 1
}

echo "### Missing configuration"
check "ZK_HOSTS is required" "ZK_HOSTS is not set" "$(docker run --rm "$image" 2>&1)"

echo "### Starting $image"
docker network create "$name" > /dev/null || exit 1
docker run -d --name "$name-zk" --network "$name" zookeeper:3.9 > /dev/null || exit 1
docker run -d --name "$name" --network "$name" -e "ZK_HOSTS=$name-zk" "$image" > /dev/null || exit 1
wait_until_ready

echo "### Store and query data"
cli -action create_dgroup -dgroup testgroup -dimensions 2 -replicationfactor 1 > /dev/null
cli -action create_table -table testgroup_data > /dev/null
cli -action insert -table testgroup_data -key key1 -bbox "[[1,2]:[1,2]]" -value value1 > /dev/null
cli -action insert -table testgroup_data -key key2 -bbox "[[5,6]:[5,6]]" -value value2 > /dev/null
check "key query"   "value1" "$(cli -action query_key -table testgroup_data -key key1)"
check "range query" "value2" "$(cli -action query_range -table testgroup_data -bbox "[[4,7]:[4,7]]")"

cli -action delete -table testgroup_data -key key1 > /dev/null
result=$(cli -action query_range -table testgroup_data -bbox "[[0,10]:[0,10]]")
check "the other tuple is still stored" "value2" "$result"
check "the deleted tuple is removed" "no" "$([[ "$result" == *value1* ]] && echo "value1 found" || echo "no")"

echo "### Restart"
docker stop -t 60 "$name" > /dev/null
check "clean shutdown" "Shutdown complete" "$(docker logs --tail 30 "$name" 2>&1)"
check "exit code" "code 0" "code $(docker inspect -f '{{.State.ExitCode}}' "$name")"
docker start "$name" > /dev/null
wait_until_ready
check "the data is still stored" "value2" "$(cli -action query_key -table testgroup_data -key key2)"
check "performance counter" "bboxdb_" "$(docker exec "$name" curl -fs http://127.0.0.1:10085/metrics | grep -m 1 '^bboxdb_')"

if [ "$failed" -ne 0 ]; then
   echo "### $failed check(s) failed, container log:"
   docker logs --tail 100 "$name"
   exit 1
fi

echo "All checks passed."
