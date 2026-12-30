# BBoxDB in a container: the server and the command line client.
#
# Build (in the root folder of the repository):
#   docker build -f misc/docker/Dockerfile -t bboxdb .
#
# Run (ZooKeeper is needed, see docker-compose.yml for a complete cluster):
#   docker run --rm -e 'ZK_HOSTS=zk1, zk2, zk3' --name bboxdb1 ghcr.io/jnidzwetzki/bboxdb:latest
#
# Use the command line client:
#   docker exec bboxdb1 /bboxdb/bin/cli.sh -action show_instances


# --- Builder ----------------------------------------------------------------
FROM maven:3-eclipse-temurin-21 AS build

WORKDIR /bboxdb
COPY . /bboxdb
RUN mvn -B -ntp package -DskipTests -Dmaven.javadoc.skip


# --- Runtime ----------------------------------------------------------------
FROM eclipse-temurin:21-jre

LABEL org.opencontainers.image.source="https://github.com/jnidzwetzki/bboxdb" \
      org.opencontainers.image.licenses="Apache-2.0"

# The uid 1000 is used by the "ubuntu" user of the base image
RUN (userdel -r ubuntu 2> /dev/null || true) \
    && useradd -u 1000 -d /bboxdb -s /bin/bash bboxdb \
    && mkdir -p /bboxdb/storage /bboxdb/logs \
    && chown -R bboxdb:bboxdb /bboxdb

COPY --from=build --chown=bboxdb:bboxdb /bboxdb/target/lib /bboxdb/target/lib
COPY --chown=bboxdb:bboxdb bin /bboxdb/bin
COPY --chown=bboxdb:bboxdb conf /bboxdb/conf
COPY --chown=bboxdb:bboxdb misc/docker /bboxdb/misc/docker

RUN printf '\nstorageDirectories:\n  - /bboxdb/storage\n' >> /bboxdb/conf/bboxdb.yaml

ENV BBOXDB_HOME=/bboxdb

USER bboxdb
WORKDIR /bboxdb

# Database port and performance counter (prometheus)
EXPOSE 50505 10085

VOLUME ["/bboxdb/storage"]

HEALTHCHECK --interval=30s --timeout=5s --start-period=60s --retries=3 \
   CMD curl -fs -o /dev/null http://127.0.0.1:10085/metrics || exit 1

ENTRYPOINT ["/bboxdb/misc/docker/docker-entrypoint.sh"]
