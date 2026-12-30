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
package org.bboxdb.test;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collections;
import java.util.concurrent.Callable;
import java.util.concurrent.TimeUnit;

import org.bboxdb.commons.io.FileUtil;
import org.bboxdb.distribution.membership.BBoxDBInstance;
import org.bboxdb.distribution.membership.BBoxDBInstanceManager;
import org.bboxdb.distribution.membership.BBoxDBInstanceState;
import org.bboxdb.distribution.zookeeper.ZookeeperClientFactory;
import org.bboxdb.misc.BBoxDBConfiguration;
import org.bboxdb.misc.BBoxDBConfigurationManager;
import org.bboxdb.misc.BBoxDBException;
import org.junit.Assert;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.utility.DockerImageName;

/**
 * Base class for all tests that need a running ZooKeeper instance.
 *
 * A single ZooKeeper container is started (via Testcontainers) for the whole
 * JVM and shared between all test classes. The dynamically assigned address of
 * the container is injected into the BBoxDB configuration, so that all
 * components that read the ZooKeeper nodes from the configuration connect to
 * the container.
 *
 * Each JVM uses also an own storage directory and own ports. So, the tests can be
 * executed by multiple JVMs at the same time.
 *
 * The container is prepared from two places to make the setup robust:
 *
 * <ul>
 *   <li>{@link BBoxDBZookeeperRunListener} calls {@link #prepare()} before the
 *       first test of a Maven Surefire run. This guarantees that the
 *       configuration is patched before <em>any</em> test (even ones that do
 *       not extend this class but reach ZooKeeper transitively) creates the
 *       cached {@code ZookeeperClient}.</li>
 *   <li>The static initializer of this class calls {@link #prepare()} as well,
 *       so that running a single test that extends this class (e.g. from an
 *       IDE) also works without the Surefire listener.</li>
 * </ul>
 *
 * The container is not stopped explicitly; the Testcontainers Ryuk component
 * removes it once the JVM terminates.
 */
public abstract class BBoxDBTestEnvironment {

	/**
	 * The client port of the ZooKeeper container
	 */
	private static final int ZOOKEEPER_PORT = 2181;

	/**
	 * The maximal time to wait for a condition
	 */
	private final static int MAX_WAIT_TIME_IN_SECONDS = 30;

	/**
	 * The first possible network port of the server. The used ports do not overlap with the 
	 * ports that are used by the operating system for outgoing connections.
	 */
	private static final int FIRST_NETWORK_PORT = 20000;

	/**
	 * The first possible port of the performance counter
	 */
	private static final int FIRST_PERFORMANCE_COUNTER_PORT = 25000;

	/**
	 * The number of possible ports per service
	 */
	private static final int PORTS_PER_SERVICE = 5000;

	/**
	 * The ZooKeeper Docker image
	 */
	private static final DockerImageName ZOOKEEPER_IMAGE = DockerImageName.parse("zookeeper:3.9");

	/**
	 * The shared ZooKeeper container. It lives for the whole JVM and is reaped
	 * by the Testcontainers Ryuk component on JVM shutdown.
	 */
	@SuppressWarnings("resource")
	private static final GenericContainer<?> ZOOKEEPER_CONTAINER =
			new GenericContainer<>(ZOOKEEPER_IMAGE)
					.withExposedPorts(ZOOKEEPER_PORT)
					// The data is not needed after the tests, so it has not to be synced to the disk
					.withEnv("JVMFLAGS", "-Dzookeeper.forceSync=no")
					.waitingFor(Wait.forListeningPort());

	/**
	 * Has the environment already been prepared?
	 */
	private static boolean prepared = false;

	static {
		prepare();
	}

	/**
	 * Start the shared ZooKeeper container (if needed) and inject its address, the
	 * storage directory and the ports into the BBoxDB configuration. The method is idempotent and may be called
	 * multiple times.
	 */
	public static synchronized void prepare() {
		if(prepared) {
			return;
		}

		if(! ZOOKEEPER_CONTAINER.isRunning()) {
			ZOOKEEPER_CONTAINER.start();
		}

		final BBoxDBConfiguration configuration = BBoxDBConfigurationManager.getConfiguration();
		configuration.setZookeepernodes(Collections.singletonList(getZookeeperConnectString()));
		configuration.setStorageDirectories(Collections.singletonList(createStorageDirectory()));
		configuration.setNetworkListenPort(findFreePort(FIRST_NETWORK_PORT));
		configuration.setPerformanceCounterPort(findFreePort(FIRST_PERFORMANCE_COUNTER_PORT));

		prepared = true;
	}

	/**
	 * Create the storage directory of this JVM, it is deleted when the JVM terminates
	 */
	private static String createStorageDirectory() {
		try {
			final Path directory = Files.createTempDirectory("bboxdb-test");
			FileUtil.deleteDirOnExit(directory);
			return directory.toString();
		} catch (IOException e) {
			throw new UncheckedIOException(e);
		}
	}

	/**
	 * Find a free port for a service. Each JVM starts the search at another port, so two 
	 * JVMs do not find the same port.
	 */
	private static int findFreePort(final int firstPort) {
		final long offset = ProcessHandle.current().pid();

		for(int i = 0; i < PORTS_PER_SERVICE; i++) {
			final int port = firstPort + (int) ((offset + i) % PORTS_PER_SERVICE);

			try(final ServerSocket socket = new ServerSocket(port)) {
				return port;
			} catch (IOException e) {
				// The port is already in use, try the next one
			}
		}

		throw new IllegalStateException("Unable to find a free port");
	}

	/**
	 * Wait until the condition is true. The test fails if this takes too long.
	 * @param condition
	 * @throws BBoxDBException 
	 * @throws InterruptedException
	 */
	public static void waitUntil(final Callable<Boolean> condition) throws BBoxDBException, InterruptedException {
		final long endTime = System.nanoTime() + TimeUnit.SECONDS.toNanos(MAX_WAIT_TIME_IN_SECONDS);

		while(! isTrue(condition)) {
			if(System.nanoTime() - endTime > 0) {
				Assert.fail("The condition is not true after " + MAX_WAIT_TIME_IN_SECONDS + " seconds");
			}

			Thread.sleep(10);
		}
	}

	/**
	 * Evaluate the condition
	 */
	private static boolean isTrue(final Callable<Boolean> condition) throws BBoxDBException, InterruptedException {
		try {
			return condition.call();
		} catch (InterruptedException | BBoxDBException | RuntimeException e) {
			throw e;
		} catch (Exception e) {
			throw new BBoxDBException(e);
		}
	}

	/**
	 * Wait until the local server accepts connections and is known as ready
	 * @throws BBoxDBException 
	 * @throws InterruptedException 
	 */
	public static void waitUntilServerIsReady() throws BBoxDBException, InterruptedException {
		final BBoxDBInstance localInstance = ZookeeperClientFactory.getLocalInstanceName();

		waitUntil(() -> BBoxDBInstanceManager.getInstance().getInstances().stream()
				.anyMatch(i -> i.socketAddressEquals(localInstance) && i.getState() == BBoxDBInstanceState.READY));

		waitUntil(() -> isServerPortOpen());
	}

	/**
	 * Wait until the local server does not accept connections any more
	 * @throws BBoxDBException 
	 * @throws InterruptedException 
	 */
	public static void waitUntilServerIsStopped() throws BBoxDBException, InterruptedException {
		waitUntil(() -> ! isServerPortOpen());
	}

	/**
	 * Is it possible to connect to the local server?
	 */
	private static boolean isServerPortOpen() {
		final BBoxDBInstance localInstance = ZookeeperClientFactory.getLocalInstanceName();

		try(final Socket socket = new Socket(localInstance.getIp(), localInstance.getPort())) {
			return true;
		} catch (IOException e) {
			return false;
		}
	}

	/**
	 * Get the connect string (host:port) of the shared ZooKeeper container.
	 *
	 * @return the ZooKeeper connect string
	 */
	public static String getZookeeperConnectString() {
		return ZOOKEEPER_CONTAINER.getHost()
				+ ":" + ZOOKEEPER_CONTAINER.getMappedPort(ZOOKEEPER_PORT);
	}
}
