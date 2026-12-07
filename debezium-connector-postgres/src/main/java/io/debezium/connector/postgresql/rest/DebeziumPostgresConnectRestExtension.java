/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.postgresql.rest;

import java.util.Map;

import org.apache.kafka.connect.rest.ConnectRestExtension;
import org.apache.kafka.connect.rest.ConnectRestExtensionContext;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.debezium.connector.postgresql.Module;

/**
 * A Kafka Connect REST extension that enables some advanced features over
 * Kafka Connect's REST interface.
 *
 * To install this extension put the jar file into a separate Kafka Connect
 * plugin dir and configure your Kafka Connect properties file with:
 *
 * `rest.extension.classes=io.debezium.connector.postgresql.rest.DebeziumPostgresConnectRestExtension`
 *
 * The extension is built on javax.ws.rs and works on Kafka Connect 3.x only. Kafka Connect 4.x uses jakarta.ws.rs,
 * so there the extension logs an error and registers no endpoints.
 *
 */
public class DebeziumPostgresConnectRestExtension implements ConnectRestExtension {

    private static final Logger LOGGER = LoggerFactory.getLogger(DebeziumPostgresConnectRestExtension.class);

    private Map<String, ?> config;

    @Override
    public void register(ConnectRestExtensionContext restPluginContext) {
        try {
            restPluginContext.configurable().register(new DebeziumPostgresConnectorResource(restPluginContext.clusterState()));
        }
        catch (LinkageError e) {
            // On Kafka Connect 4.x configurable() returns a jakarta.ws.rs type. Connect doesn't catch errors from
            // register(), so without this catch the worker would not start.
            LOGGER.error("{} works only on Kafka Connect 3.x, which uses javax.ws.rs, and registers no endpoints: {}",
                    getClass().getSimpleName(), e.toString());
        }
    }

    @Override
    public void close() {
    }

    @Override
    public void configure(Map<String, ?> configs) {
        this.config = configs;
    }

    @Override
    public String version() {
        return Module.version();
    }
}
