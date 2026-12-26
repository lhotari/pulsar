/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.pulsar.broker.admin.impl;

import com.google.common.annotations.VisibleForTesting;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.Parameter;
import io.swagger.v3.oas.annotations.media.Content;
import io.swagger.v3.oas.annotations.media.Schema;
import io.swagger.v3.oas.annotations.responses.ApiResponse;
import io.swagger.v3.oas.annotations.responses.ApiResponses;
import jakarta.ws.rs.GET;
import jakarta.ws.rs.POST;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.QueryParam;
import jakarta.ws.rs.container.AsyncResponse;
import jakarta.ws.rs.container.Suspended;
import jakarta.ws.rs.core.Response;
import java.time.Duration;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.admin.AdminResource;
import org.apache.pulsar.broker.storage.BookkeeperManagedLedgerStorageClass;
import org.apache.pulsar.broker.web.RestException;
import org.apache.pulsar.common.migration.MigrationState;
import org.apache.pulsar.common.util.ObjectMapperFactory;
import org.apache.pulsar.functions.worker.WorkerConfig;
import org.apache.pulsar.metadata.api.MetadataStore;
import org.apache.pulsar.metadata.bookkeeper.PulsarMetadataClientDriver;
import org.apache.pulsar.metadata.coordination.impl.MigrationCoordinator;
import org.apache.pulsar.metadata.impl.DualMetadataStore;

/**
 * Admin resource for metadata store migration operations.
 */
public class MetadataMigrationBase extends AdminResource {

    /** How long the answer to a write that starts a migration just in time can take. */
    private static final int START_CONFIRMATION_SECONDS = 5;

    private static final String BOOKKEEPER_PACKAGES_STORAGE_PROVIDER =
            "org.apache.pulsar.packages.management.storage.bookkeeper.BookKeeperPackagesStorageProvider";

    private boolean usesOtherBookKeeperDriver() {
        return pulsar().getManagedLedgerStorage().getDefaultStorageClass()
                instanceof BookkeeperManagedLedgerStorageClass storage
                && !(storage.getBookKeeperClient().getMetadataClientDriver() instanceof PulsarMetadataClientDriver);
    }

    /** Not a reason to refuse: other brokers and separate function workers can have other settings. */
    private void warnIfPackagesUseBookKeeper() {
        if (storesPackagesInBookKeeper(config(), pulsar().getWorkerConfig())) {
            log.warn("This broker is configured to store packages in BookKeeper, which isn't supported with a metadata"
                    + " migration. Don't store packages from now on, until brokers and function workers use another"
                    + " storage for them. A package that is stored during or after the migration can be lost without"
                    + " an error");
        }
    }

    @VisibleForTesting
    static boolean storesPackagesInBookKeeper(ServiceConfiguration conf, Optional<WorkerConfig> workerConfig) {
        return workerConfig.filter(worker -> !worker.isFunctionsWorkerEnablePackageManagement()).isPresent()
                || conf.isEnablePackagesManagement()
                && BOOKKEEPER_PACKAGES_STORAGE_PROVIDER.equals(conf.getPackagesManagementStorageProvider());
    }

    @GET
    @Path("/status")
    @Operation(summary = "Get current migration status")
    @ApiResponses(value = {
            @ApiResponse(responseCode = "200", description = "Migration status retrieved successfully",
                    content = @Content(schema = @Schema(implementation = MigrationState.class))),
            @ApiResponse(responseCode = "500", description = "Internal server error")
    })
    public MigrationState getStatus() {
        validateSuperUserAccess();

        try {
            // The migration flag lives in the source store. Don't read it through the
            // DualMetadataStore: once the migration is completed, its reads are routed to the
            // target store, which doesn't hold the flag.
            MetadataStore store = pulsar().getLocalMetadataStore();
            if (store instanceof DualMetadataStore dualStore) {
                store = dualStore.getSourceStore();
            }
            var ogr = store.get(MigrationState.MIGRATION_FLAG_PATH).get();
            if (ogr.isPresent()) {
                return ObjectMapperFactory.getMapper().reader().readValue(ogr.get().getValue(), MigrationState.class);
            } else {
                return MigrationState.NOT_STARTED;
            }
        } catch (Exception e) {
            log.error().exception(e).log("Failed to get migration status");
            throw new RestException(e);
        }
    }

    @POST
    @Path("/start")
    @Operation(summary = "Start metadata store migration")
    @ApiResponses(value = {
            @ApiResponse(responseCode = "204", description = "Migration started successfully"),
            @ApiResponse(responseCode = "400", description = "Invalid target URL"),
            @ApiResponse(responseCode = "409", description = "Migration already in progress or completed, the "
                    + "last one failed and the state wasn't set back, the target isn't empty, packages are "
                    + "stored in BookKeeper, or a bookie or "
                    + "the BookKeeper client of this broker doesn't use Pulsar's metadata driver"),
            @ApiResponse(responseCode = "500", description = "Internal server error"),
            @ApiResponse(responseCode = "504", description = "The migration wasn't started in time, or the "
                    + "broker couldn't confirm whether it started. The message says which.")
    })
    public void startMigration(
            @Suspended AsyncResponse asyncResponse,
            @Parameter(description = "Target metadata store URL", required = true)
            @QueryParam("target")
            String targetUrl) {
        validateSuperUserAccess();

        if (targetUrl == null || targetUrl.trim().isEmpty()) {
            throw new RestException(Response.Status.BAD_REQUEST, "Target URL is required");
        }

        // Check if metadata store is wrapped with DualMetadataStore
        MetadataStore store = pulsar().getLocalMetadataStore();
        if (!(store instanceof DualMetadataStore)) {
            throw new RestException(Response.Status.BAD_REQUEST, "Metadata store is not configured for migration. "
                    + "Please ensure you're using a supported source metadata store (e.g., ZooKeeper).");
        }

        // The migration runs in a background thread. The response is sent once it has started or was refused.
        CompletableFuture<Void> started = new CompletableFuture<>();
        Duration startTimeout = Duration.ofSeconds(config().getMetadataStoreOperationTimeoutSeconds());
        pulsar().getMetadataMigrationExecutor().execute(() -> {
            // The coordinator owns an Oxia client, which is closed however the migration ends
            try (MigrationCoordinator coordinator =
                         MigrationCoordinator.withStartTimeout(store, targetUrl, startTimeout,
                                 usesOtherBookKeeperDriver())) {
                log.info().attr("targetUrl", targetUrl).log("Starting metadata migration");
                warnIfPackagesUseBookKeeper();
                coordinator.startMigration(() -> started.complete(null));
                log.info("Metadata migration completed successfully");
            } catch (MigrationCoordinator.MigrationRefusedException e) {
                log.warn().attr("targetUrl", targetUrl).exceptionMessage(e).log("Metadata migration refused");
                started.completeExceptionally(new RestException(Response.Status.CONFLICT, e.getMessage()));
            } catch (MigrationCoordinator.MigrationStartTimeoutException e) {
                log.warn().attr("targetUrl", targetUrl).exceptionMessage(e).log("Metadata migration not started");
                started.completeExceptionally(new RestException(Response.Status.GATEWAY_TIMEOUT, e.getMessage()));
            } catch (Throwable t) {
                log.error().exception(t).log("Metadata migration failed");
                // This has no effect if the migration had started
                started.completeExceptionally(t);
            }
        });

        // The coordinator gives up first, unless it's waiting for the answer to the write that starts the migration
        started.orTimeout(startTimeout.toSeconds() + START_CONFIRMATION_SECONDS, TimeUnit.SECONDS)
                .whenComplete((ignored, error) -> {
            if (error == null) {
                log.info().attr("targetUrl", targetUrl).log("Migration initiated");
                asyncResponse.resume(Response.noContent().build());
            } else if (error instanceof TimeoutException) {
                asyncResponse.resume(new RestException(Response.Status.GATEWAY_TIMEOUT, "The broker"
                        + " couldn't confirm whether the migration started. Check the migration status before trying"
                        + " again."));
            } else {
                resumeAsyncResponseExceptionally(asyncResponse, error);
            }
        });
    }
}
