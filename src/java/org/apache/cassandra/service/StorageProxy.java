/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.cassandra.service;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;
import java.util.function.IntPredicate;
import java.util.function.LongConsumer;
import java.util.function.Supplier;
import java.util.stream.Collectors;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;

import com.codahale.metrics.Counter;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.google.common.cache.CacheLoader;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Iterables;
import com.google.common.collect.Iterators;
import com.google.common.util.concurrent.Uninterruptibles;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import accord.primitives.Txn;
import accord.utils.Invariants;

import org.apache.cassandra.batchlog.Batch;
import org.apache.cassandra.batchlog.BatchlogManager;
import org.apache.cassandra.concurrent.DebuggableTask.RunnableDebuggableTask;
import org.apache.cassandra.concurrent.ExecutorLocals;
import org.apache.cassandra.concurrent.ScheduledExecutors;
import org.apache.cassandra.concurrent.Stage;
import org.apache.cassandra.config.AccordConfig;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.Config;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.CounterMutation;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.EmptyIterators;
import org.apache.cassandra.db.IMutation;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.MessageParams;
import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.ReadExecutionController;
import org.apache.cassandra.db.ReadResponse;
import org.apache.cassandra.db.RejectException;
import org.apache.cassandra.db.SinglePartitionReadCommand;
import org.apache.cassandra.db.TruncateRequest;
import org.apache.cassandra.db.WriteThresholds;
import org.apache.cassandra.db.WriteType;
import org.apache.cassandra.db.WriteWouldBlockException;
import org.apache.cassandra.db.filter.TombstoneOverwhelmingException;
import org.apache.cassandra.db.partitions.FilteredPartition;
import org.apache.cassandra.db.partitions.PartitionIterator;
import org.apache.cassandra.db.partitions.PartitionIterators;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterator;
import org.apache.cassandra.db.rows.RowIterator;
import org.apache.cassandra.db.view.ViewUtils;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.exceptions.CasWriteTimeoutException;
import org.apache.cassandra.exceptions.CasWriteUnknownResultException;
import org.apache.cassandra.exceptions.CoordinatorBehindException;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.exceptions.IsBootstrappingException;
import org.apache.cassandra.exceptions.OverloadedException;
import org.apache.cassandra.exceptions.QueryCancelledException;
import org.apache.cassandra.exceptions.ReadAbortException;
import org.apache.cassandra.exceptions.ReadFailureException;
import org.apache.cassandra.exceptions.ReadTimeoutException;
import org.apache.cassandra.exceptions.RequestExecutionException;
import org.apache.cassandra.exceptions.RequestFailure;
import org.apache.cassandra.exceptions.RequestFailureException;
import org.apache.cassandra.exceptions.RequestTimeoutException;
import org.apache.cassandra.exceptions.RetryOnDifferentSystemException;
import org.apache.cassandra.exceptions.UnavailableException;
import org.apache.cassandra.exceptions.WriteFailureException;
import org.apache.cassandra.exceptions.WriteTimeoutException;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.hints.Hint;
import org.apache.cassandra.hints.HintsService;
import org.apache.cassandra.io.util.ReadWouldBlockException;
import org.apache.cassandra.locator.AbstractReplicationStrategy;
import org.apache.cassandra.locator.DynamicEndpointSnitch;
import org.apache.cassandra.locator.EndpointsForToken;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.Replica;
import org.apache.cassandra.locator.ReplicaLayout;
import org.apache.cassandra.locator.ReplicaPlan;
import org.apache.cassandra.locator.ReplicaPlans;
import org.apache.cassandra.locator.Replicas;
import org.apache.cassandra.metrics.CASClientRequestMetrics;
import org.apache.cassandra.metrics.ClientMetrics;
import org.apache.cassandra.metrics.ClientRequestSizeMetrics;
import org.apache.cassandra.metrics.DefaultNameFactory;
import org.apache.cassandra.metrics.DenylistMetrics;
import org.apache.cassandra.metrics.ReadRepairMetrics;
import org.apache.cassandra.metrics.StorageMetrics;
import org.apache.cassandra.net.ArtificialLatency;
import org.apache.cassandra.net.ForwardingInfo;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.MessageFlag;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.net.ParamType;
import org.apache.cassandra.net.RequestCallback;
import org.apache.cassandra.net.ResponseLoopRouter;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.schema.PartitionDenylist;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.schema.TableParams;
import org.apache.cassandra.service.accord.AccordService;
import org.apache.cassandra.service.accord.IAccordService;
import org.apache.cassandra.service.accord.IAccordService.IAccordResult;
import org.apache.cassandra.service.accord.serializers.TableMetadatas;
import org.apache.cassandra.service.accord.serializers.TableMetadatasAndKeys;
import org.apache.cassandra.service.accord.txn.TxnData;
import org.apache.cassandra.service.accord.txn.TxnDataKeyValue;
import org.apache.cassandra.service.accord.txn.TxnDataValue;
import org.apache.cassandra.service.accord.txn.TxnQuery;
import org.apache.cassandra.service.accord.txn.TxnRangeReadResult;
import org.apache.cassandra.service.accord.txn.TxnRead;
import org.apache.cassandra.service.accord.txn.TxnResult;
import org.apache.cassandra.service.accord.txn.TxnValidationRejection;
import org.apache.cassandra.service.consensus.TransactionalMode;
import org.apache.cassandra.service.consensus.UnsupportedTransactionConsistencyLevel;
import org.apache.cassandra.service.consensus.migration.ConsensusMigrationMutationHelper.SplitConsumer;
import org.apache.cassandra.service.consensus.migration.ConsensusMigrationMutationHelper.SplitMutations;
import org.apache.cassandra.service.consensus.migration.ConsensusRequestRouter;
import org.apache.cassandra.service.consensus.migration.ConsensusRequestRouter.ConsensusRoutingDecision;
import org.apache.cassandra.service.consensus.migration.ConsensusRequestRouter.SplitReads;
import org.apache.cassandra.service.consensus.migration.TransactionalMigrationFromMode;
import org.apache.cassandra.service.paxos.Ballot;
import org.apache.cassandra.service.paxos.Commit;
import org.apache.cassandra.service.paxos.ContentionStrategy;
import org.apache.cassandra.service.paxos.Paxos;
import org.apache.cassandra.service.paxos.PaxosState;
import org.apache.cassandra.service.paxos.v1.PrepareCallback;
import org.apache.cassandra.service.paxos.v1.ProposeCallback;
import org.apache.cassandra.service.reads.AbstractReadExecutor;
import org.apache.cassandra.service.reads.InlineReads;
import org.apache.cassandra.service.reads.ReadCallback;
import org.apache.cassandra.service.reads.ReadCoordinator;
import org.apache.cassandra.service.reads.range.RangeCommands;
import org.apache.cassandra.service.reads.repair.ReadRepair;
import org.apache.cassandra.service.reads.thresholds.CoordinatorWarnings;
import org.apache.cassandra.service.writes.thresholds.CoordinatorWriteWarnings;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.membership.NodeState;
import org.apache.cassandra.tcm.ownership.VersionedEndpoints;
import org.apache.cassandra.tracing.Tracing;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.transport.InlineRequests;
import org.apache.cassandra.transport.NativeLoops;
import org.apache.cassandra.triggers.TriggerExecutor;
import org.apache.cassandra.utils.Clock;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.JVMStabilityInspector;
import org.apache.cassandra.utils.MBeanWrapper;
import org.apache.cassandra.utils.MonotonicClock;
import org.apache.cassandra.utils.NoSpamLogger;
import org.apache.cassandra.utils.Pair;
import org.apache.cassandra.utils.Throwables;
import org.apache.cassandra.utils.TimeUUID;
import org.apache.cassandra.utils.concurrent.AsyncPromise;
import org.apache.cassandra.utils.concurrent.CountDownLatch;
import org.apache.cassandra.utils.concurrent.Future;
import org.apache.cassandra.utils.concurrent.ImmediateFuture;
import org.apache.cassandra.utils.concurrent.UncheckedInterruptedException;

import io.netty.channel.EventLoop;

import static accord.primitives.Txn.Kind.Read;
import static com.google.common.base.Preconditions.checkNotNull;
import static com.google.common.collect.Iterables.concat;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.NANOSECONDS;
import static org.apache.cassandra.db.ConsistencyLevel.SERIAL;
import static org.apache.cassandra.db.partitions.PartitionIterators.singletonIterator;
import static org.apache.cassandra.metrics.CassandraMetricsRegistry.Metrics;
import static org.apache.cassandra.metrics.ClientRequestsMetricsHolder.casReadMetrics;
import static org.apache.cassandra.metrics.ClientRequestsMetricsHolder.casWriteMetrics;
import static org.apache.cassandra.metrics.ClientRequestsMetricsHolder.readMetrics;
import static org.apache.cassandra.metrics.ClientRequestsMetricsHolder.readMetricsForLevel;
import static org.apache.cassandra.metrics.ClientRequestsMetricsHolder.viewWriteMetrics;
import static org.apache.cassandra.metrics.ClientRequestsMetricsHolder.writeMetrics;
import static org.apache.cassandra.metrics.ClientRequestsMetricsHolder.writeMetricsForLevel;
import static org.apache.cassandra.net.Message.out;
import static org.apache.cassandra.net.NoPayload.noPayload;
import static org.apache.cassandra.net.Verb.BATCH_STORE_REQ;
import static org.apache.cassandra.net.Verb.MUTATION_REQ;
import static org.apache.cassandra.net.Verb.PAXOS_COMMIT_REQ;
import static org.apache.cassandra.net.Verb.PAXOS_PREPARE_REQ;
import static org.apache.cassandra.net.Verb.PAXOS_PROPOSE_REQ;
import static org.apache.cassandra.net.Verb.SCHEMA_VERSION_REQ;
import static org.apache.cassandra.net.Verb.TRUNCATE_REQ;
import static org.apache.cassandra.service.BatchlogResponseHandler.BatchlogCleanup;
import static org.apache.cassandra.service.StorageProxy.ConsensusAttemptResult.RETRY_NEW_PROTOCOL;
import static org.apache.cassandra.service.StorageProxy.ConsensusAttemptResult.casResult;
import static org.apache.cassandra.service.StorageProxy.ConsensusAttemptResult.serialReadResult;
import static org.apache.cassandra.service.accord.txn.TxnResult.Kind.range_read;
import static org.apache.cassandra.service.accord.txn.TxnResult.Kind.retry_new_protocol;
import static org.apache.cassandra.service.consensus.migration.ConsensusMigrationMutationHelper.mutateWithAccordAsync;
import static org.apache.cassandra.service.consensus.migration.ConsensusMigrationMutationHelper.splitMutationsIntoAccordAndNormal;
import static org.apache.cassandra.service.consensus.migration.ConsensusRequestRouter.getTableMetadata;
import static org.apache.cassandra.service.consensus.migration.ConsensusRequestRouter.shouldReadEphemerally;
import static org.apache.cassandra.service.consensus.migration.ConsensusRequestRouter.splitReadsIntoAccordAndNormal;
import static org.apache.cassandra.service.paxos.Ballot.Flag.GLOBAL;
import static org.apache.cassandra.service.paxos.Ballot.Flag.LOCAL;
import static org.apache.cassandra.service.paxos.BallotGenerator.Global.nextBallot;
import static org.apache.cassandra.service.paxos.v1.PrepareVerbHandler.doPrepare;
import static org.apache.cassandra.service.paxos.v1.ProposeVerbHandler.doPropose;
import static org.apache.cassandra.utils.Clock.Global.currentTimeMillis;
import static org.apache.cassandra.utils.Clock.Global.nanoTime;
import static org.apache.cassandra.utils.LocalizeString.toUpperCaseLocalized;
import static org.apache.cassandra.utils.MonotonicClock.Global.approxTime;
import static org.apache.cassandra.utils.Throwables.getStackTraceAsToString;
import static org.apache.cassandra.utils.Throwables.unchecked;
import static org.apache.cassandra.utils.TimeUUID.Generator.nextTimeUUID;
import static org.apache.cassandra.utils.concurrent.CountDownLatch.newCountDownLatch;
import static org.apache.commons.lang3.StringUtils.join;

public class StorageProxy implements StorageProxyMBean
{
    public static final String MBEAN_NAME = "org.apache.cassandra.db:type=StorageProxy";
    private static final Logger logger = LoggerFactory.getLogger(StorageProxy.class);

    public static final String UNREACHABLE = "UNREACHABLE";

    private static final int FAILURE_LOGGING_INTERVAL_SECONDS = CassandraRelevantProperties.FAILURE_LOGGING_INTERVAL_SECONDS.getInt();
    private static final String UNSAFE_MIXED_MUTATIONS_MSG = "Mutations look to have different time sources, some are using 'USING TIMESTAMP' and others are using the server timestamp; writes to the Accord table will not be linearizable while using transactions.  To allow this behavior set accord.mixed_time_source_handling=log or ignore";

    private static final WritePerformer standardWritePerformer;
    private static final WritePerformer counterWritePerformer;
    private static final WritePerformer counterWriteOnCoordinatorPerformer;

    public static final StorageProxy instance = new StorageProxy();

    private static volatile int maxHintsInProgress = 128 * FBUtilities.getAvailableProcessors();
    private static final CacheLoader<InetAddressAndPort, AtomicInteger> hintsInProgress = new CacheLoader<InetAddressAndPort, AtomicInteger>()
    {
        public AtomicInteger load(InetAddressAndPort inetAddress)
        {
            return new AtomicInteger(0);
        }
    };

    private static final DenylistMetrics denylistMetrics = new DenylistMetrics();

    private static final PartitionDenylist partitionDenylist = new PartitionDenylist();

    private volatile long logBlockingReadRepairAttemptsUntilNanos = Long.MIN_VALUE;

    private StorageProxy()
    {
    }

    static
    {
        MBeanWrapper.instance.registerMBean(instance, MBEAN_NAME);
        HintsService.instance.registerMBean();

        standardWritePerformer = (mutation, targets, responseHandler, localDataCenter, requestTime) ->
        {
            assert mutation instanceof Mutation;
            sendToHintedReplicas((Mutation) mutation, targets, responseHandler, localDataCenter, Stage.MUTATION, requestTime);
        };

        /*
         * We execute counter writes in 2 places: either directly in the coordinator node if it is a replica, or
         * in CounterMutationVerbHandler on a replica othewise. The write must be executed on the COUNTER_MUTATION stage
         * but on the latter case, the verb handler already run on the COUNTER_MUTATION stage, so we must not execute the
         * underlying on the stage otherwise we risk a deadlock. Hence two different performer.
         */
        counterWritePerformer = (mutation, targets, responseHandler, localDataCenter, requestTime) ->
        {
            EndpointsForToken selected = targets.contacts().withoutSelf();
            Replicas.temporaryAssertFull(selected); // TODO CASSANDRA-14548
            counterWriteTask(mutation, targets.withContacts(selected), responseHandler, localDataCenter, requestTime).run();
        };

        counterWriteOnCoordinatorPerformer = (mutation, targets, responseHandler, localDataCenter, requestTime) ->
        {
            EndpointsForToken selected = targets.contacts().withoutSelf();
            Replicas.temporaryAssertFull(selected); // TODO CASSANDRA-14548
            Stage.COUNTER_MUTATION.executor()
                                  .execute(counterWriteTask(mutation, targets.withContacts(selected), responseHandler, localDataCenter, requestTime));
        };


        ReadRepairMetrics.init();

        if (!Paxos.isLinearizable())
        {
            logger.warn("This node was started with paxos variant {}. SERIAL (and LOCAL_SERIAL) reads coordinated by this node " +
                        "will not offer linearizability (see CASSANDRA-12126 for details on what this means) with " +
                        "respect to other SERIAL operations. Please note that with this variant, SERIAL reads will be " +
                        "slower than QUORUM reads, yet offer no additional guarantees. This flag should only be used in " +
                        "the restricted case of upgrading from a pre-CASSANDRA-12126 version, and only if you " +
                        "understand the tradeoff.", Paxos.getPaxosVariant());
        }
    }

    /**
     * Apply @param updates if and only if the current values in the row for @param key
     * match the provided @param conditions.  The algorithm is "raw" Paxos: that is, Paxos
     * minus leader election -- any node in the cluster may propose changes for any row,
     * which (that is, the row) is the unit of values being proposed, not single columns.
     *
     * The Paxos cohort is only the replicas for the given key, not the entire cluster.
     * So we expect performance to be reasonable, but CAS is still intended to be used
     * "when you really need it," not for all your updates.
     *
     * There are three phases to Paxos:
     *  1. Prepare: the coordinator generates a ballot (timeUUID in our case) and asks replicas to (a) promise
     *     not to accept updates from older ballots and (b) tell us about the most recent update it has already
     *     accepted.
     *  2. Accept: if a majority of replicas respond, the coordinator asks replicas to accept the value of the
     *     highest proposal ballot it heard about, or a new value if no in-progress proposals were reported.
     *  3. Commit (Learn): if a majority of replicas acknowledge the accept request, we can commit the new
     *     value.
     *
     *  Commit procedure is not covered in "Paxos Made Simple," and only briefly mentioned in "Paxos Made Live,"
     *  so here is our approach:
     *   3a. The coordinator sends a commit message to all replicas with the ballot and value.
     *   3b. Because of 1-2, this will be the highest-seen commit ballot.  The replicas will note that,
     *       and send it with subsequent promise replies.  This allows us to discard acceptance records
     *       for successfully committed replicas, without allowing incomplete proposals to commit erroneously
     *       later on.
     *
     *  Note that since we are performing a CAS rather than a simple update, we perform a read (of committed
     *  values) between the prepare and accept phases.  This gives us a slightly longer window for another
     *  coordinator to come along and trump our own promise with a newer one but is otherwise safe.
     *
     * @param keyspaceName the keyspace for the CAS
     * @param cfName the column family for the CAS
     * @param key the row key for the row to CAS
     * @param request the conditions for the CAS to apply as well as the update to perform if the conditions hold.
     * @param consistencyForPaxos the consistency for the paxos prepare and propose round. This can only be either SERIAL or LOCAL_SERIAL.
     * @param consistencyForCommit the consistency for write done during the commit phase. This can be anything, except SERIAL or LOCAL_SERIAL.
     *
     * @return null if the operation succeeds in updating the row, or the current values corresponding to conditions.
     * (since, if the CAS doesn't succeed, it means the current value do not match the conditions).
     */
    public static RowIterator cas(String keyspaceName,
                                  String cfName,
                                  DecoratedKey key,
                                  CASRequest request,
                                  ConsistencyLevel consistencyForPaxos,
                                  ConsistencyLevel consistencyForCommit,
                                  ClientState clientState,
                                  long nowInSeconds,
                                  Dispatcher.RequestTime requestTime)
    throws UnavailableException, IsBootstrappingException, RequestFailureException, RequestTimeoutException, InvalidRequestException, CasWriteUnknownResultException
    {
        if (DatabaseDescriptor.getPartitionDenylistEnabled() && DatabaseDescriptor.getDenylistWritesEnabled() && !partitionDenylist.isKeyPermitted(keyspaceName, cfName, key.getKey()))
        {
            denylistMetrics.incrementWritesRejected();
            throw new InvalidRequestException(String.format("Unable to CAS write to denylisted partition [0x%s] in %s/%s",
                                                            key, keyspaceName, cfName));
        }

        ConsensusAttemptResult lastAttemptResult = null;
        do
        {
            ClusterMetadata cm = ClusterMetadata.current();
            TableMetadata metadata = Schema.instance.validateTable(keyspaceName, cfName);
            ConsensusRoutingDecision decision = consensusRouting(cm, metadata, key, consistencyForPaxos, requestTime, true);
            switch (decision.target)
            {
                case paxosV2:
                    lastAttemptResult = Paxos.cas(key,
                                                  request,
                                                  consistencyForPaxos,
                                                  consistencyForCommit,
                                                  clientState,
                                                  requestTime,
                                                  decision.minHLC);
                    break;
                case paxosV1:
                    lastAttemptResult = legacyCas(metadata,
                                                  key,
                                                  request,
                                                  consistencyForPaxos,
                                                  consistencyForCommit,
                                                  clientState,
                                                  nowInSeconds,
                                                  requestTime);
                    break;
                case accord:
                    Txn txn = request.toAccordTxn(cm,
                                                  consistencyForPaxos,
                                                  consistencyForCommit,
                                                  clientState,
                                                  nowInSeconds);
                    IAccordService accordService = AccordService.instance();
                    TxnResult txnResult = accordService.coordinate(metadata.epoch.getEpoch(),
                                                                   txn,
                                                                   consistencyForPaxos,
                                                                   requestTime,
                                                                   decision.minHLC);
                    lastAttemptResult = request.toCasResult(txnResult);
                    break;
                default:
                    throw new IllegalStateException("Unsupported consensus " + decision);
            }
        } while (lastAttemptResult.shouldRetryOnNewConsensusProtocol);
        return lastAttemptResult.casResult;
    }

    private static ConsensusAttemptResult legacyCas(TableMetadata metadata,
                                                    DecoratedKey key,
                                                    CASRequest request,
                                                    ConsistencyLevel consistencyForPaxos,
                                                    ConsistencyLevel consistencyForCommit,
                                                    ClientState clientState,
                                                    long nowInSeconds,
                                                    Dispatcher.RequestTime requestTime)
    throws UnavailableException, IsBootstrappingException, RequestFailureException, RequestTimeoutException, InvalidRequestException
    {
        try
        {
            Function<Ballot, Pair<PartitionUpdate, RowIterator>> updateProposer = ballot ->
            {
                // read the current values and check they validate the conditions
                Tracing.trace("Reading existing values for CAS precondition");
                SinglePartitionReadCommand readCommand = request.readCommand(nowInSeconds);
                ConsistencyLevel readConsistency = consistencyForPaxos == ConsistencyLevel.LOCAL_SERIAL ? ConsistencyLevel.LOCAL_QUORUM : ConsistencyLevel.QUORUM;

                FilteredPartition current;
                try (RowIterator rowIter = readOne(readCommand, readConsistency, requestTime))
                {
                    current = FilteredPartition.create(rowIter);
                }

                if (!request.appliesTo(current))
                {
                    Tracing.trace("CAS precondition does not match current values {}", current);
                    casWriteMetrics.conditionNotMet.inc();
                    return Pair.create(PartitionUpdate.emptyUpdate(metadata, key), current.rowIterator(false));
                }

                // Create the desired updates
                PartitionUpdate updates = request.makeUpdates(current, clientState, ballot);

                // Update the metrics before triggers potentially add mutations.
                ClientRequestSizeMetrics.recordRowAndColumnCountMetrics(updates);

                long size = updates.dataSize();
                casWriteMetrics.mutationSize.update(size);
                writeMetricsForLevel(consistencyForPaxos).mutationSize.update(size);

                // Apply triggers to cas updates. A consideration here is that
                // triggers emit Mutations, and so a given trigger implementation
                // may generate mutations for partitions other than the one this
                // paxos round is scoped for. In this case, TriggerExecutor will
                // validate that the generated mutations are targetted at the same
                // partition as the initial updates and reject (via an
                // InvalidRequestException) any which aren't.
                updates = TriggerExecutor.instance.execute(updates);

                return Pair.create(updates, null);
            };

            return casResult(doPaxos(metadata,
                                     key,
                                     consistencyForPaxos,
                                     consistencyForCommit,
                                     consistencyForCommit,
                                     requestTime,
                                     casWriteMetrics,
                                     updateProposer));
        }
        catch (CasWriteUnknownResultException e)
        {
            casWriteMetrics.unknownResult.mark();
            throw e;
        }
        catch (CasWriteTimeoutException wte)
        {
            casWriteMetrics.timeouts.mark();
            writeMetricsForLevel(consistencyForPaxos).timeouts.mark();
            throw new CasWriteTimeoutException(wte.writeType, wte.consistency, wte.received, wte.blockFor, wte.contentions);
        }
        catch (ReadTimeoutException e)
        {
            casWriteMetrics.timeouts.mark();
            writeMetricsForLevel(consistencyForPaxos).timeouts.mark();
            throw e;
        }
        catch (ReadAbortException e)
        {
            casWriteMetrics.markAbort(e);
            writeMetricsForLevel(consistencyForPaxos).markAbort(e);
            throw e;
        }
        catch (WriteFailureException | ReadFailureException e)
        {
            casWriteMetrics.failures.mark();
            writeMetricsForLevel(consistencyForPaxos).failures.mark();
            throw e;
        }
        catch (UnavailableException e)
        {
            casWriteMetrics.unavailables.mark();
            writeMetricsForLevel(consistencyForPaxos).unavailables.mark();
            throw e;
        }
        finally
        {
            // We track latency based on request processing time, since the amount of time that request spends in the queue
            // is not a representative metric of replica performance.
            long latency = nanoTime() - requestTime.startedAtNanos();
            casWriteMetrics.addNano(latency);
            writeMetricsForLevel(consistencyForPaxos).addNano(latency);
        }
    }

    private static void recordCasContention(TableMetadata table,
                                            DecoratedKey key,
                                            CASClientRequestMetrics casMetrics,
                                            int contentions)
    {
        if (contentions == 0)
            return;

        casMetrics.contention.update(contentions);
        Keyspace.open(table.keyspace)
                .getColumnFamilyStore(table.name)
                .metric
                .topCasPartitionContention
                .addSample(key.getKey(), contentions);
    }

    /**
     * Performs the Paxos rounds for a given proposal, retrying when preempted until the timeout.
     *
     * <p>The main 'configurable' of this method is the {@code createUpdateProposal} method: it is called by the method
     * once a ballot has been successfully 'prepared' to generate the update to 'propose' (and commit if the proposal is
     * successful). That method also generates the result that the whole method will return. Note that due to retrying,
     * this method may be called multiple times and does not have to return the same results.
     *
     * @param metadata the table to update with Paxos.
     * @param key the partition updated.
     * @param consistencyForPaxos the serial consistency of the operation (either {@link ConsistencyLevel#SERIAL} or
     *     {@link ConsistencyLevel#LOCAL_SERIAL}).
     * @param consistencyForReplayCommits the consistency for the commit phase of "replayed" in-progress operations.
     * @param consistencyForCommit the consistency for the commit phase of _this_ operation update.
     * @param requestTime the nano time for the start of the query this is part of. This is the base time for
     *     timeouts.
     * @param casMetrics the metrics to update for this operation.
     * @param createUpdateProposal method called after a successful 'prepare' phase to obtain 1) the actual update of
     *     this operation and 2) the result that the whole method should return. This can return {@code null} in the
     *     special where, after having "prepared" (and thus potentially replayed in-progress upgdates), we don't want
     *     to propose anything (the whole method then return {@code null}).
     * @return the second element of the pair returned by {@code createUpdateProposal} (for the last call of that method
     *     if that method is called multiple times due to retries).
     */
    private static RowIterator doPaxos(TableMetadata metadata,
                                       DecoratedKey key,
                                       ConsistencyLevel consistencyForPaxos,
                                       ConsistencyLevel consistencyForReplayCommits,
                                       ConsistencyLevel consistencyForCommit,
                                       Dispatcher.RequestTime requestTime,
                                       CASClientRequestMetrics casMetrics,
                                       Function<Ballot, Pair<PartitionUpdate, RowIterator>> createUpdateProposal)
    throws UnavailableException, IsBootstrappingException, RequestFailureException, RequestTimeoutException, InvalidRequestException
    {
        int contentions = 0;
        Keyspace keyspace = Keyspace.open(metadata.keyspace);
        AbstractReplicationStrategy latestRs = keyspace.getReplicationStrategy();
        try
        {
            consistencyForPaxos.validateForCas();
            consistencyForReplayCommits.validateForCasCommit(latestRs);
            consistencyForCommit.validateForCasCommit(latestRs);

            long timeoutNanos = DatabaseDescriptor.getCasContentionTimeout(NANOSECONDS);
            long deadline = requestTime.computeDeadline(timeoutNanos);
            while (nanoTime() < deadline)
            {
                // for simplicity, we'll do a single liveness check at the start of each attempt
                ReplicaPlan.ForPaxosWrite replicaPlan = ReplicaPlans.forPaxos(keyspace, key, consistencyForPaxos);
                latestRs = replicaPlan.replicationStrategy();
                PaxosBallotAndContention pair = beginAndRepairPaxos(requestTime,
                                                                    key,
                                                                    metadata,
                                                                    replicaPlan,
                                                                    consistencyForPaxos,
                                                                    consistencyForReplayCommits,
                                                                    casMetrics);

                final Ballot ballot = pair.ballot;
                contentions += pair.contentions;

                Pair<PartitionUpdate, RowIterator> proposalPair = createUpdateProposal.apply(ballot);
                // See method javadoc: null here is code for "stop here and return null".
                if (proposalPair == null)
                    return null;

                Commit proposal = Commit.newProposal(ballot, proposalPair.left);
                Tracing.trace("CAS precondition is met; proposing client-requested updates for {}", ballot);
                if (proposePaxos(proposal, replicaPlan, true, requestTime))
                {
                    // We skip committing accepted updates when they are empty. This is an optimization which works
                    // because we also skip replaying those same empty update in beginAndRepairPaxos (see the longer
                    // comment there). As empty update are somewhat common (serial reads and non-applying CAS propose
                    // them), this is worth bothering.
                    if (!proposal.update.isEmpty())
                        commitPaxos(proposal, consistencyForCommit, true, requestTime);
                    RowIterator result = proposalPair.right;
                    if (result != null)
                        Tracing.trace("CAS did not apply");
                    else
                        Tracing.trace("CAS applied successfully");
                    return result;
                }

                Tracing.trace("Paxos proposal not accepted (pre-empted by a higher ballot)");
                contentions++;

                Uninterruptibles.sleepUninterruptibly(ThreadLocalRandom.current().nextInt(100), TimeUnit.MILLISECONDS);
                // continue to retry
            }
        }
        catch (CasWriteTimeoutException e)
        {
            // Might be thrown by beginRepairAndPaxos. In that case, any contention that happened within the method and
            // led up to the timeout was not accounted in our local 'contentions' variable and we add it now so it the
            // contention recorded in the finally is correct.
            contentions += e.contentions;
            throw e;
        }
        catch (WriteTimeoutException e)
        {
            // Might be thrown by proposePaxos or commitPaxos
            throw new CasWriteTimeoutException(e.writeType, e.consistency, e.received, e.blockFor, contentions);
        }
        finally
        {
            recordCasContention(metadata, key, casMetrics, contentions);
        }

        throw new CasWriteTimeoutException(WriteType.CAS, consistencyForPaxos, 0, consistencyForPaxos.blockFor(latestRs), contentions);
    }

    /**
     * begin a Paxos session by sending a prepare request and completing any in-progress requests seen in the replies
     *
     * @return the Paxos ballot promised by the replicas if no in-progress requests were seen and a quorum of
     * nodes have seen the mostRecentCommit.  Otherwise, return null.
     */
    private static PaxosBallotAndContention beginAndRepairPaxos(Dispatcher.RequestTime requestTime,
                                                                DecoratedKey key,
                                                                TableMetadata metadata,
                                                                ReplicaPlan.ForPaxosWrite paxosPlan,
                                                                ConsistencyLevel consistencyForPaxos,
                                                                ConsistencyLevel consistencyForCommit,
                                                                CASClientRequestMetrics casMetrics)
    throws WriteTimeoutException, WriteFailureException
    {
        long timeoutNanos = DatabaseDescriptor.getCasContentionTimeout(NANOSECONDS);

        PrepareCallback summary = null;
        int contentions = 0;
        long deadline = requestTime.computeDeadline(timeoutNanos);
        while (nanoTime() < deadline)
        {
            // We want a timestamp that is guaranteed to be unique for that node (so that the ballot is globally unique), but if we've got a prepare rejected
            // already we also want to make sure we pick a timestamp that has a chance to be promised, i.e. one that is greater that the most recently known
            // in progress (#5667). Lastly, we don't want to use a timestamp that is older than the last one assigned by ClientState or operations may appear
            // out-of-order (#7801).
            long minTimestampMicrosToUse = summary == null ? Long.MIN_VALUE : 1 + summary.mostRecentInProgressCommit.ballot.unixMicros();
            // Note that ballotMicros is not guaranteed to be unique if two proposal are being handled concurrently by the same coordinator. But we still
            // need ballots to be unique for each proposal so we have to use getRandomTimeUUIDFromMicros.
            Ballot ballot = nextBallot(minTimestampMicrosToUse, consistencyForPaxos == SERIAL ? GLOBAL : LOCAL);

            // prepare
            try
            {
                Tracing.trace("Preparing {}", ballot);
                Commit toPrepare = Commit.newPrepare(key, metadata, ballot);
                summary = preparePaxos(toPrepare, paxosPlan, requestTime);
                if (!summary.promised)
                {
                    Tracing.trace("Some replicas have already promised a higher ballot than ours; aborting");
                    contentions++;
                    // sleep a random amount to give the other proposer a chance to finish
                    Uninterruptibles.sleepUninterruptibly(ThreadLocalRandom.current().nextInt(100), MILLISECONDS);
                    continue;
                }

                Commit inProgress = summary.mostRecentInProgressCommit;
                Commit mostRecent = summary.mostRecentCommit;

                // If we have an in-progress ballot greater than the MRC we know, then it's an in-progress round that
                // needs to be completed, so do it.
                // One special case we make is for update that are empty (which are proposed by serial reads and
                // non-applying CAS). While we could handle those as any other updates, we can optimize this somewhat by
                // neither committing those empty updates, nor replaying in-progress ones. The reasoning is this: as the
                // update is empty, we have nothing to apply to storage in the commit phase, so the only reason to commit
                // would be to update the MRC. However, if we skip replaying those empty updates, then we don't need to
                // update the MRC for following updates to make progress (that is, if we didn't had the empty update skip
                // below _but_ skipped updating the MRC on empty updates, then we'd be stuck always proposing that same
                // empty update). And the reason skipping that replay is safe is that when an operation tries to propose
                // an empty value, there can be only 2 cases:
                //  1) the propose succeed, meaning a quorum of nodes accept it, in which case we are guaranteed no earlier
                //     pending operation can ever be replayed (which is what we want to guarantee with the empty update).
                //  2) the propose does not succeed. But then the operation proposing the empty update will not succeed
                //     either (it will retry or ultimately timeout), and we're actually ok if earlier pending operation gets
                //     replayed in that case.
                // Tl;dr, it is safe to skip committing empty updates _as long as_ we also skip replying them below. And
                // doing is more efficient, so we do so.
                if (!inProgress.update.isEmpty() && inProgress.isAfter(mostRecent))
                {
                    Tracing.trace("Finishing incomplete paxos round {}", inProgress);
                    casMetrics.unfinishedCommit.inc();
                    Commit refreshedInProgress = Commit.newProposal(ballot, inProgress.update);
                    if (proposePaxos(refreshedInProgress, paxosPlan, false, requestTime))
                    {
                        commitPaxos(refreshedInProgress, consistencyForCommit, false, requestTime);
                    }
                    else
                    {
                        Tracing.trace("Some replicas have already promised a higher ballot than ours; aborting");
                        // sleep a random amount to give the other proposer a chance to finish
                        contentions++;
                        Uninterruptibles.sleepUninterruptibly(ThreadLocalRandom.current().nextInt(100), MILLISECONDS);
                    }
                    continue;
                }

                // To be able to propose our value on a new round, we need a quorum of replica to have learn the previous one. Why is explained at:
                // https://issues.apache.org/jira/browse/CASSANDRA-5062?focusedCommentId=13619810&page=com.atlassian.jira.plugin.system.issuetabpanels:comment-tabpanel#comment-13619810)
                // Since we waited for quorum nodes, if some of them haven't seen the last commit (which may just be a timing issue, but may also
                // mean we lost messages), we pro-actively "repair" those nodes, and retry.
                Iterable<InetAddressAndPort> missingMRC = summary.replicasMissingMostRecentCommit(metadata);
                if (Iterables.size(missingMRC) > 0)
                {
                    Tracing.trace("Repairing replicas that missed the most recent commit");
                    sendCommit(mostRecent, consistencyForPaxos, missingMRC);
                    // TODO: provided commits don't invalid the prepare we just did above (which they don't), we could just wait
                    // for all the missingMRC to acknowledge this commit and then move on with proposing our value. But that means
                    // adding the ability to have commitPaxos block, which is exactly CASSANDRA-5442 will do. So once we have that
                    // latter ticket, we can pass CL.ALL to the commit above and remove the 'continue'.
                    continue;
                }

                return new PaxosBallotAndContention(ballot, contentions);
            }
            catch (WriteTimeoutException e)
            {
                // We're still doing preparation for the paxos rounds, so we want to use the CAS (see CASSANDRA-8672)
                throw new CasWriteTimeoutException(WriteType.CAS, e.consistency, e.received, e.blockFor, contentions);
            }
        }

        throw new CasWriteTimeoutException(WriteType.CAS, consistencyForPaxos, 0, consistencyForPaxos.blockFor(paxosPlan.replicationStrategy()), contentions);
    }

    /**
     * Unlike commitPaxos, this does not wait for replies
     */
    private static void sendCommit(Commit commit, ConsistencyLevel consistencyForPaxos, Iterable<InetAddressAndPort> replicas)
    {
        Message<Commit> message = Message.out(PAXOS_COMMIT_REQ, commit);
        for (InetAddressAndPort target : replicas)
            MessagingService.instance().send(message, target);
    }

    private static PrepareCallback preparePaxos(Commit toPrepare, ReplicaPlan.ForPaxosWrite replicaPlan, Dispatcher.RequestTime requestTime)
    throws WriteTimeoutException
    {
        PrepareCallback callback = new PrepareCallback(toPrepare.update.partitionKey(), toPrepare.update.metadata(), replicaPlan.requiredParticipants(), replicaPlan.consistencyLevel(), requestTime);
        Message<Commit> message = Message.out(PAXOS_PREPARE_REQ, toPrepare);

        boolean hasLocalRequest = false;
        for (Replica replica: replicaPlan.contacts())
        {
            if (replica.isSelf())
            {
                hasLocalRequest = true;
                PAXOS_PREPARE_REQ.stage.execute(() -> {
                    try
                    {
                        callback.onResponse(message.responseWith(doPrepare(toPrepare)));
                    }
                    catch (Exception ex)
                    {
                        logger.error("Failed paxos prepare locally", ex);
                    }
                });
            }
            else
            {
                MessagingService.instance().sendWithCallback(message, replica.endpoint(), callback);
            }
        }

        if (hasLocalRequest)
            writeMetrics.localRequests.mark();
        else
            writeMetrics.remoteRequests.mark();

        callback.await();
        return callback;
    }

    /**
     * Propose the {@param proposal} accoding to the {@param replicaPlan}.
     * When {@param backoffIfPartial} is true, the proposer backs off when seeing the proposal being accepted by some but not a quorum.
     * The result of the cooresponding CAS in uncertain as the accepted proposal may or may not be spread to other nodes in later rounds.
     */
    private static boolean proposePaxos(Commit proposal, ReplicaPlan.ForPaxosWrite replicaPlan, boolean backoffIfPartial, Dispatcher.RequestTime requestTime)
    throws WriteTimeoutException, CasWriteUnknownResultException
    {
        ProposeCallback callback = new ProposeCallback(replicaPlan.contacts().size(), replicaPlan.requiredParticipants(), !backoffIfPartial, replicaPlan.consistencyLevel(), requestTime);
        Message<Commit> message = Message.out(PAXOS_PROPOSE_REQ, proposal);

        for (Replica replica : replicaPlan.contacts())
        {
            if (replica.isSelf())
            {
                PAXOS_PROPOSE_REQ.stage.execute(() -> {
                    try
                    {
                        Message<Boolean> response = message.responseWith(doPropose(proposal));
                        callback.onResponse(response);
                    }
                    catch (Exception ex)
                    {
                        logger.error("Failed paxos propose locally", ex);
                    }
                });
            }
            else
            {
                MessagingService.instance().sendWithCallback(message, replica.endpoint(), callback);
            }
        }
        callback.await();

        if (callback.isSuccessful())
            return true;

        if (backoffIfPartial && !callback.isFullyRefused())
            throw new CasWriteUnknownResultException(replicaPlan.consistencyLevel(), callback.getAcceptCount(), replicaPlan.requiredParticipants());

        return false;
    }

    private static void commitPaxos(Commit proposal, ConsistencyLevel consistencyLevel, boolean allowHints, Dispatcher.RequestTime requestTime) throws WriteTimeoutException
    {
        boolean shouldBlock = consistencyLevel != ConsistencyLevel.ANY;
        Keyspace keyspace = Keyspace.open(proposal.update.metadata().keyspace);

        Token tk = proposal.update.partitionKey().getToken();

        AbstractWriteResponseHandler<Commit> responseHandler = null;
        // NOTE: this ReplicaPlan is a lie, this usage of ReplicaPlan could do with being clarified - the selected() collection is essentially (I think) never used
        ReplicaPlan.ForWrite replicaPlan = ReplicaPlans.forWrite(keyspace, consistencyLevel, tk, ReplicaPlans.writeAll);
        if (shouldBlock)
        {
            AbstractReplicationStrategy rs = replicaPlan.replicationStrategy();
            responseHandler = rs.getWriteResponseHandler(replicaPlan, null, WriteType.SIMPLE, proposal::makeMutation, requestTime);
        }

        Message<Commit> message = Message.outWithFlag(PAXOS_COMMIT_REQ, proposal, MessageFlag.CALL_BACK_ON_FAILURE);
        for (Replica replica : replicaPlan.liveAndDown())
        {
            InetAddressAndPort destination = replica.endpoint();
            checkHintOverload(replica);

            if (replicaPlan.isAlive(replica))
            {
                if (shouldBlock)
                {
                    if (replica.isSelf())
                        commitPaxosLocal(replica, message, responseHandler, requestTime);
                    else
                        MessagingService.instance().sendWriteWithCallback(message, replica, responseHandler);
                }
                else
                {
                    MessagingService.instance().send(message, destination);
                }
            }
            else
            {
                if (responseHandler != null)
                {
                    responseHandler.expired();
                }
                if (allowHints && shouldHint(replica))
                {
                    submitHint(proposal.makeMutation(), replica, null);
                }
            }
        }

        if (shouldBlock)
            responseHandler.get();
    }

    /**
     * Commit a PAXOS task locally, and if the task times out rather then submitting a real hint
     * submit a fake one that executes immediately on the mutation stage, but generates the necessary backpressure
     * signal for hints
     */
    private static void commitPaxosLocal(Replica localReplica, final Message<Commit> message, final AbstractWriteResponseHandler<?> responseHandler, Dispatcher.RequestTime requestTime)
    {
        PAXOS_COMMIT_REQ.stage.maybeExecuteImmediately(new LocalMutationRunnable(localReplica, requestTime)
        {
            public void runMayThrow()
            {
                try
                {
                    PaxosState.commitDirect(message.payload);
                    if (responseHandler != null)
                        responseHandler.onResponse(null);
                }
                catch (Exception ex)
                {
                    if (!(ex instanceof WriteTimeoutException))
                        logger.error("Failed to apply paxos commit locally : ", ex);
                    responseHandler.onFailure(FBUtilities.getBroadcastAddressAndPort(), RequestFailure.forException(ex));
                }
            }

            @Override
            public String description()
            {
                return "Paxos " + message.payload.toString();
            }

            @Override
            protected Verb verb()
            {
                return PAXOS_COMMIT_REQ;
            }
        });
    }

    /**
     * Use this method to have these Mutations applied
     * across all replicas. This method will take care
     * of the possibility of a replica being down and hint
     * the data across to some other replica.
     *
     * @param mutations the mutations to be applied across the replicas
     * @param consistencyLevel the consistency level for the operation
     * @param requestTime object holding times when request got enqueued and started execution
     */
    public static void mutate(List<? extends IMutation> mutations, ConsistencyLevel consistencyLevel, Dispatcher.RequestTime requestTime)
    throws UnavailableException, OverloadedException, WriteTimeoutException, WriteFailureException
    {
        Tracing.trace("Determining replicas for mutation");
        final String localDataCenter = DatabaseDescriptor.getLocator().local().datacenter;

        AbstractWriteResponseHandler<IMutation>[] responseHandlers = new AbstractWriteResponseHandler[mutations.size()];
        WriteType plainWriteType = mutations.size() <= 1 ? WriteType.SIMPLE : WriteType.UNLOGGED_BATCH;

        try
        {
            int j = 0;
            for (IMutation mutation : mutations)
            {
                if (mutation instanceof CounterMutation)
                    responseHandlers[j++] = mutateCounter((CounterMutation)mutation, localDataCenter, requestTime);
                else
                    responseHandlers[j++] = performWrite(mutation, consistencyLevel, localDataCenter, standardWritePerformer, null, plainWriteType, requestTime);
            }

            // upgrade to full quorum any failed cheap quorums
            for (int i = 0 ; i < mutations.size() ; ++i)
            {
                if (!(mutations.get(i) instanceof CounterMutation)) // at the moment, only non-counter writes support cheap quorums
                    responseHandlers[i].maybeTryAdditionalReplicas(mutations.get(i), standardWritePerformer, localDataCenter);
            }

            // wait for writes.  throws TimeoutException if necessary
            for (AbstractWriteResponseHandler<IMutation> responseHandler : responseHandlers)
                responseHandler.get();
        }
        catch (WriteTimeoutException|WriteFailureException ex)
        {
            if (consistencyLevel == ConsistencyLevel.ANY)
            {
                hintMutations(mutations);
            }
            else
            {
                if (ex instanceof WriteFailureException)
                {
                    writeMetrics.failures.mark();
                    writeMetricsForLevel(consistencyLevel).failures.mark();
                    WriteFailureException fe = (WriteFailureException)ex;
                    Tracing.trace("Write failure; received {} of {} required replies, failed {} requests",
                                  fe.received, fe.blockFor, fe.failureReasonByEndpoint.size());
                }
                else
                {
                    writeMetrics.timeouts.mark();
                    writeMetricsForLevel(consistencyLevel).timeouts.mark();
                    WriteTimeoutException te = (WriteTimeoutException)ex;
                    Tracing.trace("Write timeout; received {} of {} required replies", te.received, te.blockFor);
                }
                throw ex;
            }
        }
        catch (UnavailableException e)
        {
            writeMetrics.unavailables.mark();
            writeMetricsForLevel(consistencyLevel).unavailables.mark();
            Tracing.trace("Unavailable");
            throw e;
        }
        catch (OverloadedException e)
        {
            writeMetrics.unavailables.mark();
            writeMetricsForLevel(consistencyLevel).unavailables.mark();
            Tracing.trace("Overloaded");
            throw e;
        }
        finally
        {
            // We track latency based on request processing time, since the amount of time that request spends in the queue
            // is not a representative metric of replica performance.
            long latency = nanoTime() - requestTime.startedAtNanos();
            writeMetrics.addNano(latency);
            writeMetricsForLevel(consistencyLevel).addNano(latency);
            updateCoordinatorWriteLatencyTableMetric(mutations, latency);
        }
    }

    /**
     * Asynchronous form of {@link #mutate}: dispatches the writes (and any speculative retries) and
     * returns a future that completes once every replica handler reaches a terminal state, failing
     * with the first typed write exception (WriteTimeout/WriteFailure/Unavailable/…). Fail-slow, to
     * match {@code mutate}'s collect-all semantics.
     *
     * Records the same coordinator write metrics as {@code mutate}, once the outcome is known. Narrower
     * than {@code mutate} in two ways: no CL.ANY hint-swallow (callers keep CL.ANY synchronous), and the
     * returned future does NOT self-complete on write timeout — a scheduled timer is added when this path
     * is wired to the coordinator — so only a caller that enforces its own timeout may await it directly.
     */
    public static Future<Void> mutateAsync(List<? extends IMutation> mutations, ConsistencyLevel consistencyLevel, Dispatcher.RequestTime requestTime, @Nullable Object writeWarnings)
    {
        Future<Void> outcome = dispatchMutations(mutations, consistencyLevel, requestTime, writeWarnings);
        // Registered before the caller's listener (listeners run in order), so a client never sees a
        // write that the metrics have not yet counted.
        if (outcome.isDone())
            recordWriteOutcome(outcome.cause(), mutations, consistencyLevel, requestTime);
        else
            outcome.addListener(() -> recordWriteOutcome(outcome.cause(), mutations, consistencyLevel, requestTime));
        return outcome;
    }

    private static void recordWriteOutcome(Throwable failure, List<? extends IMutation> mutations, ConsistencyLevel consistencyLevel, Dispatcher.RequestTime requestTime)
    {
        if (ResponseLoopRouter.WRITE_RESPONSES_ON_LOOP && requestTime.timeoutScheduler() instanceof EventLoop
            && ((EventLoop) requestTime.timeoutScheduler()).inEventLoop())
            writesCompletedOnLoop.inc();
        if (failure instanceof WriteFailureException)
        {
            writeMetrics.failures.mark();
            writeMetricsForLevel(consistencyLevel).failures.mark();
        }
        else if (failure instanceof WriteTimeoutException)
        {
            writeMetrics.timeouts.mark();
            writeMetricsForLevel(consistencyLevel).timeouts.mark();
        }
        else if (failure instanceof UnavailableException || failure instanceof OverloadedException)
        {
            writeMetrics.unavailables.mark();
            writeMetricsForLevel(consistencyLevel).unavailables.mark();
        }
        long latency = nanoTime() - requestTime.startedAtNanos();
        writeMetrics.addNano(latency);
        writeMetricsForLevel(consistencyLevel).addNano(latency);
        updateCoordinatorWriteLatencyTableMetric(mutations, latency);
    }

    private static Future<Void> dispatchMutations(List<? extends IMutation> mutations, ConsistencyLevel consistencyLevel, Dispatcher.RequestTime requestTime, @Nullable Object writeWarnings)
    {
        Tracing.trace("Determining replicas for mutation");
        final String localDataCenter = DatabaseDescriptor.getLocator().local().datacenter;
        WriteType plainWriteType = mutations.size() <= 1 ? WriteType.SIMPLE : WriteType.UNLOGGED_BATCH;

        AbstractWriteResponseHandler<IMutation>[] responseHandlers = new AbstractWriteResponseHandler[mutations.size()];
        // Nothing waits on these handlers from the loop: the outcome is consumed as a future
        EventLoop responseLoop = ResponseLoopRouter.WRITE_RESPONSES_ON_LOOP && requestTime.timeoutScheduler() instanceof EventLoop
                                 ? (EventLoop) requestTime.timeoutScheduler() : null;
        try
        {
            int j = 0;
            for (IMutation mutation : mutations)
            {
                if (mutation instanceof CounterMutation)
                    responseHandlers[j++] = mutateCounter((CounterMutation) mutation, localDataCenter, requestTime);
                else
                    responseHandlers[j++] = performWrite(mutation, consistencyLevel, localDataCenter, standardWritePerformer, null, plainWriteType, requestTime, responseLoop);
            }

            // upgrade to full quorum any failed cheap quorums
            for (int i = 0; i < mutations.size(); ++i)
            {
                if (!(mutations.get(i) instanceof CounterMutation)) // at the moment, only non-counter writes support cheap quorums
                    responseHandlers[i].maybeTryAdditionalReplicas(mutations.get(i), standardWritePerformer, localDataCenter);
            }
        }
        catch (Throwable t)
        {
            return ImmediateFuture.failure(t);
        }

        // A single mutation — every routed single-partition write, and the common non-batch case — needs no
        // sequencer: the index-order await below reduces to this one handler's outcome. Returning it directly
        // saves the seed+andThenAsync future/listener/lambda per write. (Length 0 falls through to the seed.)
        if (responseHandlers.length == 1)
            return responseHandlers[0].outcome(writeWarnings);

        // Await each handler's outcome in index order, mirroring mutate()'s sequential
        // responseHandler.get() loop: the first (index-order) failure short-circuits and fails the
        // returned future. andThenAsync runs each continuation inline on the completing thread
        // (Shard-N / messaging / timer) — NOT a global combiner thread, which would funnel every
        // write onto one JVM-wide executor.
        Future<Void> chain = ImmediateFuture.success(null);
        for (AbstractWriteResponseHandler<IMutation> responseHandler : responseHandlers)
            chain = chain.andThenAsync(ignored -> responseHandler.outcome(writeWarnings));
        return chain;
    }

    /**
     * Hint all the mutations (except counters, which can't be safely retried).  This means
     * we'll re-hint any successful ones; doesn't seem worth it to track individual success
     * just for this unusual case.
     *
     * Only used for CL.ANY
     *
     * @param mutations the mutations that require hints
     */
    private static void hintMutations(Collection<? extends IMutation> mutations)
    {
        for (IMutation mutation : mutations)
            if (!(mutation instanceof CounterMutation))
                hintMutation((Mutation) mutation);

        Tracing.trace("Wrote hints to satisfy CL.ANY after no replicas acknowledged the write");
    }

    private static void hintMutation(Mutation mutation)
    {
        ClusterMetadata metadata = ClusterMetadata.current();
        String keyspaceName = mutation.getKeyspaceName();
        Token token = mutation.key().getToken();

        // local writes can timeout, but cannot be dropped (see LocalMutationRunnable and CASSANDRA-6510),
        // so there is no need to hint or retry.
        EndpointsForToken replicasToHint = ReplicaLayout.forTokenWriteLiveAndDown(metadata, Keyspace.open(keyspaceName), token)
                .all()
                .filter(StorageProxy::shouldHint);

        submitHint(mutation, replicasToHint, null);
    }

    public static boolean appliesLocally(Mutation mutation)
    {
        ClusterMetadata metadata = ClusterMetadata.current();
        String keyspaceName = mutation.getKeyspaceName();
        Token token = mutation.key().getToken();
        InetAddressAndPort local = FBUtilities.getBroadcastAddressAndPort();

        return ReplicaLayout.forTokenWriteLiveAndDown(metadata, Keyspace.open(keyspaceName), token)
                .all().endpoints().contains(local);
    }

    /**
     * Use this method to have these Mutations applied
     * across all replicas.
     *
     * @param mutations the mutations to be applied across the replicas
     * @param writeCommitLog if commitlog should be written
     * @param baseComplete time from epoch in ms that the local base mutation was(or will be) completed
     * @param requestTime object holding times when request got enqueued and started execution
     */
    public static void mutateMV(ByteBuffer dataKey, Collection<Mutation> mutations, boolean writeCommitLog, AtomicLong baseComplete, Dispatcher.RequestTime requestTime)
    throws UnavailableException, OverloadedException, WriteTimeoutException
    {
        Tracing.trace("Determining replicas for mutation");
        final String localDataCenter = DatabaseDescriptor.getLocator().local().datacenter;

        long startTime = nanoTime();

        ClusterMetadata metadata = ClusterMetadata.current();

        try
        {
            // if we haven't joined the ring, write everything to batchlog because paired replicas may be stale
            final TimeUUID batchUUID = nextTimeUUID();

            if (StorageService.instance.isStarting() || StorageService.instance.isJoining() || StorageService.instance.isMoving())
            {
                BatchlogManager.store(Batch.createLocal(batchUUID, FBUtilities.timestampMicros(),
                                                        mutations), writeCommitLog);
            }
            else
            {
                List<WriteResponseHandlerWrapper> wrappers = new ArrayList<>(mutations.size());
                //non-local mutations rely on the base mutation commit-log entry for eventual consistency
                Set<Mutation> nonLocalMutations = new HashSet<>(mutations);
                Token baseToken = metadata.tokenMap.partitioner().getToken(dataKey);

                ConsistencyLevel consistencyLevel = ConsistencyLevel.ONE;

                //Since the base -> view replication is 1:1 we only need to store the BL locally
                ReplicaPlan.ForWrite localReplicaPlan = ReplicaPlans.forLocalBatchlogWrite();
                BatchlogCleanup cleanup = new BatchlogCleanup(mutations.size(),
                                                              () -> asyncRemoveFromBatchlog(localReplicaPlan, batchUUID, requestTime));

                // add a handler for each mutation - includes checking availability, but doesn't initiate any writes, yet
                for (Mutation mutation : mutations)
                {
                    String keyspaceName = mutation.getKeyspaceName();
                    Token tk = mutation.key().getToken();
                    Function<ClusterMetadata, Optional<Replica>> pairedEndpointSupplier = (cm) -> ViewUtils.getViewNaturalEndpoint(cm, keyspaceName, baseToken, tk);
                    Function<ClusterMetadata, VersionedEndpoints.ForToken>pendingReplicasSupplier = (cm) -> cm.pendingEndpointsFor(Keyspace.open(keyspaceName).getMetadata(), tk);

                    Optional<Replica> pairedEndpoint = pairedEndpointSupplier.apply(metadata);
                    VersionedEndpoints.ForToken pendingReplicas = pendingReplicasSupplier.apply(metadata);

                    // if there are no paired endpoints there are probably range movements going on, so we write to the local batchlog to replay later
                    if (!pairedEndpoint.isPresent())
                    {
                        if (pendingReplicas.isEmpty())
                            logger.warn("Received base materialized view mutation for key {} that does not belong " +
                                        "to this node. There is probably a range movement happening (move or decommission)," +
                                        "but this node hasn't updated its ring metadata yet. Adding mutation to " +
                                        "local batchlog to be replayed later.",
                                        mutation.key());
                        continue;
                    }

                    // When local node is the endpoint we can just apply the mutation locally,
                    // unless there are pending endpoints, in which case we want to do an ordinary
                    // write so the view mutation is sent to the pending endpoint
                    if (pairedEndpoint.get().isSelf() && StorageService.instance.isJoined()
                        && pendingReplicas.isEmpty())
                    {
                        try
                        {
                            mutation.apply(writeCommitLog);
                            nonLocalMutations.remove(mutation);
                            // won't trigger cleanup
                            cleanup.decrement();
                        }
                        catch (Exception exc)
                        {
                            logger.error("Error applying local view update: Mutation (keyspace {}, tables {}, partition key {})",
                                         mutation.getKeyspaceName(), mutation.getTableIds(), mutation.key());
                            throw exc;
                        }
                    }
                    else
                    {
                        Function<ClusterMetadata, ReplicaLayout.ForTokenWrite> computeReplicas = (cm) -> {
                            VersionedEndpoints.ForToken pending = pendingReplicasSupplier.apply(cm);
                            return ReplicaLayout.forTokenWrite(Keyspace.open(keyspaceName).getReplicationStrategy(),
                                                               EndpointsForToken.of(tk, pairedEndpointSupplier.apply(cm).get()),
                                                               pending.get());
                        };

                        ReplicaPlan.ForWrite replicaPlan = ReplicaPlans.forWrite(metadata, Keyspace.open(keyspaceName), consistencyLevel, computeReplicas, ReplicaPlans.writeAll);

                        wrappers.add(wrapViewBatchResponseHandler(mutation,
                                                                  consistencyLevel,
                                                                  replicaPlan,
                                                                  baseComplete,
                                                                  WriteType.BATCH,
                                                                  cleanup,
                                                                  requestTime));
                    }
                }

                // Apply to local batchlog memtable in this thread
                if (!nonLocalMutations.isEmpty())
                    BatchlogManager.store(Batch.createLocal(batchUUID, FBUtilities.timestampMicros(), nonLocalMutations), writeCommitLog);

                // Perform remote writes
                if (!wrappers.isEmpty())
                    asyncWriteBatchedMutations(wrappers, localDataCenter, Stage.VIEW_MUTATION, requestTime);
            }
        }
        finally
        {
            viewWriteMetrics.addNano(nanoTime() - startTime);
        }
    }

    @SuppressWarnings("unchecked")
    public static void mutateWithTriggers(List<? extends IMutation> mutations,
                                          ConsistencyLevel consistencyLevel,
                                          boolean mutateAtomically,
                                          Dispatcher.RequestTime requestTime,
                                          PreserveTimestamp preserveTimestamps)
    throws WriteTimeoutException, WriteFailureException, UnavailableException, OverloadedException, InvalidRequestException
    {
        if (DatabaseDescriptor.getPartitionDenylistEnabled() && DatabaseDescriptor.getDenylistWritesEnabled())
        {
            for (final IMutation mutation : mutations)
            {
                for (final TableId tid : mutation.getTableIds())
                {
                    if (!partitionDenylist.isKeyPermitted(tid, mutation.key().getKey()))
                    {
                        denylistMetrics.incrementWritesRejected();
                        // While Schema.instance.getTableMetadata() can return a null value, in this case the isKeyPermitted
                        // call above ensures that we cannot have a null associated tid at this point.
                        final TableMetadata tmd = Schema.instance.getTableMetadata(tid);
                        throw new InvalidRequestException(String.format("Unable to write to denylisted partition [0x%s] in %s/%s",
                                                                        mutation.key().toString(), tmd.keyspace, tmd.name));
                    }
                }
            }
        }

        List<Mutation> augmented = TriggerExecutor.instance.execute(mutations);

        String keyspaceName = mutations.iterator().next().getKeyspaceName();
        boolean updatesView = Keyspace.open(keyspaceName)
                              .viewManager
                              .updatesAffectView(mutations, true);

        long size = IMutation.dataSize(augmented != null ? augmented : mutations);
        writeMetrics.mutationSize.update(size);
        writeMetricsForLevel(consistencyLevel).mutationSize.update(size);
        if (augmented != null || mutateAtomically || updatesView)
            mutateAtomically(augmented != null ? augmented : (List<Mutation>)mutations, consistencyLevel, updatesView, requestTime);
        else
            dispatchMutationsWithRetryOnDifferentSystem(mutations, consistencyLevel, requestTime, preserveTimestamps);
    }

    /**
     * Asynchronous twin of {@link #mutateWithTriggers}: the non-atomic path returns
     * {@link #dispatchMutationsWithRetryOnDifferentSystemAsync}'s future. The atomic/MV/trigger path is not
     * yet async, so it runs synchronously and its result is wrapped. Any synchronous failure (denylist,
     * trigger execution, atomic write) is delivered through the returned future.
     */
    @SuppressWarnings("unchecked")
    public static Future<Void> mutateWithTriggersAsync(List<? extends IMutation> mutations,
                                                       ConsistencyLevel consistencyLevel,
                                                       boolean mutateAtomically,
                                                       Dispatcher.RequestTime requestTime,
                                                       PreserveTimestamp preserveTimestamps)
    {
        try
        {
            // An inline write was checked when decoded; the schema may have changed since. Nothing is done yet, so
            // anything that could wait goes whole to the request pool, where it runs as it always has
            if (isInlineWriteCoordinator() && !InlineRequests.mayCoordinateOnLoop(mutations, consistencyLevel, mutateAtomically))
            {
                InlineRequests.markInlineWriteFallback();
                return mutateOffLoop(() -> mutateWithTriggersAsync(mutations, consistencyLevel, mutateAtomically, requestTime, preserveTimestamps));
            }

            if (DatabaseDescriptor.getPartitionDenylistEnabled() && DatabaseDescriptor.getDenylistWritesEnabled())
            {
                for (final IMutation mutation : mutations)
                {
                    for (final TableId tid : mutation.getTableIds())
                    {
                        if (!partitionDenylist.isKeyPermitted(tid, mutation.key().getKey()))
                        {
                            denylistMetrics.incrementWritesRejected();
                            final TableMetadata tmd = Schema.instance.getTableMetadata(tid);
                            throw new InvalidRequestException(String.format("Unable to write to denylisted partition [0x%s] in %s/%s",
                                                                            mutation.key().toString(), tmd.keyspace, tmd.name));
                        }
                    }
                }
            }

            List<Mutation> augmented = TriggerExecutor.instance.execute(mutations);

            String keyspaceName = mutations.iterator().next().getKeyspaceName();
            boolean updatesView = Keyspace.open(keyspaceName)
                                  .viewManager
                                  .updatesAffectView(mutations, true);

            long size = IMutation.dataSize(augmented != null ? augmented : mutations);
            writeMetrics.mutationSize.update(size);
            writeMetricsForLevel(consistencyLevel).mutationSize.update(size);
            if (augmented != null || mutateAtomically || updatesView)
            {
                List<Mutation> atomic = augmented != null ? augmented : (List<Mutation>) mutations;
                // A view created since the check above: only this blocking tail moves, triggers are not run again
                if (isInlineWriteCoordinator())
                    return mutateOffLoop(() -> {
                        mutateAtomically(atomic, consistencyLevel, updatesView, requestTime);
                        return ImmediateFuture.success(null);
                    });
                mutateAtomically(atomic, consistencyLevel, updatesView, requestTime);
                return ImmediateFuture.success(null);
            }
            if (consistencyLevel == ConsistencyLevel.ANY)
            {
                // CL.ANY hints and returns success on write timeout/failure (see mutate()); the async
                // dispatch omits that swallow, so keep CL.ANY on the synchronous path. It parks the
                // caller, but CL.ANY writes are rare and this preserves the availability guarantee.
                dispatchMutationsWithRetryOnDifferentSystem(mutations, consistencyLevel, requestTime, preserveTimestamps);
                return ImmediateFuture.success(null);
            }
            return dispatchMutationsWithRetryOnDifferentSystemAsync(mutations, consistencyLevel, requestTime, preserveTimestamps);
        }
        catch (Throwable t)
        {
            return ImmediateFuture.failure(t);
        }
    }

    /** True if this thread is a native-transport event loop coordinating a write ({@link InlineRequests#INLINE_WRITES}). */
    private static boolean isInlineWriteCoordinator()
    {
        return InlineRequests.INLINE_WRITES && NativeLoops.currentIndex() >= 0;
    }

    /** Runs {@code write} on the request pool, which may park, with this request's thread-local context. */
    private static Future<Void> mutateOffLoop(Supplier<Future<Void>> write)
    {
        AsyncPromise<Void> result = new AsyncPromise<>();
        Object writeWarnings = CoordinatorWriteWarnings.share();
        try
        {
            Dispatcher.requestExecutor().execute(ExecutorLocals.current(), () -> {
                CoordinatorWriteWarnings.restore(writeWarnings);
                try
                {
                    write.get().addCallback(ignored -> result.trySuccess(null), result::tryFailure);
                }
                catch (Throwable t)
                {
                    result.tryFailure(t);
                }
                finally
                {
                    CoordinatorWriteWarnings.captureAndClear();
                }
            });
        }
        catch (Throwable t)
        {
            result.tryFailure(t);
        }
        return result;
    }

    public static void dispatchMutationsWithRetryOnDifferentSystem(List<? extends IMutation> mutations, ConsistencyLevel consistencyLevel, Dispatcher.RequestTime requestTime, PreserveTimestamp preserveTimestamps)
    {
        while (true)
        {
            ClusterMetadata cm = ClusterMetadata.current();
            try
            {
                SplitMutations<?> splitMutations = splitMutationsIntoAccordAndNormal(cm, (List<IMutation>)mutations);
                List<? extends IMutation> accordMutations = splitMutations.accordMutations();
                List<? extends IMutation> normalMutations = splitMutations.normalMutations();
                // If there was ever any attempt to apply part of the mutation using the eventually consistent path
                // then we need to continue to use the timestamp used by the eventually consistent path to not
                // end up with multiple timestamps, but if it only ever used the transactional path then we can
                // use the transactional timestamp to get linearizability
                if (!preserveTimestamps.preserve && normalMutations != null)
                    preserveTimestamps = PreserveTimestamp.yes;
                // A BATCH statement has multiple mutations mixing server timestamps and `USING TIMESTAMP`,
                // which is not linearizable for the writes to Accord tables.
                if (accordMutations != null && preserveTimestamps == PreserveTimestamp.mixedTimeSource)
                    checkMixedTimeSourceHandling();
                IAccordResult<TxnResult> accordResult = accordMutations != null ? mutateWithAccordAsync(cm, accordMutations, consistencyLevel, requestTime, preserveTimestamps) : null;
                Tracing.trace("Split mutations into Accord {} and normal {}", accordMutations, normalMutations);

                Throwable failure = null;
                try
                {
                    if (normalMutations != null)
                    {
                        mutate(normalMutations, consistencyLevel, requestTime);
                        Tracing.trace("Successfully wrote normal mutations");
                    }
                }
                catch (RetryOnDifferentSystemException e)
                {
                    writeMetrics.retryDifferentSystem.mark();
                    writeMetricsForLevel(consistencyLevel).retryDifferentSystem.mark();
                    logger.debug("Retrying mutations on different system because some mutations were misrouted according to Cassandra");
                    Tracing.trace("Got {} from normal mutations, will retry", e);
                    continue;
                }
                catch (CoordinatorBehindException e)
                {
                    writeMetrics.retryCoordinatorBehind.mark();
                    writeMetricsForLevel(consistencyLevel).retryCoordinatorBehind.mark();
                    mutations.forEach(IMutation::clearCachedSerializationsForRetry);
                    logger.debug("Retrying mutations now that coordinator has caught up to cluster metadata");
                    Tracing.trace("Got {} from normal mutations, will retry", e);
                    continue;
                }
                catch (Exception e)
                {
                    failure = Throwables.merge(failure, e);
                }

                // Check if the Accord mutations succeeded asynchronously
                try
                {
                    if (accordResult != null)
                    {
                        TxnResult result = accordResult.awaitAndGet();
                        TxnResult.Kind kind = result.kind();
                        if (kind == retry_new_protocol && failure == null)
                        {
                            Tracing.trace("Accord returned retry new protocol");
                            logger.debug("Retrying mutations on different system because some mutations were misrouted according to Accord");
                            continue;
                        }
                        TxnValidationRejection.maybeThrow(result);

                        Tracing.trace("Successfully wrote Accord mutations");
                    }
                }
                catch (Exception e)
                {
                    failure = Throwables.merge(failure, e);
                }

                if (failure != null)
                    throw unchecked(failure);
            }
            catch (Exception t)
            {
                // Unexpected error so it would be helpful to have details
                Tracing.trace("{}", getStackTraceAsToString(t));
                throw t;
            }
            break;
        }
    }

    /**
     * Asynchronous twin of {@link #dispatchMutationsWithRetryOnDifferentSystem}: returns a future that
     * completes once the write reaches a terminal state. The {@code while(true)} retry loop becomes async
     * recursion, and the already-async Accord arm is composed via {@link IAccordResult#addCallback} rather
     * than blocking on {@code awaitAndGet()}.
     *
     * Like {@link #mutateAsync}, it omits CL.ANY's hint-swallow and does not self-complete on timeout. The
     * scheduled timer added when this path is wired to the coordinator must bound the Accord arm too:
     * {@code awaitAndGet()} forces a timeout at Accord's deadline, but {@code addCallback} only fires on
     * real completion.
     */
    public static Future<Void> dispatchMutationsWithRetryOnDifferentSystemAsync(List<? extends IMutation> mutations, ConsistencyLevel consistencyLevel, Dispatcher.RequestTime requestTime, PreserveTimestamp preserveTimestamps)
    {
        RetryingMutationDispatch dispatch = new RetryingMutationDispatch(mutations, consistencyLevel, requestTime);
        dispatch.attempt(preserveTimestamps);
        // The initial attempt either settled inline (returns an ImmediateFuture, no promise allocated) or
        // registered an async arm (which created result first).
        Future<Void> future = dispatch.result != null ? dispatch.result : dispatch.settledInline;
        Invariants.require(future != null);
        return future;
    }

    /**
     * One async run of the mutation-dispatch retry loop, completing {@link #result} when the write
     * terminates. Each retry recurses through {@link #attempt} from an arm's completion callback, so the
     * loop unwinds the stack between iterations rather than spinning in place.
     */
    private static final class RetryingMutationDispatch
    {
        // Created lazily, only when the dispatch must outlive this synchronous attempt() chain (an async arm
        // exists). A fully-inline settle leaves result null and returns settledInline instead — no promise
        // allocated. Invariant: result is non-null before any async registration, so an off-thread completion
        // only ever reads it; both fields are otherwise touched only on the dispatching thread's attempt().
        private AsyncPromise<Void> result;
        private Future<Void> settledInline;
        private final List<? extends IMutation> mutations;
        private final ConsistencyLevel consistencyLevel;
        private final Dispatcher.RequestTime requestTime;
        // Set once, the first time an Accord arm appears, so a lost coordination cannot hang the
        // write forever (sync awaitAndGet() self-times-out at Accord's deadline; addCallback does not).
        // Retries run one-at-a-time via completion callbacks, so a plain field is safe.
        private boolean accordDeadlineArmed = false;
        // Taken on the request's thread: an attempt's outcome may complete on another
        private final Object writeWarnings = CoordinatorWriteWarnings.share();
        private final ExecutorLocals locals = ExecutorLocals.current();

        private RetryingMutationDispatch(List<? extends IMutation> mutations, ConsistencyLevel consistencyLevel, Dispatcher.RequestTime requestTime)
        {
            this.mutations = mutations;
            this.consistencyLevel = consistencyLevel;
            this.requestTime = requestTime;
        }

        // Allocate the durable promise on first async need; idempotent within the synchronous attempt() chain.
        private AsyncPromise<Void> ensureResult()
        {
            AsyncPromise<Void> r = result;
            if (r == null)
                result = r = new AsyncPromise<>();
            return r;
        }

        private boolean isTerminal()
        {
            return settledInline != null || (result != null && result.isDone());
        }

        @SuppressWarnings("unchecked")
        private void attempt(PreserveTimestamp preserveTimestamps)
        {
            // A retry re-enters attempt() from an arm's callback; if the write already terminated
            // (e.g. the Accord backstop fired), do not re-dispatch a completed request.
            if (isTerminal())
                return;

            ClusterMetadata cm = ClusterMetadata.current();
            try
            {
                SplitMutations<?> splitMutations = splitMutationsIntoAccordAndNormal(cm, (List<IMutation>) mutations);
                List<? extends IMutation> accordMutations = splitMutations.accordMutations();
                List<? extends IMutation> normalMutations = splitMutations.normalMutations();
                if (!preserveTimestamps.preserve && normalMutations != null)
                    preserveTimestamps = PreserveTimestamp.yes;
                if (accordMutations != null && preserveTimestamps == PreserveTimestamp.mixedTimeSource)
                    checkMixedTimeSourceHandling();
                IAccordResult<TxnResult> accordResult = accordMutations != null ? mutateWithAccordAsync(cm, accordMutations, consistencyLevel, requestTime, preserveTimestamps) : null;
                if (accordResult != null)
                {
                    // An Accord arm is always async — force the durable promise before it (and the deadline
                    // timer) can complete off-thread, so the inline-capture path is never reachable here.
                    AsyncPromise<Void> r = ensureResult();
                    if (!accordDeadlineArmed)
                    {
                        accordDeadlineArmed = true;
                        armAccordDeadline(r);
                    }
                }
                Tracing.trace("Split mutations into Accord {} and normal {}", accordMutations, normalMutations);

                // A synchronous throw from the normal arm is retry-eligible in onNormalComplete, matching the
                // sync loop's inner try around mutate(normalMutations); split/mixed-source/Accord-launch
                // failures fall to the outer catch below, which does not retry.
                Future<Void> normalFuture;
                try
                {
                    normalFuture = normalMutations != null ? mutateAsync(normalMutations, consistencyLevel, requestTime, writeWarnings)
                                                           : ImmediateFuture.success(null);
                }
                catch (Throwable t)
                {
                    normalFuture = ImmediateFuture.failure(t);
                }

                boolean hadNormalMutations = normalMutations != null;
                // Inline fast path: a normal-only arm that already completed (local apply done inline) is
                // handled directly, skipping the listener node + lambda. We register nothing on normalFuture,
                // so there is no listener ordering to protect; a retry recurses through attempt() exactly as
                // the async listener would. notifyExecutor==null keeps threading identical to addListener.
                if (accordResult == null && normalFuture.isDone() && normalFuture.notifyExecutor() == null)
                {
                    onNormalComplete(null, hadNormalMutations, preserveTimestamps, normalFuture);
                }
                else
                {
                    // Once registered, completion may run on another thread — the durable promise must exist first.
                    ensureResult();
                    PreserveTimestamp pts = preserveTimestamps;
                    IAccordResult<TxnResult> accord = accordResult;
                    normalFuture.addListener(f -> onNormalComplete(accord, hadNormalMutations, pts, (Future<Void>) f));
                }
            }
            catch (Throwable t)
            {
                Tracing.trace("{}", getStackTraceAsToString(t));
                if (result != null)
                    result.tryFailure(t);
                else if (settledInline == null)
                    settledInline = ImmediateFuture.failure(t);
            }
        }

        /**
         * Runs another attempt here, or on the request pool if this is an event loop: a retry can coordinate through
         * Accord, or write to transient replicas and wait, which the inline gate checked only for the first attempt.
         */
        private void retry(PreserveTimestamp preserveTimestamps)
        {
            if (NativeLoops.currentIndex() < 0)
            {
                attempt(preserveTimestamps);
                return;
            }
            // Completion now happens off this thread, so the caller must find the durable promise
            ensureResult();
            try
            {
                Dispatcher.requestExecutor().execute(locals, () -> attempt(preserveTimestamps));
            }
            catch (Throwable t)
            {
                finish(t);
            }
        }

        // Normal arm resolves before the Accord arm is inspected, preserving the sync ordering
        // (mutate(normal) then accordResult.awaitAndGet()); a normal-arm retry abandons the pending Accord
        // result exactly as the sync loop's `continue` does.
        private void onNormalComplete(IAccordResult<TxnResult> accordResult, boolean hadNormalMutations, PreserveTimestamp preserveTimestamps, Future<Void> normalFuture)
        {
            try
            {
                Throwable normalFailure = normalFuture.isSuccess() ? null : normalFuture.cause();

                if (normalFailure instanceof RetryOnDifferentSystemException)
                {
                    writeMetrics.retryDifferentSystem.mark();
                    writeMetricsForLevel(consistencyLevel).retryDifferentSystem.mark();
                    logger.debug("Retrying mutations on different system because some mutations were misrouted according to Cassandra");
                    Tracing.trace("Got {} from normal mutations, will retry", normalFailure);
                    retry(preserveTimestamps);
                    return;
                }
                if (normalFailure instanceof CoordinatorBehindException)
                {
                    writeMetrics.retryCoordinatorBehind.mark();
                    writeMetricsForLevel(consistencyLevel).retryCoordinatorBehind.mark();
                    mutations.forEach(IMutation::clearCachedSerializationsForRetry);
                    logger.debug("Retrying mutations now that coordinator has caught up to cluster metadata");
                    Tracing.trace("Got {} from normal mutations, will retry", normalFailure);
                    retry(preserveTimestamps);
                    return;
                }

                if (hadNormalMutations && normalFailure == null)
                    Tracing.trace("Successfully wrote normal mutations");

                if (accordResult == null)
                {
                    finish(normalFailure);
                    return;
                }

                Throwable collectedFailure = normalFailure;
                accordResult.addCallback((txnResult, accordFailure) -> onAccordComplete(collectedFailure, preserveTimestamps, txnResult, accordFailure));
            }
            catch (Throwable t)
            {
                finish(t);
            }
        }

        private void onAccordComplete(Throwable normalFailure, PreserveTimestamp preserveTimestamps, TxnResult txnResult, Throwable accordFailure)
        {
            Throwable failure = normalFailure;
            try
            {
                if (accordFailure != null)
                {
                    failure = Throwables.merge(failure, accordFailure);
                }
                else if (txnResult.kind() == retry_new_protocol && failure == null)
                {
                    Tracing.trace("Accord returned retry new protocol");
                    logger.debug("Retrying mutations on different system because some mutations were misrouted according to Accord");
                    retry(preserveTimestamps);
                    return;
                }
                else
                {
                    TxnValidationRejection.maybeThrow(txnResult);
                    Tracing.trace("Successfully wrote Accord mutations");
                }
            }
            catch (Exception e)
            {
                failure = Throwables.merge(failure, e);
            }
            finish(failure);
        }

        private void finish(Throwable failure)
        {
            if (failure == null)
            {
                if (result != null)
                    result.trySuccess(null);
                else if (settledInline == null)
                    settledInline = ImmediateFuture.success(null);
                return;
            }
            Throwable t = unchecked(failure);
            // The sync loop's outer catch traces the stack of every exception it rethrows, including the
            // final `throw unchecked(failure)`; keep that trace on the failure path.
            Tracing.trace("{}", getStackTraceAsToString(t));
            if (result != null)
                result.tryFailure(t);
            else if (settledInline == null)
                settledInline = ImmediateFuture.failure(t);
        }

        // The normal arm is bounded by its per-handler timers, but the Accord arm is awaited via a
        // non-timing addCallback. Bound the whole write at the write-rpc deadline so a lost Accord
        // coordination cannot hang the client, mirroring the sync awaitAndGet() timeout.
        private void armAccordDeadline(AsyncPromise<Void> result)
        {
            ScheduledExecutorService scheduler = requestTime.timeoutScheduler() != null
                                                 ? requestTime.timeoutScheduler()
                                                 : ScheduledExecutors.scheduledFastTasks;
            long timeoutNanos = Math.max(0, requestTime.computeTimeout(nanoTime(), DatabaseDescriptor.getWriteRpcTimeout(NANOSECONDS)));
            ScheduledFuture<?> timer = scheduler.schedule(() -> {
                if (!result.isDone())
                {
                    // received/blockFor are not modelled for the transactional arm; a typed timeout is
                    // enough for the client to retry.
                    WriteType writeType = mutations.size() <= 1 ? WriteType.SIMPLE : WriteType.UNLOGGED_BATCH;
                    result.tryFailure(new WriteTimeoutException(writeType, consistencyLevel, 0, 1));
                }
            }, timeoutNanos, NANOSECONDS);
            result.addListener(f -> timer.cancel(false));
        }
    }

    private static void checkMixedTimeSourceHandling()
    {
        AccordConfig.MixedTimeSourceHandling handling = DatabaseDescriptor.getAccord().mixedTimeSourceHandling;
        switch (handling)
        {
            case log:
            case reject:
            {
                ClientWarn.instance.warn(UNSAFE_MIXED_MUTATIONS_MSG);
                logger.warn(UNSAFE_MIXED_MUTATIONS_MSG);
                if (handling == AccordConfig.MixedTimeSourceHandling.reject)
                    throw new InvalidRequestException(UNSAFE_MIXED_MUTATIONS_MSG);
            }
            break;
            case ignore:
                // ignore
                break;
        }
    }

    private static ConsistencyLevel consistencyLevelForBatchLog(ConsistencyLevel consistencyLevel, boolean requireQuorumForRemove)
    {
        // If we are requiring quorum nodes for removal, we upgrade consistency level to QUORUM unless we already
        // require ALL, or EACH_QUORUM. This is so that *at least* QUORUM nodes see the update.
        ConsistencyLevel batchConsistencyLevel = requireQuorumForRemove
                                                 ? ConsistencyLevel.QUORUM
                                                 : consistencyLevel;

        switch (consistencyLevel)
        {
            case ALL:
            case EACH_QUORUM:
                batchConsistencyLevel = consistencyLevel;
        }
        return batchConsistencyLevel;
    }

    private static void doFallibleWriteWithMetricTracking(Runnable r, ConsistencyLevel consistencyLevel)
    {
        try
        {
            r.run();
        }
        catch (UnavailableException e)
        {
            writeMetrics.unavailables.mark();
            writeMetricsForLevel(consistencyLevel).unavailables.mark();
            Tracing.trace("Unavailable");
            throw e;
        }
        catch (WriteTimeoutException e)
        {
            writeMetrics.timeouts.mark();
            writeMetricsForLevel(consistencyLevel).timeouts.mark();
            Tracing.trace("Write timeout; received {} of {} required replies", e.received, e.blockFor);
            throw e;
        }
        catch (WriteFailureException e)
        {
            writeMetrics.failures.mark();
            writeMetricsForLevel(consistencyLevel).failures.mark();
            Tracing.trace("Write failure; received {} of {} required replies", e.received, e.blockFor);
            throw e;
        }
    }

    /**
     * See mutate. Adds additional steps before and after writing a batch.
     * Before writing the batch (but after doing availability check against the FD for the row replicas):
     *      write the entire batch to a batchlog elsewhere in the cluster.
     * After: remove the batchlog entry (after writing hints for the batch rows, if necessary).
     *
     * @param mutations the Mutations to be applied across the replicas
     * @param consistencyLevel the consistency level for the operation
     * @param requireQuorumForRemove at least a quorum of nodes will see update before deleting batchlog
     * @param requestTime object holding times when request got enqueued and started execution
     */
    public static void mutateAtomically(List<Mutation> mutations,
                                        ConsistencyLevel consistencyLevel,
                                        boolean requireQuorumForRemove,
                                        Dispatcher.RequestTime requestTime)
    throws UnavailableException, OverloadedException, WriteTimeoutException
    {
        Tracing.trace("Determining replicas for atomic batch");
        long startTime = nanoTime();
        boolean attributeNonAccordLatency = true;
        long nonAccordEndTime = -1;

        for (IMutation mutation : mutations)
        {
            if (Keyspace.open(mutation.getKeyspaceName()).getReplicationStrategy().hasTransientReplicas())
                throw new AssertionError("Logged batches are unsupported with transient replication");
        }

        try
        {
            ConsistencyLevel batchConsistencyLevel = consistencyLevelForBatchLog(consistencyLevel, requireQuorumForRemove);
            // This can't be updated for each iteration because cleanup has to go to the correct replicas which is where the batchlog is originally written
            ReplicaPlan.ForWrite batchlogReplicaPlan = ReplicaPlans.forBatchlogWrite(ClusterMetadata.current(), batchConsistencyLevel == ConsistencyLevel.ANY);
            final TimeUUID batchUUID = nextTimeUUID();
            boolean wroteToBatchLog = false;
            while (true)
            {
                ClusterMetadata cm = ClusterMetadata.current();
                // In case we hit an error in before/during splitting
                attributeNonAccordLatency = true;
                List<WriteResponseHandlerWrapper> wrappers = new ArrayList<>(mutations.size());
                List<Mutation> accordMutations = new ArrayList<>(mutations.size());
                BatchlogCleanup cleanup = new BatchlogCleanup(() -> asyncRemoveFromBatchlog(batchlogReplicaPlan, batchUUID, requestTime));

                // add a handler for each mutation that will not be written on Accord - includes checking availability, but doesn't initiate any writes, yet
                SplitConsumer<Mutation> splitConsumer = (accordMutation, normalMutation, originalMutations, mutationIndex) -> {
                    Mutation eitherMutation = normalMutation != null ? normalMutation : accordMutation;
                    Keyspace keyspace = Keyspace.open(eitherMutation.getKeyspaceName());
                    Token tk = eitherMutation.key().getToken();

                    if (accordMutation != null)
                        accordMutations.add(accordMutation);

                    if (normalMutation == null)
                        return;

                    // Always construct the replica plan to check availability
                    ReplicaPlan.ForWrite dataReplicaPlan = ReplicaPlans.forWrite(cm, keyspace, consistencyLevel, tk, ReplicaPlans.writeNormal);

                    if (dataReplicaPlan.lookup(FBUtilities.getBroadcastAddressAndPort()) != null)
                        writeMetrics.localRequests.mark();
                    else
                        writeMetrics.remoteRequests.mark();

                    WriteResponseHandlerWrapper wrapper = wrapBatchResponseHandler(normalMutation,
                                                                                   dataReplicaPlan,
                                                                                   batchConsistencyLevel,
                                                                                   WriteType.BATCH,
                                                                                   cleanup,
                                                                                   requestTime);
                    wrappers.add(wrapper);
                };
                splitMutationsIntoAccordAndNormal(cm, mutations,  splitConsumer);
                attributeNonAccordLatency = !wrappers.isEmpty();
                cleanup.setMutationsWaitingFor(wrappers.size() + (accordMutations.isEmpty() ? 0 : 1));
                Tracing.trace("Split batch into Accord {} and normal {}", accordMutations, wrappers);

                // If the entire batch can execute on Accord then we can skip the batch log entirely
                // Write to the batch log first in case it fails so we don't end up with Accord applying
                // part of the batch independently
                if (!wrappers.isEmpty() && !wroteToBatchLog)
                {
                    // write to the batchlog, including writes that will be routed to Accord to preserve the behavior
                    // of the batch log where if part of a batch is visible then eventually the entire batch is visible.
                    // If the Accord routed mutations depend on the Accord txn succeeding then it is no longer consistent
                    // with the mutations delivered by the batch log since an unacknowledged Accord txn won't be retried
                    // unless those mutations are also written to the batch log
                    // Only write to the log once and reuse the batchUUID for every attempt to route the mutations correctly
                    doFallibleWriteWithMetricTracking(() -> syncWriteToBatchlog(mutations, batchlogReplicaPlan, batchUUID, requestTime), consistencyLevel);
                    Tracing.trace("Successfully wrote to batchlog");
                    wroteToBatchLog = true;
                }

                // Start Accord executing so it executes while the mutations are synchronously applied
                IAccordResult<TxnResult> accordResult = !accordMutations.isEmpty() ? mutateWithAccordAsync(cm, accordMutations, consistencyLevel, requestTime, PreserveTimestamp.yes) : null;

                Throwable failure = null;
                try
                {
                    // now actually perform the writes and wait for them to complete
                    if (!wrappers.isEmpty())
                    {
                        doFallibleWriteWithMetricTracking(() -> syncWriteBatchedMutations(wrappers, Stage.MUTATION, requestTime), consistencyLevel);
                        Tracing.trace("Successfully wrote normal mutations");
                    }
                }
                catch (RetryOnDifferentSystemException e)
                {
                    writeMetrics.retryDifferentSystem.mark();
                    writeMetricsForLevel(consistencyLevel).retryDifferentSystem.mark();
                    logger.debug("Retrying batch txn on different system because some mutations were misrouted");
                    Tracing.trace("Got {} from normal mutations, will retry", e);
                    continue;
                }
                catch (CoordinatorBehindException e)
                {
                    writeMetrics.retryCoordinatorBehind.mark();
                    writeMetricsForLevel(consistencyLevel).retryCoordinatorBehind.mark();
                    mutations.forEach(IMutation::clearCachedSerializationsForRetry);
                    logger.debug("Retrying batch now that coordinator has caught up to cluster metadata");
                    Tracing.trace("Got {} from normal mutations, will retry", e);
                    continue;
                }
                catch (Exception e)
                {
                    failure = Throwables.merge(failure, e);
                }
                finally
                {
                    // Try to exclude most of the Accord time
                    nonAccordEndTime = nanoTime();
                }

                // Check if the Accord mutations succeeded asynchronously
                try
                {
                    // It's notable here that the Accord portion of the batch will not be hinted
                    // while the regular mutations are hinted on failure and also going to be replayed later from
                    // the batch log. It wouldn't be difficult to add hinting here, but it does seem redundant with
                    // the batch log.
                    if (accordResult != null)
                    {
                        TxnResult result = accordResult.awaitAndGet();
                        TxnResult.Kind kind = result.kind();
                        if (kind == retry_new_protocol && failure == null)
                            continue;
                        TxnValidationRejection.maybeThrow(result);
                        Tracing.trace("Successfully wrote Accord mutations");
                        cleanup.ackMutation();
                    }
                }
                catch (Exception e)
                {
                    failure = Throwables.merge(failure, e);
                }
                if (failure != null)
                    throw unchecked(failure);
                break;
            }
        }
        catch (Exception t)
        {
            // Unexpected error so it would be helpful to have details
            Tracing.trace("{}", getStackTraceAsToString(t));
            throw t;
        }
        finally
        {
            if (attributeNonAccordLatency)
            {
                // On the exception path nonAccordEndTime will be -1
                long latency = nonAccordEndTime != -1 ? nonAccordEndTime : nanoTime() - startTime;
                writeMetrics.addNano(latency);
                writeMetricsForLevel(consistencyLevel).addNano(latency);
                updateCoordinatorWriteLatencyTableMetric(mutations, latency);
            }
        }
    }

    private static void updateCoordinatorWriteLatencyTableMetric(Collection<? extends IMutation> mutations, long latency)
    {
        if (null == mutations)
        {
            return;
        }

        try
        {
            //We could potentially pass a callback into performWrite. And add callback provision for mutateCounter or mutateAtomically (sendToHintedEndPoints)
            //However, Trade off between write metric per CF accuracy vs performance hit due to callbacks. Similar issue exists with CoordinatorReadLatency metric.
            Set<ColumnFamilyStore> uniqueColumnFamilyStores = null;
            // very frequently we update just a single table
            // so an allocation of uniqueColumnFamilyStores set can be avoided
            ColumnFamilyStore firstColumnFamilyStore = null;
            for (IMutation mutation : mutations)
            {
                Keyspace keyspace = Keyspace.open(mutation.getKeyspaceName());
                for (TableId tableId : mutation.getTableIds())
                {
                    ColumnFamilyStore store = keyspace.getColumnFamilyStore(tableId);
                    if (firstColumnFamilyStore == null)
                    {
                        store.metric.coordinatorWriteLatency.update(latency, NANOSECONDS);
                        firstColumnFamilyStore = store;
                    }
                    else if (!firstColumnFamilyStore.equals(store))
                    {
                        if (uniqueColumnFamilyStores == null)
                            uniqueColumnFamilyStores = new HashSet<>();
                        if (uniqueColumnFamilyStores.add(store))
                            store.metric.coordinatorWriteLatency.update(latency, NANOSECONDS);
                    }
                }
            }
        }
        catch (Exception ex)
        {
            logger.warn("Exception occurred updating coordinatorWriteLatency metric", ex);
        }
    }

    private static void syncWriteToBatchlog(Collection<Mutation> mutations, ReplicaPlan.ForWrite replicaPlan, TimeUUID uuid, Dispatcher.RequestTime requestTime)
    throws WriteTimeoutException, WriteFailureException
    {
        WriteResponseHandler<?> handler = new WriteResponseHandler<>(replicaPlan,
                                                                     WriteType.BATCH_LOG,
                                                                     null,
                                                                     requestTime);

        Batch batch = Batch.createLocal(uuid, FBUtilities.timestampMicros(), mutations);
        Message<Batch> message = Message.out(BATCH_STORE_REQ, batch);
        for (Replica replica : replicaPlan.liveAndDown())
        {
            if (logger.isTraceEnabled())
                logger.trace("Sending batchlog store request {} to {} for {} mutations", batch.id, replica, batch.size());

            if (replica.isSelf())
                performLocally(Stage.MUTATION, replica, () -> BatchlogManager.store(batch), handler, "Batchlog store", requestTime);
            else
                MessagingService.instance().sendWithCallback(message, replica.endpoint(), handler);
        }
        handler.get();
    }

    private static void asyncRemoveFromBatchlog(ReplicaPlan.ForWrite replicaPlan, TimeUUID uuid, Dispatcher.RequestTime requestTime)
    {
        Message<TimeUUID> message = Message.out(Verb.BATCH_REMOVE_REQ, uuid);
        for (Replica target : replicaPlan.contacts())
        {
            if (logger.isTraceEnabled())
                logger.trace("Sending batchlog remove request {} to {}", uuid, target);

            if (target.isSelf())
                performLocally(Stage.MUTATION, target, () -> BatchlogManager.remove(uuid), "Batchlog remove", requestTime);
            else
                MessagingService.instance().send(message, target.endpoint());
        }
    }

    private static void asyncWriteBatchedMutations(List<WriteResponseHandlerWrapper> wrappers, String localDataCenter, Stage stage, Dispatcher.RequestTime requestTime)
    {
        for (WriteResponseHandlerWrapper wrapper : wrappers)
        {
            Replicas.temporaryAssertFull(wrapper.handler.replicaPlan.liveAndDown());  // TODO: CASSANDRA-14549
            ReplicaPlan.ForWrite replicas = wrapper.handler.replicaPlan.withContacts(wrapper.handler.replicaPlan.liveAndDown());

            try
            {
                sendToHintedReplicas(wrapper.mutation, replicas, wrapper.handler, localDataCenter, stage, requestTime);
            }
            catch (OverloadedException | WriteTimeoutException e)
            {
                wrapper.handler.onFailure(FBUtilities.getBroadcastAddressAndPort(), RequestFailure.forException(e));
            }
        }
    }

    private static void syncWriteBatchedMutations(Iterable<WriteResponseHandlerWrapper> wrappers, Stage stage, Dispatcher.RequestTime requestTime)
    throws WriteTimeoutException, OverloadedException
    {
        String localDataCenter = DatabaseDescriptor.getLocator().local().datacenter;

        for (WriteResponseHandlerWrapper wrapper : wrappers)
        {
            EndpointsForToken sendTo = wrapper.handler.replicaPlan.liveAndDown();
            Replicas.temporaryAssertFull(sendTo); // TODO: CASSANDRA-14549
            sendToHintedReplicas(wrapper.mutation, wrapper.handler.replicaPlan.withContacts(sendTo), wrapper.handler, localDataCenter, stage, requestTime);
        }

        for (WriteResponseHandlerWrapper wrapper : wrappers)
            wrapper.handler.get();
    }

    /**
     * Perform the write of a mutation given a WritePerformer.
     * Gather the list of write endpoints, apply locally and/or forward the mutation to
     * said write endpoint (deletaged to the actual WritePerformer) and wait for the
     * responses based on consistency level.
     *
     * @param mutation the mutation to be applied
     * @param consistencyLevel the consistency level for the write operation
     * @param performer the WritePerformer in charge of appliying the mutation
     * given the list of write endpoints (either standardWritePerformer for
     * standard writes or counterWritePerformer for counter writes).
     * @param callback an optional callback to be run if and when the write is
     * @param requestTime object holding times when request got enqueued and started execution
     */
    public static AbstractWriteResponseHandler<IMutation> performWrite(IMutation mutation,
                                                                       ConsistencyLevel consistencyLevel,
                                                                       String localDataCenter,
                                                                       WritePerformer performer,
                                                                       Runnable callback,
                                                                       WriteType writeType,
                                                                       Dispatcher.RequestTime requestTime)
    {
        return performWrite(mutation, consistencyLevel, localDataCenter, performer, callback, writeType, requestTime, null);
    }

    /**
     * @param responseLoop where to deliver the replicas' acknowledgements (see
     *                     {@link AbstractWriteResponseHandler#deliverResponsesOn}), or null for the response stage
     */
    private static AbstractWriteResponseHandler<IMutation> performWrite(IMutation mutation,
                                                                        ConsistencyLevel consistencyLevel,
                                                                        String localDataCenter,
                                                                        WritePerformer performer,
                                                                        Runnable callback,
                                                                        WriteType writeType,
                                                                        Dispatcher.RequestTime requestTime,
                                                                        @Nullable EventLoop responseLoop)
    {
        String keyspaceName = mutation.getKeyspaceName();
        Keyspace keyspace = Keyspace.open(keyspaceName);
        Token tk = mutation.key().getToken();

        ReplicaPlan.ForWrite replicaPlan = ReplicaPlans.forWrite(keyspace, consistencyLevel, tk, ReplicaPlans.writeNormal);

        if (replicaPlan.lookup(FBUtilities.getBroadcastAddressAndPort()) != null)
            writeMetrics.localRequests.mark();
        else
            writeMetrics.remoteRequests.mark();

        AbstractReplicationStrategy rs = replicaPlan.replicationStrategy();
        AbstractWriteResponseHandler<IMutation> responseHandler = rs.getWriteResponseHandler(replicaPlan, callback, writeType, mutation.hintOnFailure(), requestTime);
        if (responseLoop != null)
            responseHandler.deliverResponsesOn(responseLoop);

        performer.apply(mutation, replicaPlan, responseHandler, localDataCenter, requestTime);
        return responseHandler;
    }

    // same as performWrites except does not initiate writes (but does perform availability checks).
    private static WriteResponseHandlerWrapper wrapBatchResponseHandler(Mutation mutation,
                                                                        ReplicaPlan.ForWrite replicaPlan,
                                                                        ConsistencyLevel batchConsistencyLevel,
                                                                        WriteType writeType,
                                                                        BatchlogResponseHandler.BatchlogCleanup cleanup,
                                                                        Dispatcher.RequestTime requestTime)
    {
        AbstractReplicationStrategy rs = replicaPlan.replicationStrategy();
        AbstractWriteResponseHandler<IMutation> writeHandler = rs.getWriteResponseHandler(replicaPlan, null, writeType, mutation, requestTime);
        BatchlogResponseHandler<IMutation> batchHandler = new BatchlogResponseHandler<>(writeHandler, batchConsistencyLevel.blockFor(rs), cleanup, requestTime);
        return new WriteResponseHandlerWrapper(batchHandler, mutation);
    }

    /**
     * Same as performWrites except does not initiate writes (but does perform availability checks).
     * Keeps track of ViewWriteMetrics
     */
    private static WriteResponseHandlerWrapper wrapViewBatchResponseHandler(Mutation mutation,
                                                                            ConsistencyLevel batchConsistencyLevel,
                                                                            ReplicaPlan.ForWrite replicaPlan,
                                                                            AtomicLong baseComplete,
                                                                            WriteType writeType,
                                                                            BatchlogResponseHandler.BatchlogCleanup cleanup,
                                                                            Dispatcher.RequestTime requestTime)
    {
        AbstractReplicationStrategy replicationStrategy = replicaPlan.replicationStrategy();
        AbstractWriteResponseHandler<IMutation> writeHandler = replicationStrategy.getWriteResponseHandler(replicaPlan, () -> {
            long delay = Math.max(0, currentTimeMillis() - baseComplete.get());
            viewWriteMetrics.viewWriteLatency.update(delay, MILLISECONDS);
        }, writeType, mutation, requestTime);
        BatchlogResponseHandler<IMutation> batchHandler = new ViewWriteMetricsWrapped(writeHandler, batchConsistencyLevel.blockFor(replicationStrategy), cleanup, requestTime);
        return new WriteResponseHandlerWrapper(batchHandler, mutation);
    }

    // used by atomic_batch_mutate to decouple availability check from the write itself, caches consistency level and endpoints.
    public static class WriteResponseHandlerWrapper
    {
        @Nonnull
        public final BatchlogResponseHandler<IMutation> handler;
        @Nonnull
        public final Mutation mutation;

        public WriteResponseHandlerWrapper(@Nonnull BatchlogResponseHandler<IMutation> handler, @Nonnull Mutation mutation)
        {
            checkNotNull(handler);
            checkNotNull(mutation);
            this.handler = handler;
            this.mutation = mutation;
        }
    }

    /**
     * Send the mutations to the right targets, write it locally if it corresponds or writes a hint when the node
     * is not available.
     *
     * Note about hints:
     * <pre>
     * {@code
     * | Hinted Handoff | Consist. Level |
     * | on             |       >=1      | --> wait for hints. We DO NOT notify the handler with handler.response() for hints;
     * | on             |       ANY      | --> wait for hints. Responses count towards consistency.
     * | off            |       >=1      | --> DO NOT fire hints. And DO NOT wait for them to complete.
     * | off            |       ANY      | --> DO NOT fire hints. And DO NOT wait for them to complete.
     * }
     * </pre>
     *
     * @throws OverloadedException if the hints cannot be written/enqueued
     */
    public static void sendToHintedReplicas(final Mutation mutation,
                                            ReplicaPlan.ForWrite plan,
                                            AbstractWriteResponseHandler<IMutation> responseHandler,
                                            String localDataCenter,
                                            Stage stage,
                                            Dispatcher.RequestTime requestTime)
    throws OverloadedException
    {
        // this dc replicas:
        Collection<Replica> localDc = null;
        // extra-datacenter replicas, grouped by dc
        Map<String, Collection<Replica>> dcGroups = null;
        // only need to create a Message for non-local writes
        Message<Mutation> message = null;

        boolean insertLocal = false;
        Replica localReplica = null;
        Collection<Replica> endpointsToHint = null;

        // For performance, Mutation caches serialized buffers that are computed lazily in serializedBuffer(). That
        // computation is not synchronized however and we will potentially call that method concurrently for each
        // dispatched message (not that concurrent calls to serializedBuffer() are "unsafe" per se, just that they
        // may result in multiple computations, making the caching optimization moot). So forcing the serialization
        // here to make sure it's already cached/computed when it's concurrently used later.
        // Side note: we have one cached buffers for each used EncodingVersion and this only pre-compute the one for
        // the current version, but it's just an optimization and we're ok not optimizing for mixed-version clusters.
        Mutation.serializer.prepareSerializedBuffer(mutation, MessagingService.current_version);

        for (Replica destination : plan.contacts())
        {
            checkHintOverload(destination);

            if (plan.isAlive(destination))
            {
                if (destination.isSelf())
                {
                    insertLocal = true;
                    localReplica = destination;
                }
                else
                {
                    // belongs on a different server
                    if (message == null)
                    {
                        message = Message.outWithFlag(MUTATION_REQ,
                                                      mutation,
                                                      requestTime,
                                                      MessageFlag.CALL_BACK_ON_FAILURE);
                    }

                    String dc = DatabaseDescriptor.getLocator().location(destination.endpoint()).datacenter;

                    // direct writes to local DC or old Cassandra versions
                    // (1.1 knows how to forward old-style String message IDs; updated to int in 2.0)
                    if (localDataCenter.equals(dc))
                    {
                        if (localDc == null)
                            localDc = new ArrayList<>(plan.contacts().size());

                        localDc.add(destination);
                    }
                    else
                    {
                        if (dcGroups == null)
                            dcGroups = new HashMap<>();

                        Collection<Replica> messages = dcGroups.get(dc);
                        if (messages == null)
                            messages = dcGroups.computeIfAbsent(dc, (v) -> new ArrayList<>(3)); // most DCs will have <= 3 replicas

                        messages.add(destination);
                    }
                }
            }
            else
            {
                //Immediately mark the response as expired since the request will not be sent
                responseHandler.expired();
                if (shouldHint(destination))
                {
                    if (endpointsToHint == null)
                        endpointsToHint = new ArrayList<>();

                    endpointsToHint.add(destination);
                }
            }
        }

        // Queued on the mutation stage, never written here
        if (endpointsToHint != null && requestTime.shouldSendHints())
            submitHint(mutation, EndpointsForToken.copyOf(mutation.key().getToken(), endpointsToHint), responseHandler);

        // On an event loop the remote writes are sent first, so they run while the local apply does
        boolean localOnLoop = insertLocal && stage == Stage.MUTATION && isInlineWriteCoordinator();
        if (insertLocal && !localOnLoop)
        {
            checkNotNull(localReplica);
            performLocally(stage, localReplica, mutation::apply, responseHandler, mutation, requestTime);
        }

        if (localDc != null)
        {
            for (Replica destination : localDc)
                MessagingService.instance().sendWriteWithCallback(message, destination, responseHandler);
        }
        if (dcGroups != null)
        {
            // for each datacenter, send the message to one node to relay the write to other replicas
            for (Collection<Replica> dcTargets : dcGroups.values())
                sendMessagesToNonlocalDC(message, EndpointsForToken.copyOf(mutation.key().getToken(), dcTargets), responseHandler);
        }

        if (localOnLoop)
        {
            checkNotNull(localReplica);
            new LoopLocalWrite(localReplica, mutation, responseHandler, requestTime).run();
        }
    }

    private static void checkHintOverload(Replica destination)
    {
        // avoid OOMing due to excess hints.  we need to do this check even for "live" nodes, since we can
        // still generate hints for those if it's overloaded or simply dead but not yet known-to-be-dead.
        // The idea is that if we have over maxHintsInProgress hints in flight, this is probably due to
        // a small number of nodes causing problems, so we should avoid shutting down writes completely to
        // healthy nodes.  Any node with no hintsInProgress is considered healthy.
        if (StorageMetrics.totalHintsInProgress.getCount() > maxHintsInProgress
                && (getHintsInProgressFor(destination.endpoint()).get() > 0 && shouldHint(destination)))
        {
            throw new OverloadedException("Too many in flight hints: " + StorageMetrics.totalHintsInProgress.getCount() +
                                          " destination: " + destination +
                                          " destination hints: " + getHintsInProgressFor(destination.endpoint()).get());
        }
    }

    /*
     * Send the message to the first replica of targets, and have it forward the message to others in its DC
     */
    private static void sendMessagesToNonlocalDC(Message<? extends IMutation> message,
                                                 EndpointsForToken targets,
                                                 AbstractWriteResponseHandler<IMutation> handler)
    {
        final Replica target;

        if (targets.size() > 1)
        {
            target = pickReplica(targets);
            EndpointsForToken forwardToReplicas = targets.filter(r -> r != target, targets.size());

            for (Replica replica : forwardToReplicas)
            {
                MessagingService.instance().callbacks.addWithExpiration(handler, message, replica);
                logger.trace("Adding FWD message to {}@{}", message.id(), replica);
            }

            // starting with 4.0, use the same message id for all replicas
            long[] messageIds = new long[forwardToReplicas.size()];
            Arrays.fill(messageIds, message.id());

            message = message.withForwardTo(new ForwardingInfo(forwardToReplicas.endpointList(), messageIds));
        }
        else
        {
            target = targets.get(0);
        }

        Tracing.trace("Sending mutation to remote replica {}", target);
        MessagingService.instance().sendWriteWithCallback(message, target, handler);
        logger.trace("Sending message to {}@{}", message.id(), target);
    }

    private static Replica pickReplica(EndpointsForToken targets)
    {
        EndpointsForToken healthy = targets.filter(r -> DynamicEndpointSnitch.getSeverity(r.endpoint()) == 0);
        EndpointsForToken select = healthy.isEmpty() ? targets : healthy;
        return select.get(ThreadLocalRandom.current().nextInt(0, select.size()));
    }

    private static void performLocally(Stage stage, Replica localReplica, final Runnable runnable, String description, Dispatcher.RequestTime requestTime)
    {
        stage.maybeExecuteImmediately(new LocalMutationRunnable(localReplica, requestTime)
        {
            public void runMayThrow()
            {
                try
                {
                    runnable.run();
                }
                catch (Exception ex)
                {
                    logger.error("Failed to apply mutation locally : ", ex);
                }
            }

            @Override
            public String description()
            {
                return description;
            }

            @Override
            protected Verb verb()
            {
                return Verb.MUTATION_REQ;
            }
        });
    }

    private static void performLocally(Stage stage, Replica localReplica, final Runnable runnable, final RequestCallback<?> handler, Object description, Dispatcher.RequestTime requestTime)
    {
        LocalMutationRunnable localMutationRunnable = new LocalWriteRunnable(localReplica, runnable, handler, description, requestTime);

        stage.maybeExecuteImmediately(localMutationRunnable);
    }

    /** A local apply that acknowledges {@code handler}, or fails it with what the apply threw. */
    private static class LocalWriteRunnable extends LocalMutationRunnable
    {
        final Runnable runnable;
        final RequestCallback<?> handler;
        final Object description;

        LocalWriteRunnable(Replica localReplica, Runnable runnable, RequestCallback<?> handler, Object description, Dispatcher.RequestTime requestTime)
        {
            super(localReplica, requestTime);
            this.runnable = runnable;
            this.handler = handler;
            this.description = description;
        }

        public void runMayThrow()
        {
            try
            {
                MessageParams.reset();

                boolean trackWriteWarnings = description instanceof Mutation && handler instanceof AbstractWriteResponseHandler && DatabaseDescriptor.getWriteThresholdsEnabled();
                if (trackWriteWarnings)
                    WriteThresholds.checkWriteThresholds((Mutation) description);
                runnable.run();

                handler.onResponse(null);
            }
            catch (Exception ex)
            {
                failed(ex);
            }
            finally
            {
                MessageParams.reset();
            }
        }

        void failed(Throwable t)
        {
            if (!(t instanceof WriteTimeoutException) && !(t instanceof RetryOnDifferentSystemException))
                logger.error("Failed to apply mutation locally : ", t);
            handler.onFailure(FBUtilities.getBroadcastAddressAndPort(), RequestFailure.forException(t));
        }

        @Override
        public String description()
        {
            // description is an Object and toString() called so we do not have to evaluate the Mutation.toString()
            // unless expliclitly checked
            return description.toString();
        }

        @Override
        protected Verb verb()
        {
            return Verb.MUTATION_REQ;
        }
    }

    /**
     * An inline write's local apply. On its event loop it runs inside the write scope: anything that would wait before
     * the commit log append redoes only this apply on {@code Stage.MUTATION}, never the hints or sends before it; after
     * the append, the rest continues off the loop and acknowledges from there. Run anywhere else, as a missed deadline's
     * hint or a redo, it applies as the stage always has.
     */
    @VisibleForTesting
    static final class LoopLocalWrite extends LocalWriteRunnable
    {
        private final Mutation mutation;

        LoopLocalWrite(Replica localReplica, Mutation mutation, RequestCallback<?> handler, Dispatcher.RequestTime requestTime)
        {
            super(localReplica, mutation::apply, handler, mutation, requestTime);
            this.mutation = mutation;
        }

        @Override
        public void runMayThrow()
        {
            if (NativeLoops.currentIndex() < 0)
            {
                super.runMayThrow();
                return;
            }

            try
            {
                MessageParams.reset();
                if (DatabaseDescriptor.getWriteThresholdsEnabled())
                    WriteThresholds.checkWriteThresholds(mutation);

                Future<?> applied = null;
                WriteWouldBlockException gaveUp = null;
                WriteWouldBlockException.HandOff rest;
                WriteWouldBlockException.enterScope();
                try
                {
                    // Deferrable, unlike apply(): only that may finish off the loop after its commit log append
                    applied = mutation.applyFuture();
                }
                catch (WriteWouldBlockException e)
                {
                    // Caught before any other: a give-up is not a failure
                    gaveUp = e;
                }
                finally
                {
                    rest = WriteWouldBlockException.exitScope();
                }

                if (rest != null)
                    continueOffLoop(rest);
                if (gaveUp != null)
                {
                    gaveUp.countGiveUp();
                    InlineRequests.markInlineWriteLocalGiveUp();
                    // execute, not maybeExecuteImmediately, which could run it right here
                    Stage.MUTATION.execute(this);
                    return;
                }

                if (applied.isDone())
                {
                    // Before the reset below: the handler reads the write's warnings from MessageParams
                    if (applied.isSuccess())
                        handler.onResponse(null);
                    else
                        failed(applied.cause());
                }
                else
                {
                    Map<ParamType, Object> params = MessageParams.capture();
                    applied.addCallback(ignored -> acknowledge(params), this::failed);
                }
            }
            catch (Exception ex)
            {
                failed(ex);
            }
            finally
            {
                MessageParams.reset();
            }
        }

        /** The rest holds the write's op group open, which every flush waits for: it must run. */
        private static void continueOffLoop(WriteWouldBlockException.HandOff rest)
        {
            try
            {
                rest.execute(ExecutorLocals.current(), Stage.MUTATION, () -> {});
            }
            catch (Throwable t)
            {
                JVMStabilityInspector.inspectThrowable(t);
                logger.error("Could not hand off the rest of a local write", t);
            }
        }

        private void acknowledge(Map<ParamType, Object> params)
        {
            MessageParams.reset();
            params.forEach(MessageParams::add);
            try
            {
                handler.onResponse(null);
            }
            finally
            {
                MessageParams.reset();
            }
        }
    }

    /**
     * Handle counter mutation on the coordinator host.
     *
     * A counter mutation needs to first be applied to a replica (that we'll call the leader for the mutation) before being
     * replicated to the other endpoint. To achieve so, there is two case:
     *   1) the coordinator host is a replica: we proceed to applying the update locally and replicate throug
     *   applyCounterMutationOnCoordinator
     *   2) the coordinator is not a replica: we forward the (counter)mutation to a chosen replica (that will proceed through
     *   applyCounterMutationOnLeader upon receive) and wait for its acknowledgment.
     *
     * Implementation note: We check if we can fulfill the CL on the coordinator host even if he is not a replica to allow
     * quicker response and because the WriteResponseHandlers don't make it easy to send back an error. We also always gather
     * the write latencies at the coordinator node to make gathering point similar to the case of standard writes.
     */
    public static AbstractWriteResponseHandler<IMutation> mutateCounter(CounterMutation cm, String localDataCenter, Dispatcher.RequestTime requestTime) throws UnavailableException, OverloadedException
    {
        ClusterMetadata metadata = ClusterMetadata.current();
        Replica replica = ReplicaPlans.findCounterLeaderReplica(metadata, cm.getKeyspaceName(), cm.key(), localDataCenter, cm.consistency());

        if (replica.isSelf())
        {
            return applyCounterMutationOnCoordinator(cm, localDataCenter, requestTime);
        }
        else
        {
            // Exit now if we can't fulfill the CL here instead of forwarding to the leader replica
            String keyspaceName = cm.getKeyspaceName();
            Keyspace keyspace = Keyspace.open(keyspaceName);
            Token tk = cm.key().getToken();

            // we build this ONLY to perform the sufficiency check that happens on construction
            ReplicaPlans.forWrite(metadata, keyspace, cm.consistency(), tk, ReplicaPlans.writeAll);

            // This host isn't a replica, so mark the request as being remote. If this host is a
            // replica, applyCounterMutationOnCoordinator() in the branch above will call performWrite(), and
            // there we'll mark a local request against the metrics.
            writeMetrics.remoteRequests.mark();

            ReplicaPlan.ForWrite forWrite = ReplicaPlans.forForwardingCounterWrite(metadata, keyspace, tk,
                                                                                   clm -> ReplicaPlans.findCounterLeaderReplica(clm, cm.getKeyspaceName(), cm.key(), localDataCenter, cm.consistency()));
            // Forward the actual update to the chosen leader replica
            AbstractWriteResponseHandler<IMutation> responseHandler = new WriteResponseHandler<>(forWrite,
                                                                                                 WriteType.COUNTER, null, requestTime);

            Tracing.trace("Enqueuing counter update to {}", replica);
            Message message = Message.outWithFlag(Verb.COUNTER_MUTATION_REQ, cm, MessageFlag.CALL_BACK_ON_FAILURE);
            MessagingService.instance().sendWriteWithCallback(message, replica, responseHandler);
            return responseHandler;
        }
    }

    // Must be called on a replica of the mutation. This replica becomes the
    // leader of this mutation.
    public static AbstractWriteResponseHandler<IMutation> applyCounterMutationOnLeader(CounterMutation cm, String localDataCenter, Runnable callback, Dispatcher.RequestTime requestTime)
    throws UnavailableException, OverloadedException
    {
        return performWrite(cm, cm.consistency(), localDataCenter, counterWritePerformer, callback, WriteType.COUNTER, requestTime);
    }

    // Same as applyCounterMutationOnLeader but must with the difference that it use the MUTATION stage to execute the write (while
    // applyCounterMutationOnLeader assumes it is on the MUTATION stage already)
    public static AbstractWriteResponseHandler<IMutation> applyCounterMutationOnCoordinator(CounterMutation cm, String localDataCenter, Dispatcher.RequestTime requestTime)
    throws UnavailableException, OverloadedException
    {
        return performWrite(cm, cm.consistency(), localDataCenter, counterWriteOnCoordinatorPerformer, null, WriteType.COUNTER, requestTime);
    }

    private static Runnable counterWriteTask(final IMutation mutation,
                                             final ReplicaPlan.ForWrite replicaPlan,
                                             final AbstractWriteResponseHandler<IMutation> responseHandler,
                                             final String localDataCenter,
                                             final Dispatcher.RequestTime requestTime)
    {
        return new DroppableRunnable(Verb.COUNTER_MUTATION_REQ, requestTime)
        {
            @Override
            public void runMayThrow() throws OverloadedException, WriteTimeoutException
            {
                assert mutation instanceof CounterMutation;

                Mutation result = ((CounterMutation) mutation).applyCounterMutation();
                responseHandler.onResponse(null);
                sendToHintedReplicas(result, replicaPlan, responseHandler, localDataCenter, Stage.COUNTER_MUTATION, requestTime);
            }
        };
    }

    private static boolean systemKeyspaceQuery(List<? extends ReadCommand> cmds)
    {
        for (ReadCommand cmd : cmds)
            if (!SchemaConstants.isLocalSystemKeyspace(cmd.metadata().keyspace))
                return false;
        return true;
    }

    public static RowIterator readOne(SinglePartitionReadCommand command, ConsistencyLevel consistencyLevel, Dispatcher.RequestTime requestTime)
    throws UnavailableException, IsBootstrappingException, ReadFailureException, ReadTimeoutException, InvalidRequestException
    {
        return PartitionIterators.getOnlyElement(read(SinglePartitionReadCommand.Group.one(command), consistencyLevel, requestTime), command);
    }

    /**
     * Performs the actual reading of a row out of the StorageService, fetching
     * a specific set of column names from a given column family.
     */
    public static PartitionIterator read(SinglePartitionReadCommand.Group group, ConsistencyLevel consistencyLevel, Dispatcher.RequestTime requestTime)
    throws UnavailableException, IsBootstrappingException, ReadFailureException, ReadTimeoutException, InvalidRequestException
    {
        checkDenylist(group);

        return consistencyLevel.isSerialConsistency()
             ? readWithConsensus(group, consistencyLevel, requestTime)
             : dispatchReadWithRetryOnDifferentSystem(group, consistencyLevel, ReadCoordinator.DEFAULT, requestTime);
    }

    private static final boolean ASYNC_COORDINATOR_READS = CassandraRelevantProperties.ASYNC_COORDINATOR_READS.getBoolean()
                                                           && CassandraRelevantProperties.CQL_ASYNC_REQUESTS.getBoolean();

    private static final DefaultNameFactory ASYNC_READ_METRICS = new DefaultNameFactory(ClientMetrics.TYPE_NAME);
    /** Async reads with every response already in once sent, finished on the calling thread. */
    private static final Counter asyncReadsImmediate = Metrics.counter(ASYNC_READ_METRICS.createMetricName("AsyncReadsImmediate"));
    /** Async reads that waited for responses or the deadline, then resumed on the request pool. */
    private static final Counter asyncReadsResumed = Metrics.counter(ASYNC_READ_METRICS.createMetricName("AsyncReadsResumed"));
    /** Inline reads (see {@link InlineReads#isInline}) that had to wait, e.g. a dropped local read: the event
     *  loop is freed, and the read finishes on the request pool. */
    private static final Counter inlineReadsResumed = Metrics.counter(ASYNC_READ_METRICS.createMetricName("CqlInlineReadsResumed"));
    /** Inline local reads that reached storage not in memory, gave up the event loop and were redone on
     *  {@link Stage#READ}. Chunk-cache misses and table read latencies include these aborted attempts. */
    private static final Counter inlineReadsWouldBlock = Metrics.counter(ASYNC_READ_METRICS.createMetricName("CqlInlineReadsWouldBlock"));

    /** QUORUM inline reads (see {@link InlineRequests#QUORUM_INLINE_READS}) finished on their event loop. */
    private static final Counter quorumInlineFinishedOnLoop = Metrics.counter(ASYNC_READ_METRICS.createMetricName("CqlQuorumInlineReadsFinishedOnLoop"));
    /** QUORUM inline reads whose replicas disagreed: the read repair and the rest of the read ran on the request pool. */
    private static final Counter quorumInlineRepaired = Metrics.counter(ASYNC_READ_METRICS.createMetricName("CqlQuorumInlineReadsRepaired"));
    /** QUORUM inline reads whose event loop refused the resume, so they finished on the request pool. */
    private static final Counter quorumInlineLoopRejected = Metrics.counter(ASYNC_READ_METRICS.createMetricName("CqlQuorumInlineReadsLoopRejected"));

    /** Client writes whose outcome was decided on their request's event loop (see {@link ResponseLoopRouter}). */
    private static final Counter writesCompletedOnLoop = Metrics.counter(ASYNC_READ_METRICS.createMetricName("CqlWritesCompletedOnLoop"));

    @VisibleForTesting
    public static long writesCompletedOnLoopCount() { return writesCompletedOnLoop.getCount(); }
    @VisibleForTesting
    public static long quorumInlineFinishedOnLoopCount() { return quorumInlineFinishedOnLoop.getCount(); }
    @VisibleForTesting
    public static long quorumInlineRepairedCount() { return quorumInlineRepaired.getCount(); }
    @VisibleForTesting
    public static long quorumInlineLoopRejectedCount() { return quorumInlineLoopRejected.getCount(); }
    @VisibleForTesting
    public static long asyncReadsImmediateCount() { return asyncReadsImmediate.getCount(); }
    @VisibleForTesting
    public static long asyncReadsResumedCount() { return asyncReadsResumed.getCount(); }
    @VisibleForTesting
    public static long inlineReadsResumedCount() { return inlineReadsResumed.getCount(); }
    @VisibleForTesting
    public static long inlineReadsWouldBlockCount() { return inlineReadsWouldBlock.getCount(); }

    /**
     * {@link #read}, without parking the calling thread on replica responses when the read allows it: once
     * enough replicas answer or the deadline passes, the rest of the read and the future's listeners run on
     * {@link Dispatcher#requestExecutor()} with the caller's thread-local context, or on the calling thread if
     * every response is already in. A QUORUM inline read finishes on its event loop instead (see
     * {@link InlineRequests#QUORUM_INLINE_READS}). Other reads (serial, Accord) run {@link #read} now, or on the
     * request pool if called inline.
     */
    public static Future<PartitionIterator> readAsync(SinglePartitionReadCommand.Group group, ConsistencyLevel consistencyLevel, Dispatcher.RequestTime requestTime)
    {
        // Captured here: the read may finish on a task where the inline marker is no longer set
        boolean inline = InlineReads.isInline();
        try
        {
            if (!ASYNC_COORDINATOR_READS || consistencyLevel.isSerialConsistency())
                return ImmediateFuture.success(read(group, consistencyLevel, requestTime));
            if (ConsensusRequestRouter.mayReadNonSeriallyThroughAccord(ClusterMetadata.current(), group.queries.get(0).metadata().id))
            {
                if (!inline)
                    return ImmediateFuture.success(read(group, consistencyLevel, requestTime));
                // An Accord read waits on other nodes, which the event loop must not do. The inline gate cannot
                // exclude it: a table can move to Accord after the gate passed.
                AsyncPromise<PartitionIterator> result = new AsyncPromise<>();
                new RequestContext().resume(result, () -> read(group, consistencyLevel, requestTime));
                return result;
            }

            checkDenylist(group);
            Tracing.trace("Split reads into Accord {} and normal {}", null, group);
        }
        catch (Throwable t)
        {
            return ImmediateFuture.failure(t);
        }

        Future<PartitionIterator> regular = readRegularAsync(group, consistencyLevel, requestTime);
        if (regular.isDone())
            return completeReadAsync(regular.getNow(), regular.cause(), group, consistencyLevel, requestTime, inline);

        AsyncPromise<PartitionIterator> result = new AsyncPromise<>();
        regular.addCallback((partitions, failure) -> {
            completeReadAsync(partitions, failure, group, consistencyLevel, requestTime, inline).addCallback((completed, error) -> {
                if (error == null)
                    result.trySuccess(completed);
                else
                    result.tryFailure(error);
            });
        });
        return result;
    }

    /**
     * What {@link #dispatchReadWithRetryOnDifferentSystem} does with the outcome of a regular read. A retry reads
     * synchronously, so for an inline read it moves to the request pool.
     */
    private static Future<PartitionIterator> completeReadAsync(PartitionIterator partitions, Throwable failure, SinglePartitionReadCommand.Group group,
                                                               ConsistencyLevel consistencyLevel, Dispatcher.RequestTime requestTime, boolean inline)
    {
        try
        {
            if (failure == null || !isRetriable(failure, consistencyLevel))
                return ImmediateFuture.success(completeReadOrThrow(partitions, failure, group));
            if (!inline)
                return ImmediateFuture.success(dispatchReadWithRetryOnDifferentSystem(group, consistencyLevel, ReadCoordinator.DEFAULT, requestTime));

            AsyncPromise<PartitionIterator> retried = new AsyncPromise<>();
            new RequestContext().resume(retried, () -> dispatchReadWithRetryOnDifferentSystem(group, consistencyLevel, ReadCoordinator.DEFAULT, requestTime));
            return retried;
        }
        catch (Throwable t)
        {
            return ImmediateFuture.failure(t);
        }
    }

    /** Marks and traces a retriable regular-read failure as {@link #dispatchReadWithRetryOnDifferentSystem} does. */
    private static boolean isRetriable(Throwable failure, ConsistencyLevel consistencyLevel)
    {

        if (failure instanceof RetryOnDifferentSystemException)
        {
            readMetrics.retryDifferentSystem.mark();
            readMetricsForLevel(consistencyLevel).retryDifferentSystem.mark();
            logger.debug("Retrying reads on different system because some reads were misrouted according to Accord");
            Tracing.trace("Got {} from normal reads, will retry", failure);
            return true;
        }
        if (failure instanceof CoordinatorBehindException)
        {
            readMetrics.retryCoordinatorBehind.mark();
            readMetricsForLevel(consistencyLevel).retryCoordinatorBehind.mark();
            logger.debug("Retrying reads now that coordinator has caught up to cluster metadata");
            Tracing.trace("Got {} from normal reads, will retry", failure);
            return true;
        }
        return false;
    }

    private static PartitionIterator completeReadOrThrow(PartitionIterator partitions, Throwable failure, SinglePartitionReadCommand.Group group)
    {
        if (failure == null)
        {
            Tracing.trace("Successfully executed normal reads");
            return maybeEnforceLimits(partitions, group);
        }
        // Unexpected error so it would be helpful to have details
        Tracing.trace("{}", getStackTraceAsToString(failure));
        throw unchecked(failure);
    }

    /** {@link #readRegular}, waiting for responses without parking; see {@link #readAsync}. */
    private static Future<PartitionIterator> readRegularAsync(SinglePartitionReadCommand.Group group, ConsistencyLevel consistencyLevel, Dispatcher.RequestTime requestTime)
    {
        long start = nanoTime();
        EventLoop loop = finishingLoop(group, consistencyLevel, requestTime);
        AbstractReadExecutor[] reads;
        try
        {
            reads = startReads(group.queries, consistencyLevel, ReadCoordinator.DEFAULT, requestTime, loop);
        }
        catch (Throwable t)
        {
            return ImmediateFuture.failure(failReadRegular(t, start, consistencyLevel, group));
        }

        boolean allSignalled = true;
        for (AbstractReadExecutor read : reads)
            allSignalled &= read.handler().isSignalled();
        if (allSignalled)
        {
            asyncReadsImmediate.inc();
            if (loop != null)
            {
                AsyncPromise<PartitionIterator> result = new AsyncPromise<>();
                finishOnLoop(reads, start, consistencyLevel, group, new RequestContext(), result);
                return result;
            }
            try
            {
                return ImmediateFuture.success(finishReadRegular(start, consistencyLevel, group, () -> finishReads(reads, false)));
            }
            catch (Throwable t)
            {
                return ImmediateFuture.failure(t);
            }
        }

        asyncReadsResumed.inc();
        if (loop == null && InlineReads.isInline())
            inlineReadsResumed.inc();
        AsyncPromise<PartitionIterator> result = new AsyncPromise<>();
        RequestContext context = new RequestContext();
        // The latency metrics time the read, as the blocking path does, not its wait for a thread to resume it
        LongConsumer finish = loop == null
                              ? handedOff -> context.resume(result, () -> finishReadRegular(start + nanoTime() - handedOff, consistencyLevel, group, () -> finishReads(reads, false)))
                              : handedOff -> context.resumeOn(loop, result, () -> finishOnLoop(reads, start + nanoTime() - handedOff, consistencyLevel, group, context, result));

        ScheduledExecutorService scheduler = requestTime.timeoutScheduler() != null
                                             ? requestTime.timeoutScheduler()
                                             : ScheduledExecutors.scheduledFastTasks;
        for (AbstractReadExecutor read : reads)
            read.scheduleAdditionalReplicas(scheduler);

        long deadline = Long.MIN_VALUE;
        for (SinglePartitionReadCommand command : group.queries)
            deadline = Math.max(deadline, requestTime.computeDeadline(command.getTimeout(NANOSECONDS)));
        ResumeOnce resume = new ResumeOnce(finish);
        resume.deadline = scheduler.schedule(resume, Math.max(0, deadline - nanoTime()), NANOSECONDS);

        AtomicInteger unsignalled = new AtomicInteger(reads.length);
        for (AbstractReadExecutor read : reads)
        {
            if (read.handler().isSignalled())
            {
                read.markSignalled(Long.MIN_VALUE);
                if (unsignalled.decrementAndGet() == 0)
                    resume.run();
            }
            else
            {
                read.handler().whenSignalled().addListener(() -> {
                    read.markSignalled(nanoTime());
                    if (unsignalled.decrementAndGet() == 0)
                        resume.run();
                });
            }
        }
        return result;
    }

    /**
     * The event loop to finish {@code group}'s read on, or null to finish it on the request pool. Only a QUORUM inline
     * read of one partition gets one: its caller returns at once rather than wait, so no thread on the loop can be
     * waiting for the replies the loop must run. Nested reads, and read repair's own callback, never get one.
     */
    private static EventLoop finishingLoop(SinglePartitionReadCommand.Group group, ConsistencyLevel consistencyLevel, Dispatcher.RequestTime requestTime)
    {
        if (!InlineRequests.QUORUM_INLINE_READS || !InlineReads.isInline() || group.queries.size() != 1
            || (consistencyLevel != ConsistencyLevel.QUORUM && consistencyLevel != ConsistencyLevel.LOCAL_QUORUM))
            return null;
        ScheduledExecutorService scheduler = requestTime.timeoutScheduler();
        return scheduler instanceof EventLoop && ((EventLoop) scheduler).inEventLoop() ? (EventLoop) scheduler : null;
    }

    /**
     * Finishes a read on its event loop when the replicas agree. A mismatch's read repair waits for replicas, so it
     * and the rest of the read move to the request pool.
     */
    private static void finishOnLoop(AbstractReadExecutor[] reads, long start, ConsistencyLevel consistencyLevel, SinglePartitionReadCommand.Group group,
                                     RequestContext context, AsyncPromise<PartitionIterator> result)
    {
        try
        {
            collectReads(reads, false);
        }
        catch (Throwable t)
        {
            result.tryFailure(failReadRegular(t, start, consistencyLevel, group));
            return;
        }

        Supplier<PartitionIterator> complete = () -> finishReadRegular(start, consistencyLevel, group, () -> completeReads(reads));
        // Collecting sets the result only when the replicas agree; a mismatch sets it once its repair resolves
        if (!reads[0].isDone())
        {
            quorumInlineRepaired.inc();
            context.resume(result, complete);
            return;
        }

        quorumInlineFinishedOnLoop.inc();
        try
        {
            result.trySuccess(complete.get());
        }
        catch (Throwable t)
        {
            result.tryFailure(t);
        }
    }

    /** Resumes an async read once: on the last response or at the deadline. */
    private static final class ResumeOnce extends AtomicBoolean implements Runnable
    {
        /** Takes the time of the hand-off, to exclude the wait for a thread from the read's latency. */
        private final LongConsumer finish;
        volatile ScheduledFuture<?> deadline;

        ResumeOnce(LongConsumer finish)
        {
            this.finish = finish;
        }

        @Override
        public void run()
        {
            if (!compareAndSet(false, true))
                return;
            ScheduledFuture<?> timer = deadline;
            if (timer != null)
                timer.cancel(false);
            finish.accept(nanoTime());
        }
    }

    /** A request's thread-local context, captured on its thread so another thread can finish the request. */
    private static final class RequestContext
    {
        private final ExecutorLocals locals = ExecutorLocals.current();
        private final Object warnings = CoordinatorWarnings.share();

        /** Runs {@code task} on the request pool under this context and completes {@code result} with its outcome. */
        void resume(AsyncPromise<PartitionIterator> result, Supplier<PartitionIterator> task)
        {
            try
            {
                Dispatcher.requestExecutor().execute(locals, () -> {
                    CoordinatorWarnings.restore(warnings);
                    try
                    {
                        result.trySuccess(task.get());
                    }
                    catch (Throwable t)
                    {
                        result.tryFailure(t);
                    }
                    finally
                    {
                        CoordinatorWarnings.captureAndClear();
                    }
                });
            }
            catch (Throwable t)
            {
                result.tryFailure(t);
            }
        }

        /**
         * Runs {@code task}, which completes {@code result}, on {@code loop} under this context. Always queued, never
         * run here: a caller still inside the request's first frame owns its warnings until that frame returns.
         */
        void resumeOn(EventLoop loop, AsyncPromise<PartitionIterator> result, Runnable task)
        {
            Runnable inContext = () -> {
                ExecutorLocals previous = locals.get();
                CoordinatorWarnings.restore(warnings);
                try
                {
                    task.run();
                }
                catch (Throwable t)
                {
                    result.tryFailure(t);
                }
                finally
                {
                    CoordinatorWarnings.captureAndClear();
                    previous.close();
                }
            };
            try
            {
                loop.execute(inContext);
            }
            catch (Throwable t)
            {
                // A loop shutting down refuses tasks; the request pool can still finish the read
                quorumInlineLoopRejected.inc();
                try
                {
                    Dispatcher.requestExecutor().execute(inContext);
                }
                catch (Throwable t2)
                {
                    result.tryFailure(t2);
                }
            }
        }
    }

    private static void checkDenylist(SinglePartitionReadCommand.Group group)
    {
        if (DatabaseDescriptor.getPartitionDenylistEnabled() && DatabaseDescriptor.getDenylistReadsEnabled())
        {
            for (SinglePartitionReadCommand command : group.queries)
            {
                if (!partitionDenylist.isKeyPermitted(command.metadata().id, command.partitionKey().getKey()))
                {
                    denylistMetrics.incrementReadsRejected();
                    throw new InvalidRequestException(String.format("Unable to read denylisted partition [0x%s] in %s/%s",
                                                                    command.partitionKey().toString(), command.metadata().keyspace, command.metadata().name));
                }
            }
        }
    }

    public static boolean hasJoined()
    {
        ClusterMetadata metadata = ClusterMetadata.current();
        if (metadata == null)
            return false;

        if (metadata.myNodeId() == null)
            return false;

        return metadata.myNodeState() == NodeState.JOINED;
    }

    private static ConsensusRoutingDecision consensusRouting(ClusterMetadata cm, TableMetadata metadata, DecoratedKey partitionKey, ConsistencyLevel consistencyLevel, Dispatcher.RequestTime requestTime, boolean isForWrite)
    {
        if (metadata.keyspace.equals(SchemaConstants.METADATA_KEYSPACE_NAME))
            return ConsensusRoutingDecision.PAXOSV2;
        return ConsensusRequestRouter.instance.routeAndMaybeMigrate(cm,
                                                                    partitionKey,
                                                                    metadata.id,
                                                                    consistencyLevel,
                                                                    requestTime,
                                                                    DatabaseDescriptor.getCasContentionTimeout(NANOSECONDS),
                                                                    isForWrite);
    }

    private static PartitionIterator readWithConsensus(SinglePartitionReadCommand.Group group, ConsistencyLevel consistencyLevel, Dispatcher.RequestTime requestTime)
    throws InvalidRequestException, UnavailableException, ReadFailureException, ReadTimeoutException
    {
        ConsensusAttemptResult lastResult;
        do
        {
            ClusterMetadata cm = ClusterMetadata.current();
            SinglePartitionReadCommand command = group.queries.get(0);
            ConsensusRoutingDecision decision = consensusRouting(cm, group.metadata(), command.partitionKey(), consistencyLevel, requestTime, false);
            switch (decision.target)
            {
                case paxosV2:
                    lastResult = Paxos.read(group, consistencyLevel, requestTime, decision.minHLC);
                    break;
                case paxosV1:
                    lastResult = legacyReadWithPaxos(group, consistencyLevel, requestTime);
                    break;
                case accord:
                    lastResult = readWithAccord(cm, group, consistencyLevel, requestTime);
                    break;
                default:
                    throw new IllegalStateException("Unsupported consensus " + decision);
            }
        } while (lastResult.shouldRetryOnNewConsensusProtocol);
        return lastResult.serialReadResult;
    }

    public static ConsistencyLevel consistencyLevelForAccordRead(ClusterMetadata cm, TableId tableId, SinglePartitionReadCommand.Group group, @Nullable ConsistencyLevel consistencyLevel)
    {
        // Null means no specific consistency behavior is required from Accord, it's functionally similar to
        // reading at ONE if you are reading data that wasn't written via Accord
        if (consistencyLevel == null)
            return null;

        TableParams tableParams = getTableMetadata(cm, tableId).params;
        TransactionalMode mode = tableParams.transactionalMode;
        TransactionalMigrationFromMode migrationFromMode = tableParams.transactionalMigrationFrom;
        for (SinglePartitionReadCommand command : group.queries)
        {
            // readCLForMode should return either null or the supplied consistency level
            // in which case we will read everything at that CL since Accord doesn't support per table
            // read consistency
            ConsistencyLevel readCL = mode.readCLForMode(migrationFromMode, consistencyLevel, cm, tableId, command.partitionKey().getToken());
            if (readCL != null)
                return readCL;
        }
        return null;
    }

    public static IAccordResult<TxnResult> readWithAccord(ClusterMetadata cm, PartitionRangeReadCommand command, AbstractBounds<PartitionPosition> range, ConsistencyLevel consistencyLevel, Dispatcher.RequestTime requestTime)
    {
        if (consistencyLevel != null && !IAccordService.SUPPORTED_READ_CONSISTENCY_LEVELS.contains(consistencyLevel))
            throw UnsupportedTransactionConsistencyLevel.read(consistencyLevel);

        TableMetadata tableMetadata = getTableMetadata(cm, command.metadata().id);
        TableParams tableParams = tableMetadata.params;
        consistencyLevel = tableParams.transactionalMode.readCLForMode(tableParams.transactionalMigrationFrom, consistencyLevel, cm, tableMetadata.id, command.dataRange().keyRange());
        TableMetadatas tables = TableMetadatas.of(tableMetadata);
        TxnRead read = TxnRead.createRangeRead(tables, command, range, consistencyLevel);
        Txn.Kind kind = shouldReadEphemerally(read.keys(), tableParams, Read);
        TableMetadatasAndKeys tablesAndKeys = new TableMetadatasAndKeys(tables, read.keys());
        Txn txn = new Txn.InMemory(kind, read.keys(), read, TxnQuery.RANGE_QUERY, null, tablesAndKeys);
        IAccordService accordService = AccordService.instance();
        return accordService.coordinateAsync(tableMetadata.epoch.getEpoch(), txn, consistencyLevel, requestTime);
    }

    private static IAccordResult<TxnResult> readWithAccordAsync(ClusterMetadata cm, SinglePartitionReadCommand.Group group, ConsistencyLevel consistencyLevel, Dispatcher.RequestTime requestTime)
    {
        if (consistencyLevel != null && !IAccordService.SUPPORTED_READ_CONSISTENCY_LEVELS.contains(consistencyLevel))
            throw UnsupportedTransactionConsistencyLevel.read(consistencyLevel);

        // If the non-SERIAL write strategy is sending all writes through Accord there is no need to use the supplied consistency
        // level since Accord will manage reading safely
        TableMetadata tableMetadata = getTableMetadata(cm, group.metadata().id);
        TableMetadatas tables = TableMetadatas.of(tableMetadata);
        TableParams tableParams = tableMetadata.params;
        TableMetadatasAndKeys.KeyCollector keyCollector = new TableMetadatasAndKeys.KeyCollector(tables);
        consistencyLevel = consistencyLevelForAccordRead(cm, tableMetadata.id, group, consistencyLevel);
        TxnRead read = TxnRead.createSerialRead(group.queries, consistencyLevel, keyCollector);
        Txn.Kind kind = shouldReadEphemerally(read.keys(), tableParams, Read);
        Txn txn = new Txn.InMemory(kind, read.keys(), read, TxnQuery.ALL, null, keyCollector.buildTablesAndKeys());
        return AccordService.instance().coordinateAsync(tableMetadata.epoch.getEpoch(), txn, consistencyLevel, requestTime);
    }

    private static ConsensusAttemptResult readWithAccord(ClusterMetadata cm, SinglePartitionReadCommand.Group group, ConsistencyLevel consistencyLevel, Dispatcher.RequestTime requestTime)
    {
        IAccordResult<TxnResult> accordResult = readWithAccordAsync(cm, group, consistencyLevel, requestTime);
        return getConsensusAttemptResultFromAsyncTxnResult(accordResult, group.queries.size(), index -> group.queries.get(index).isReversed());
    }

    /*
     * Used for both the SERIAL and non-SERIAL read path into Accord
     */
    public static ConsensusAttemptResult getConsensusAttemptResultFromAsyncTxnResult(IAccordResult<TxnResult> accordResult, int numQueries, IntPredicate isQueryReversed)
    {
        TxnResult txnResult = accordResult.awaitAndGet();
        // TODO (required): Converge on a single approach to RETRY_NEW_PROTOCOL, this works for now because reads don't support it anyways
        if (txnResult.kind() == retry_new_protocol)
            return RETRY_NEW_PROTOCOL;
        if (txnResult.kind() == range_read)
            return serialReadResult(((TxnRangeReadResult)txnResult).partitions.get());
        TxnData data = (TxnData) txnResult;

        if (data.isEmpty())
        {
            return serialReadResult(EmptyIterators.partition());
        }
        else if (data.size() == 1)
        {
            TxnDataKeyValue value = ((TxnDataKeyValue)data.values().iterator().next());
            return serialReadResult(singletonIterator(value.rowIterator(isQueryReversed.test(0))));
        }
        else
        {
            // TODO (review): 95% sure this isn't actually needed and the consumer is going consume these by DecoratedKey not iteration order, but the non-transactional path does preserve the order of the iterators
            List<PartitionIterator> partitionIterators = new ArrayList<>(numQueries);
            for (int i = 0; i < numQueries; i++)
                partitionIterators.add(null);
            for (Map.Entry<Integer, TxnDataValue> e : data.entrySet())
            {
                int queryIndex = e.getKey();
                TxnDataKeyValue value = ((TxnDataKeyValue)e.getValue());
                partitionIterators.set(queryIndex, singletonIterator(value.rowIterator(isQueryReversed.test(queryIndex))));
            }
            return serialReadResult(partitionIterators.size() == 1 ? partitionIterators.get(0) : PartitionIterators.concat(partitionIterators));
        }
    }

    private static ConsensusAttemptResult legacyReadWithPaxos(SinglePartitionReadCommand.Group group, ConsistencyLevel consistencyLevel, Dispatcher.RequestTime requestTime)
    throws InvalidRequestException, UnavailableException, ReadFailureException, ReadTimeoutException
    {
        long start = nanoTime();
        if (group.queries.size() > 1)
            throw new InvalidRequestException("SERIAL/LOCAL_SERIAL consistency may only be requested for one partition at a time");

        SinglePartitionReadCommand command = group.queries.get(0);
        TableMetadata metadata = command.metadata();
        DecoratedKey key = command.partitionKey();
        // calculate the blockFor before repair any paxos round to avoid RS being altered in between.
        int blockForRead = consistencyLevel.blockFor(Keyspace.open(metadata.keyspace).getReplicationStrategy());

        try
        {
            final ConsistencyLevel consistencyForReplayCommitsOrFetch = consistencyLevel.isDatacenterLocal()
                                                                        ? ConsistencyLevel.LOCAL_QUORUM
                                                                        : ConsistencyLevel.QUORUM;

            try
            {
                // Commit an empty update to make sure all in-progress updates that should be finished first is, _and_
                // that no other in-progress can get resurrected.
                Function<Ballot, Pair<PartitionUpdate, RowIterator>> updateProposer =
                    !Paxos.isLinearizable()
                    ? ballot -> null
                    : ballot -> Pair.create(PartitionUpdate.emptyUpdate(metadata, key), null);
                // When replaying, we commit at quorum/local quorum, as we want to be sure the following read (done at
                // quorum/local_quorum) sees any replayed updates. Our own update is however empty, and those don't even
                // get committed due to an optimiation described in doPaxos/beingRepairAndPaxos, so the commit
                // consistency is irrelevant (we use ANY just to emphasis that we don't wait on our commit).
                doPaxos(metadata,
                        key,
                        consistencyLevel,
                        consistencyForReplayCommitsOrFetch,
                        ConsistencyLevel.ANY,
                        requestTime,
                        casReadMetrics,
                        updateProposer);
            }
            catch (WriteTimeoutException e)
            {
                throw new ReadTimeoutException(consistencyLevel, 0, blockForRead, false);
            }
            catch (WriteFailureException e)
            {
                throw new ReadFailureException(consistencyLevel, e.received, e.blockFor, false, e.failureReasonByEndpoint);
            }

            return serialReadResult(fetchRows(group.queries, consistencyForReplayCommitsOrFetch, ReadCoordinator.DEFAULT, requestTime));
        }
        catch (UnavailableException e)
        {
            readMetrics.unavailables.mark();
            casReadMetrics.unavailables.mark();
            readMetricsForLevel(consistencyLevel).unavailables.mark();
            logRequestException(e, group.queries);
            throw e;
        }
        catch (ReadTimeoutException e)
        {
            readMetrics.timeouts.mark();
            casReadMetrics.timeouts.mark();
            readMetricsForLevel(consistencyLevel).timeouts.mark();
            logRequestException(e, group.queries);
            throw e;
        }
        catch (ReadAbortException e)
        {
            readMetrics.markAbort(e);
            casReadMetrics.markAbort(e);
            readMetricsForLevel(consistencyLevel).markAbort(e);
            throw e;
        }
        catch (ReadFailureException e)
        {
            readMetrics.failures.mark();
            casReadMetrics.failures.mark();
            readMetricsForLevel(consistencyLevel).failures.mark();
            throw e;
        }
        finally
        {
            // We don't base latency tracking on the startedAtNanos of the RequestTime because queries which involve
            // internal paging may be composed of multiple distinct reads, whereas RequestTime relates to the single
            // client request. This is a measure of how long this specific individual read took, not total time since
            // processing of the client began.
            long latency = nanoTime() - start;
            readMetrics.addNano(latency);
            casReadMetrics.addNano(latency);
            readMetricsForLevel(consistencyLevel).addNano(latency);
            Keyspace.open(metadata.keyspace).getColumnFamilyStore(metadata.name).metric.coordinatorReadLatency.update(latency, TimeUnit.NANOSECONDS);
        }
    }

    public static PartitionIterator dispatchReadWithRetryOnDifferentSystem(SinglePartitionReadCommand.Group group, ConsistencyLevel consistencyLevel, ReadCoordinator coordinator, Dispatcher.RequestTime requestTime)
    throws UnavailableException, ReadFailureException, ReadTimeoutException
    {
        while (true)
        {
            ClusterMetadata cm = ClusterMetadata.current();
            try
            {
                SplitReads splitReads = splitReadsIntoAccordAndNormal(cm, group, coordinator, requestTime);
                SinglePartitionReadCommand.Group accordReads = splitReads.accordReads;
                IAccordResult<TxnResult> accordResult = accordReads != null ? readWithAccordAsync(cm, accordReads, consistencyLevel, requestTime) : null;
                SinglePartitionReadCommand.Group normalReads = splitReads.normalReads;
                Tracing.trace("Split reads into Accord {} and normal {}", accordReads, normalReads);

                Throwable failure = null;
                PartitionIterator normalPartitions = null;
                try
                {
                    if (normalReads != null)
                    {
                        normalPartitions = readRegular(normalReads, consistencyLevel, coordinator, requestTime);
                        Tracing.trace("Successfully executed normal reads");
                    }
                }
                catch (RetryOnDifferentSystemException e)
                {
                    readMetrics.retryDifferentSystem.mark();
                    readMetricsForLevel(consistencyLevel).retryDifferentSystem.mark();
                    logger.debug("Retrying reads on different system because some reads were misrouted according to Accord");
                    Tracing.trace("Got {} from normal reads, will retry", e);
                    continue;
                }
                catch (CoordinatorBehindException e)
                {
                    readMetrics.retryCoordinatorBehind.mark();
                    readMetricsForLevel(consistencyLevel).retryCoordinatorBehind.mark();
                    logger.debug("Retrying reads now that coordinator has caught up to cluster metadata");
                    Tracing.trace("Got {} from normal reads, will retry", e);
                    continue;
                }
                catch (Exception e)
                {
                    failure = Throwables.merge(failure, e);
                }

                // Check if the Accord reads succeeded asynchronously
                PartitionIterator accordPartitions = null;
                try
                {
                    if (accordResult != null)
                    {
                        ConsensusAttemptResult consensusResult = getConsensusAttemptResultFromAsyncTxnResult(accordResult, accordReads.queries.size(), index -> group.queries.get(index).isReversed());
                        if (consensusResult == RETRY_NEW_PROTOCOL)
                        {
                            readMetrics.retryDifferentSystem.mark();
                            readMetricsForLevel(consistencyLevel).retryDifferentSystem.mark();
                            Tracing.trace("Accord returned retry new protocol");
                            logger.debug("Retrying reads on different system because some reads were misrouted according to Accord");
                            continue;
                        }
                        Tracing.trace("Successfully executed Accord reads");
                        accordPartitions = consensusResult.serialReadResult;
                    }
                }
                catch (Exception e)
                {
                    failure = Throwables.merge(failure, e);
                }

                if (failure != null)
                    throw unchecked(failure);

                PartitionIterator resultIterator = null;
                if (normalPartitions != null && (accordPartitions == null || !accordPartitions.hasNext()))
                    resultIterator = normalPartitions;
                else if ((normalPartitions == null || !normalPartitions.hasNext()) && accordPartitions != null)
                    resultIterator = accordPartitions;
                else
                {
                    // Merge into partition key order
                    List<PartitionIterator> partitions = new ArrayList<>(group.queries.size());
                    Iterator<RowIterator> mergeIterator = Iterators.mergeSorted(ImmutableList.of(normalPartitions, accordPartitions), Comparator.comparing(RowIterator::partitionKey));
                    while (mergeIterator.hasNext())
                    {
                        partitions.add(singletonIterator(mergeIterator.next()));
                    }
                    resultIterator = PartitionIterators.concat(partitions);}
                return maybeEnforceLimits(resultIterator, group);
            }
            catch (Exception t)
            {
                // Unexpected error so it would be helpful to have details
                Tracing.trace("{}", getStackTraceAsToString(t));
                throw t;
            }
        }
    }

    public static PartitionIterator maybeEnforceLimits(PartitionIterator iterator, SinglePartitionReadCommand.Group group)
    {
        // Note that the only difference between the command in a group must be the partition key on which
        // they applied.
        boolean enforceStrictLiveness = group.queries.get(0).metadata().enforceStrictLiveness();
        // If we have more than one command, then despite each read command honoring the limit, the total result
        // might not honor it and so we should enforce it
        if (group.queries.size() > 1)
            return group.limits().filter(iterator, group.nowInSec(), group.selectsFullPartition(), enforceStrictLiveness);
        return iterator;
    }

    @SuppressWarnings("resource")
    private static PartitionIterator readRegular(SinglePartitionReadCommand.Group group, ConsistencyLevel consistencyLevel, ReadCoordinator coordinator, Dispatcher.RequestTime requestTime)
    throws UnavailableException, ReadFailureException, ReadTimeoutException
    {
        long start = nanoTime();
        try
        {
            return fetchRows(group.queries, consistencyLevel, coordinator, requestTime);
        }
        catch (UnavailableException | ReadFailureException | ReadTimeoutException e)
        {
            markReadRegularFailure(e, consistencyLevel, group);
            throw e;
        }
        finally
        {
            recordReadRegularLatency(start, consistencyLevel, group);
        }
    }

    private static PartitionIterator finishReadRegular(long start, ConsistencyLevel consistencyLevel, SinglePartitionReadCommand.Group group, Supplier<PartitionIterator> finish)
    {
        PartitionIterator partitions;
        try
        {
            partitions = finish.get();
        }
        catch (Throwable t)
        {
            throw unchecked(failReadRegular(t, start, consistencyLevel, group));
        }
        recordReadRegularLatency(start, consistencyLevel, group);
        return partitions;
    }

    private static Throwable failReadRegular(Throwable failure, long start, ConsistencyLevel consistencyLevel, SinglePartitionReadCommand.Group group)
    {
        if (failure instanceof UnavailableException || failure instanceof ReadFailureException || failure instanceof ReadTimeoutException)
            markReadRegularFailure((RequestExecutionException) failure, consistencyLevel, group);
        recordReadRegularLatency(start, consistencyLevel, group);
        return failure;
    }

    private static void markReadRegularFailure(RequestExecutionException e, ConsistencyLevel consistencyLevel, SinglePartitionReadCommand.Group group)
    {
        if (e instanceof UnavailableException)
        {
            readMetrics.unavailables.mark();
            readMetricsForLevel(consistencyLevel).unavailables.mark();
            logRequestException(e, group.queries);
        }
        else if (e instanceof ReadTimeoutException)
        {
            readMetrics.timeouts.mark();
            readMetricsForLevel(consistencyLevel).timeouts.mark();
            logRequestException(e, group.queries);
        }
        else if (e instanceof ReadAbortException)
        {
            recordReadRegularAbort(consistencyLevel, e);
        }
        else if (e instanceof ReadFailureException)
        {
            readMetrics.failures.mark();
            readMetricsForLevel(consistencyLevel).failures.mark();
        }
    }

    private static void recordReadRegularLatency(long start, ConsistencyLevel consistencyLevel, SinglePartitionReadCommand.Group group)
    {
        // We don't base latency tracking on the startedAtNanos of the RequestTime because queries which involve
        // internal paging may be composed of multiple distinct reads, whereas RequestTime relates to the single
        // client request. This is a measure of how long this specific individual read took, not total time since
        // processing of the client began.
        long latency = nanoTime() - start;
        readMetrics.addNano(latency);
        readMetricsForLevel(consistencyLevel).addNano(latency);
        // TODO avoid giving every command the same latency number.  Can fix this in CASSADRA-5329
        for (ReadCommand command : group.queries)
            Keyspace.openAndGetStore(command.metadata()).metric.coordinatorReadLatency.update(latency, TimeUnit.NANOSECONDS);
    }

    public static void recordReadRegularAbort(ConsistencyLevel consistencyLevel, Throwable cause)
    {
        readMetrics.markAbort(cause);
        readMetricsForLevel(consistencyLevel).markAbort(cause);
    }

    public static PartitionIterator concatAndBlockOnRepair(List<PartitionIterator> iterators, List<ReadRepair<?, ?>> repairs)
    {
        PartitionIterator concatenated = PartitionIterators.concat(iterators);

        if (repairs.isEmpty())
            return concatenated;

        return new PartitionIterator()
        {
            public void close()
            {
                concatenated.close();
                repairs.forEach(ReadRepair::maybeSendAdditionalWrites);
                repairs.forEach(ReadRepair::awaitWrites);
            }

            public boolean hasNext()
            {
                return concatenated.hasNext();
            }

            public RowIterator next()
            {
                return concatenated.next();
            }
        };
    }

    /**
     * This function executes local and remote reads, and blocks for the results:
     *
     * 1. Get the replica locations, sorted by response time according to the snitch
     * 2. Send a data request to the closest replica, and digest requests to either
     *    a) all the replicas, if read repair is enabled
     *    b) the closest R-1 replicas, where R is the number required to satisfy the ConsistencyLevel
     * 3. Wait for a response from R replicas
     * 4. If the digests (if any) match the data return the data
     * 5. else carry out read repair by getting data from all the nodes.
     *
     * This should not be called directly because it bypasses statistics and error handling. It is public
     * so it can be used by Accord to fetch rows and the statistics will be tracked by Accord.
     */
    public static PartitionIterator fetchRows(List<SinglePartitionReadCommand> commands,
                                               ConsistencyLevel consistencyLevel,
                                               ReadCoordinator coordinator,
                                               Dispatcher.RequestTime requestTime)
    throws UnavailableException, ReadFailureException, ReadTimeoutException
    {
        AbstractReadExecutor[] reads = startReads(commands, consistencyLevel, coordinator, requestTime, null);

        // if we have a speculating read executor and it looks like we may not receive a response from the initial
        // set of replicas we sent messages to, speculatively send an additional messages to an un-contacted replica
        for (AbstractReadExecutor read : reads)
        {
            read.maybeTryAdditionalReplicas();
        }

        return finishReads(reads, true);
    }

    /**
     * @param responseLoop where to deliver the reads' responses (see {@link #finishingLoop}), or null for the response
     *                     stage
     */
    private static AbstractReadExecutor[] startReads(List<SinglePartitionReadCommand> commands,
                                                     ConsistencyLevel consistencyLevel,
                                                     ReadCoordinator coordinator,
                                                     Dispatcher.RequestTime requestTime,
                                                     @Nullable EventLoop responseLoop)
    {
        int cmdCount = commands.size();

        AbstractReadExecutor[] reads = new AbstractReadExecutor[cmdCount];

        ClusterMetadata metadata = ClusterMetadata.current();
        // Get the replica locations, sorted by response time according to the snitch, and create a read executor
        // for type of speculation we'll use in this read
        for (int i=0; i<cmdCount; i++)
        {
            reads[i] = AbstractReadExecutor.getReadExecutor(metadata, commands.get(i), consistencyLevel, coordinator, requestTime);
            if (responseLoop != null)
                reads[i].handler().deliverResponsesOn(responseLoop);

            if (reads[i].hasLocalRead())
                readMetrics.localRequests.mark();
            else
                readMetrics.remoteRequests.mark();
        }

        // sends a data request to the closest replica, and a digest request to the others. If we have a speculating
        // read executor, we'll only send read requests to enough replicas to satisfy the consistency level
        for (int i=0; i<cmdCount; i++)
        {
            reads[i].executeAsync();
        }
        return reads;
    }

    /**
     * @param await false if the caller has already waited for every read's responses or deadline, and has stopped
     *              its speculation
     */
    private static PartitionIterator finishReads(AbstractReadExecutor[] reads, boolean await)
    {
        collectReads(reads, await);
        return completeReads(reads);
    }

    /** The part of {@link #finishReads} that never blocks when {@code await} is false. */
    private static void collectReads(AbstractReadExecutor[] reads, boolean await)
    {
        if (!await)
        {
            for (AbstractReadExecutor read : reads)
                read.closeSpeculation();
        }

        // wait for enough responses to meet the consistency level. If there's a digest mismatch, begin the read
        // repair process by sending full data reads to all replicas we received responses from.
        boolean logBlockingRepairAttempts = instance.isLoggingReadRepairs();
        for (AbstractReadExecutor read : reads)
        {
            if (await)
                read.awaitResponses(logBlockingRepairAttempts);
            else
                read.collectResponses(logBlockingRepairAttempts);
        }
    }

    /** The rest of {@link #finishReads}; it blocks only to repair a digest mismatch. */
    private static PartitionIterator completeReads(AbstractReadExecutor[] reads)
    {
        int cmdCount = reads.length;

        // read repair - if it looks like we may not receive enough full data responses to meet CL, send
        // an additional request to any remaining replicas we haven't contacted (if there are any)
        for (int i=0; i<cmdCount; i++)
        {
            reads[i].maybeSendAdditionalDataRequests();
        }

        // read repair - block on full data responses
        for (int i=0; i<cmdCount; i++)
        {
            reads[i].awaitReadRepair();
        }

        // if we didn't do a read repair, return the contents of the data response, if we did do a read
        // repair, merge the full data reads
        List<PartitionIterator> results = new ArrayList<>(cmdCount);
        List<ReadRepair<?, ?>> repairs = new ArrayList<>(cmdCount);
        for (int i=0; i<cmdCount; i++)
        {
            results.add(reads[i].getResult());
            repairs.add(reads[i].getReadRepair());
        }

        // if we did a read repair, assemble repair mutation and block on them
        return concatAndBlockOnRepair(results, repairs);
    }

    public static class LocalReadRunnable extends DroppableRunnable implements RunnableDebuggableTask
    {
        private final ReadCommand command;
        private final ReadCallback handler;
        private final boolean trackRepairedStatus;

        public LocalReadRunnable(ReadCommand command, ReadCallback handler, Dispatcher.RequestTime requestTime)
        {
            this(command, handler, requestTime, false);
        }

        public LocalReadRunnable(ReadCommand command, ReadCallback handler, Dispatcher.RequestTime requestTime, boolean trackRepairedStatus)
        {
            super(Verb.READ_REQ, requestTime);
            this.command = command;
            this.handler = handler;
            this.trackRepairedStatus = trackRepairedStatus;
        }

        protected void runMayThrow()
        {
            boolean cancelled = false;
            try
            {
                MessageParams.reset();

                boolean readRejected = false;
                long deadline = requestTime.computeDeadline(verb.expiresAfterNanos());
                command.setMonitoringTime(requestTime.startedAtNanos(), false, deadline - requestTime.startedAtNanos(), DatabaseDescriptor.getSlowQueryTimeout(NANOSECONDS));

                ReadResponse response;
                try (ReadExecutionController controller = command.executionController(trackRepairedStatus);
                     UnfilteredPartitionIterator iterator = command.executeLocally(controller))
                {
                    response = command.createResponse(iterator, controller.getRepairedDataInfo());
                }
                catch (ReadWouldBlockException e)
                {
                    // Raised only inline on an event loop; the resources above are closed, so redo the whole read
                    // where blocking is allowed. execute, not maybeExecuteImmediately, which could run it right here.
                    inlineReadsWouldBlock.inc();
                    MessageParams.reset(); // the redo records its own
                    Stage.READ.execute(this);
                    return;
                }
                catch (RejectException e)
                {
                    if (!command.isTrackingWarnings())
                        throw e;
                    
                    response = command.createEmptyResponse();
                    readRejected = true;
                }
                catch (QueryCancelledException e)
                {
                    logger.debug("Query cancelled (timeout)", e);
                    response = null;
                    cancelled = true;
                    Preconditions.checkState(!command.isCompleted(), "Local read marked as completed despite being aborted by timeout to table %s", command.metadata());
                }

                if (command.complete())
                {
                    handler.response(response);
                }
                else
                {
                    // We track latency based on request processing time
                    MessagingService.instance().metrics.recordSelfDroppedMessage(verb, MonotonicClock.Global.preciseTime.now() - requestTime.startedAtNanos(), NANOSECONDS);
                    handler.onFailure(FBUtilities.getBroadcastAddressAndPort(), cancelled ? RequestFailure.TIMEOUT : RequestFailure.UNKNOWN);
                }

                if (!readRejected)
                    // We track latency based on request processing time
                    MessagingService.instance().latencySubscribers.add(FBUtilities.getBroadcastAddressAndPort(), MonotonicClock.Global.preciseTime.now() - requestTime.startedAtNanos(), NANOSECONDS);
            }
            catch (Throwable t)
            {
                if (t instanceof TombstoneOverwhelmingException)
                {
                    handler.onFailure(FBUtilities.getBroadcastAddressAndPort(), RequestFailure.READ_TOO_MANY_TOMBSTONES);
                    logger.error(t.getMessage());
                }
                else
                {
                    handler.onFailure(FBUtilities.getBroadcastAddressAndPort(), RequestFailure.UNKNOWN);
                    throw t;
                }
            }
        }

        @Override
        public long creationTimeNanos()
        {
            return requestTime.enqueuedAtNanos();
        }

        @Override
        public long startTimeNanos()
        {
            return requestTime.startedAtNanos();
        }

        @Override
        public String description()
        {
            return command.toCQLString();
        }
    }

    public static PartitionIterator getRangeSlice(PartitionRangeReadCommand command,
                                                  ConsistencyLevel consistencyLevel,
                                                  ReadCoordinator readCoordinator,
                                                  Dispatcher.RequestTime requestTime)
    {
        if (DatabaseDescriptor.getPartitionDenylistEnabled() && DatabaseDescriptor.getDenylistRangeReadsEnabled())
        {
            final int denylisted = partitionDenylist.getDeniedKeysInRangeCount(command.metadata().id, command.dataRange().keyRange());
            if (denylisted > 0)
            {
                denylistMetrics.incrementRangeReadsRejected();
                String tokens = command.loggableTokens();
                throw new InvalidRequestException(String.format("Attempted to read a range containing %d denylisted keys in %s/%s." +
                                                                " Range read: %s", denylisted, command.metadata().keyspace, command.metadata().name,
                                                                tokens));
            }
        }
        return RangeCommands.partitions(command, consistencyLevel, readCoordinator, requestTime);
    }

    public Map<String, List<String>> getSchemaVersions()
    {
        return describeSchemaVersions(false);
    }

    public Map<String, List<String>> getSchemaVersionsWithPort()
    {
        return describeSchemaVersions(true);
    }

    /**
     * initiate a request/response session with each live node to check whether or not everybody is using the same
     * migration id. This is useful for determining if a schema change has propagated through the cluster. Disagreement
     * is assumed if any node fails to respond.
     */
    public static Map<String, List<String>> describeSchemaVersions(boolean withPort)
    {
        final String myVersion = Schema.instance.getVersion().toString();
        final Map<InetAddressAndPort, UUID> versions = new ConcurrentHashMap<>();
        final Set<InetAddressAndPort> liveHosts = Gossiper.instance.getLiveMembers();
        final CountDownLatch latch = newCountDownLatch(liveHosts.size());

        RequestCallback<UUID> cb = message ->
        {
            // record the response from the remote node.
            versions.put(message.from(), message.payload);
            latch.decrement();
        };
        // an empty message acts as a request to the SchemaVersionVerbHandler.
        Message message = out(SCHEMA_VERSION_REQ, noPayload);
        for (InetAddressAndPort endpoint : liveHosts)
            MessagingService.instance().sendWithCallback(message, endpoint, cb);

        try
        {
            // wait for as long as possible. timeout-1s if possible.
            latch.await(DatabaseDescriptor.getRpcTimeout(NANOSECONDS), NANOSECONDS);
        }
        catch (InterruptedException e)
        {
            throw new UncheckedInterruptedException(e);
        }

        // maps versions to hosts that are on that version.
        Map<String, List<String>> results = new HashMap<String, List<String>>();
        Iterable<InetAddressAndPort> allHosts = concat(Gossiper.instance.getLiveMembers(), Gossiper.instance.getUnreachableMembers());
        for (InetAddressAndPort host : allHosts)
        {
            UUID version = versions.get(host);
            String stringVersion = version == null ? UNREACHABLE : version.toString();
            List<String> hosts = results.get(stringVersion);
            if (hosts == null)
            {
                hosts = new ArrayList<String>();
                results.put(stringVersion, hosts);
            }
            hosts.add(host.getHostAddress(withPort));
        }

        // we're done: the results map is ready to return to the client.  the rest is just debug logging:
        if (results.get(UNREACHABLE) != null)
            logger.debug("Hosts not in agreement. Didn't get a response from everybody: {}", join(results.get(UNREACHABLE), ","));
        for (Map.Entry<String, List<String>> entry : results.entrySet())
        {
            // check for version disagreement. log the hosts that don't agree.
            if (entry.getKey().equals(UNREACHABLE) || entry.getKey().equals(myVersion))
                continue;
            for (String host : entry.getValue())
                logger.debug("{} disagrees ({})", host, entry.getKey());
        }
        if (results.size() == 1)
            logger.debug("Schemas are in agreement.");

        return results;
    }

    public boolean getHintedHandoffEnabled()
    {
        return DatabaseDescriptor.hintedHandoffEnabled();
    }

    public void setHintedHandoffEnabled(boolean b)
    {
        synchronized (StorageService.instance)
        {
            if (b)
                StorageService.instance.checkServiceAllowedToStart("hinted handoff");

            DatabaseDescriptor.setHintedHandoffEnabled(b);
        }
    }

    public void enableHintsForDC(String dc)
    {
        DatabaseDescriptor.enableHintsForDC(dc);
    }

    public void disableHintsForDC(String dc)
    {
        DatabaseDescriptor.disableHintsForDC(dc);
    }

    public Set<String> getHintedHandoffDisabledDCs()
    {
        return DatabaseDescriptor.hintedHandoffDisabledDCs();
    }

    public int getMaxHintWindow()
    {
        return DatabaseDescriptor.getMaxHintWindow();
    }

    public void setMaxHintWindow(int ms)
    {
        DatabaseDescriptor.setMaxHintWindow(ms);
    }

    public int getMaxHintsSizePerHostInMiB()
    {
        return DatabaseDescriptor.getMaxHintsSizePerHostInMiB();
    }

    public void setMaxHintsSizePerHostInMiB(int value)
    {
        DatabaseDescriptor.setMaxHintsSizePerHostInMiB(value);
    }

    public static boolean shouldHint(Replica replica)
    {
        return shouldHint(replica, true);
    }

    /**
     * Determines whether a hint should be stored or not.
     * It rejects early if any of the condition is met:
     * - Hints disabled entirely or for the belonging datacetner of the replica
     * - The replica is transient or is the self node
     * - The replica is no longer part of the ring
     * - The hint window has expired
     * - The hints have reached to the size limit for the node
     * Otherwise, it permits.
     *
     * @param replica the replica for the hint
     * @param tryEnablePersistentWindow true to consider hint_window_persistent_enabled; otherwise, ignores
     * @return true to permit or false to reject hint
     */
    public static boolean shouldHint(Replica replica, boolean tryEnablePersistentWindow)
    {
        if (!DatabaseDescriptor.hintedHandoffEnabled()
            || replica.isTransient()
            || replica.isSelf())
            return false;

        Set<String> disabledDCs = DatabaseDescriptor.hintedHandoffDisabledDCs();
        if (!disabledDCs.isEmpty())
        {
            final String dc = DatabaseDescriptor.getLocator().location(replica.endpoint()).datacenter;
            if (disabledDCs.contains(dc))
            {
                Tracing.trace("Not hinting {} since its data center {} has been disabled {}", replica, dc, disabledDCs);
                return false;
            }
        }

        InetAddressAndPort endpoint = replica.endpoint();
        int maxHintWindow = DatabaseDescriptor.getMaxHintWindow();
        long endpointDowntime = Gossiper.instance.getEndpointDowntime(endpoint);
        boolean hintWindowExpired = endpointDowntime > maxHintWindow;

        UUID hostIdForEndpoint = StorageService.instance.getHostIdForEndpoint(endpoint);
        if (hostIdForEndpoint == null)
        {
            Tracing.trace("Discarding hint for endpoint not part of ring: {}", endpoint);
            return false;
        }

        // if persisting hints window, hintWindowExpired might be updated according to the timestamp of the earliest hint
        if (tryEnablePersistentWindow && !hintWindowExpired && DatabaseDescriptor.hintWindowPersistentEnabled())
        {
            long oldestHint = HintsService.instance.findOldestHintTimestamp(hostIdForEndpoint);
            hintWindowExpired = Clock.Global.currentTimeMillis() - maxHintWindow > oldestHint;
            if (hintWindowExpired)
                Tracing.trace("Not hinting {} for which there is the oldest hint stored at {}", replica, oldestHint);
        }

        if (hintWindowExpired)
        {
            HintsService.instance.metrics.incrPastWindow(endpoint);
            Tracing.trace("Not hinting {} which has been down {} ms", endpoint, endpointDowntime);
            return false;
        }

        long maxHintsSize = DatabaseDescriptor.getMaxHintsSizePerHost();
        if (maxHintsSize > 0)
        {
            long actualTotalHintsSize = HintsService.instance.getTotalHintsSize(hostIdForEndpoint);
            if (actualTotalHintsSize > maxHintsSize)
            {
                Tracing.trace("Not hinting {} which has reached to the max hints size {} bytes on disk. The actual hints size on disk: {}",
                              endpoint, maxHintsSize, actualTotalHintsSize);
                return false;
            }
        }

        return true;
    }

    /**
     * Performs the truncate operatoin, which effectively deletes all data from
     * the column family cfname
     * @param keyspace
     * @param cfname
     * @throws UnavailableException If some of the hosts in the ring are down.
     * @throws TimeoutException
     */
    public static void truncateBlocking(String keyspace, String cfname) throws UnavailableException, TimeoutException
    {
        logger.debug("Starting a blocking truncate operation on keyspace {}, CF {}", keyspace, cfname);
        if (isAnyStorageHostDown())
        {
            logger.info("Cannot perform truncate, some hosts are down");
            // Since the truncate operation is so aggressive and is typically only
            // invoked by an admin, for simplicity we require that all nodes are up
            // to perform the operation.
            int liveMembers = Gossiper.instance.getLiveMembers().size();
            throw UnavailableException.create(ConsistencyLevel.ALL, liveMembers + Gossiper.instance.getUnreachableMembers().size(), liveMembers);
        }

        Set<InetAddressAndPort> allEndpoints = StorageService.instance.getLiveRingMembers(true);

        int blockFor = allEndpoints.size();
        final TruncateResponseHandler responseHandler = new TruncateResponseHandler(blockFor);

        // Send out the truncate calls and track the responses with the callbacks.
        Tracing.trace("Enqueuing truncate messages to hosts {}", allEndpoints);
        Message<TruncateRequest> message = Message.out(TRUNCATE_REQ, new TruncateRequest(keyspace, cfname));
        for (InetAddressAndPort endpoint : allEndpoints)
            MessagingService.instance().sendWithCallback(message, endpoint, responseHandler);

        // Wait for all
        try
        {
            responseHandler.get();
        }
        catch (TimeoutException e)
        {
            Tracing.trace("Timed out");
            throw e;
        }
    }

    /**
     * Asks the gossiper if there are any nodes that are currently down.
     * @return true if the gossiper thinks all nodes are up.
     */
    private static boolean isAnyStorageHostDown()
    {
        return !Gossiper.instance.getUnreachableTokenOwners().isEmpty();
    }

    public interface WritePerformer
    {
        public void apply(IMutation mutation,
                          ReplicaPlan.ForWrite targets,
                          AbstractWriteResponseHandler<IMutation> responseHandler,
                          String localDataCenter,
                          Dispatcher.RequestTime requestTime) throws OverloadedException;
    }

    /**
     * This class captures metrics for views writes.
     */
    private static class ViewWriteMetricsWrapped extends BatchlogResponseHandler<IMutation>
    {
        public ViewWriteMetricsWrapped(AbstractWriteResponseHandler<IMutation> writeHandler, int i, BatchlogCleanup cleanup, Dispatcher.RequestTime requestTime)
        {
            super(writeHandler, i, cleanup, requestTime);
            viewWriteMetrics.viewReplicasAttempted.inc(candidateReplicaCount());
        }

        public void onResponse(Message<IMutation> msg)
        {
            super.onResponse(msg);
            viewWriteMetrics.viewReplicasSuccess.inc();
        }
    }

    /**
     * A Runnable that aborts if it doesn't start running before it times out
     */
    private static abstract class DroppableRunnable implements Runnable
    {
        final Verb verb;
        final Dispatcher.RequestTime requestTime;
        public DroppableRunnable(Verb verb, Dispatcher.RequestTime requestTime)
        {
            this.verb = verb;
            this.requestTime = requestTime;
        }

        public final void run()
        {
            long nowNanos = MonotonicClock.Global.preciseTime.now();
            long deadline = requestTime.computeDeadline(verb.expiresAfterNanos());
            if (nowNanos > deadline)
            {
                long elapsed = nowNanos - requestTime.startedAtNanos();
                MessagingService.instance().metrics.recordSelfDroppedMessage(verb, elapsed, NANOSECONDS);
                return;
            }
            try
            {
                runMayThrow();
            }
            catch (Exception e)
            {
                throw new RuntimeException(e);
            }
        }

        abstract protected void runMayThrow() throws Exception;
    }

    /**
     * Like DroppableRunnable, but if it aborts, it will rerun (on the mutation stage) after
     * marking itself as a hint in progress so that the hint backpressure mechanism can function.
     */
    private static abstract class LocalMutationRunnable implements RunnableDebuggableTask
    {
        private final Replica localReplica;
        private final Dispatcher.RequestTime requestTime;

        LocalMutationRunnable(Replica localReplica, Dispatcher.RequestTime requestTime)
        {
            this.localReplica = localReplica;
            this.requestTime = requestTime;
        }

        public final void run()
        {
            final Verb verb = verb();
            long now = MonotonicClock.Global.approxTime.now();
            long deadline = requestTime.computeDeadline(verb.expiresAfterNanos());

            if (now > deadline)
            {
                long timeTakenNanos = now - startTimeNanos();
                MessagingService.instance().metrics.recordSelfDroppedMessage(Verb.MUTATION_REQ, timeTakenNanos, NANOSECONDS);

                // Don't submit a hint if this replica is transient
                if (localReplica.isTransient())
                    return;

                HintRunnable runnable = new HintRunnable(ImmutableSet.of(localReplica.endpoint()))
                {
                    protected void runMayThrow() throws Exception
                    {
                        LocalMutationRunnable.this.runMayThrow();
                    }
                };
                submitHint(runnable);
                return;
            }

            try
            {
                runMayThrow();
            }
            catch (Exception e)
            {
                throw new RuntimeException(e);
            }
        }

        @Override
        public long creationTimeNanos()
        {
            return requestTime.enqueuedAtNanos();
        }

        @Override
        public long startTimeNanos()
        {
            return requestTime.startedAtNanos();
        }

        @Override
        abstract public String description();

        abstract protected Verb verb();
        abstract protected void runMayThrow() throws Exception;
    }

    public static void logRequestException(Exception exception, Collection<? extends ReadCommand> commands)
    {
        // Multiple different types of errors can happen, so by dedupping on the error type we can see each error
        // case rather than just exposing the first error seen; this should make sure more rare issues are exposed
        // rather than being hidden by more common errors such as timeout or unavailable
        // see CASSANDRA-17754
        String msg = exception.getClass().getSimpleName() + " \"{}\" while executing {}";
        NoSpamLogger.log(logger, NoSpamLogger.Level.INFO, FAILURE_LOGGING_INTERVAL_SECONDS, TimeUnit.SECONDS,
                         msg,
                         () -> new Object[]
                               {
                                   exception.getMessage(),
                                   commands.stream().map(ReadCommand::toCQLString).collect(Collectors.joining("; "))
                               });
    }

    /**
     * HintRunnable will decrease totalHintsInProgress and targetHints when finished.
     * It is the caller's responsibility to increment them initially.
     */
    private abstract static class HintRunnable implements Runnable
    {
        public final Set<InetAddressAndPort> targets;

        protected HintRunnable(Set<InetAddressAndPort> targets)
        {
            this.targets = targets;
        }

        public void run()
        {
            try
            {
                runMayThrow();
            }
            catch (Exception e)
            {
                throw new RuntimeException(e);
            }
            finally
            {
                StorageMetrics.totalHintsInProgress.dec(targets.size());
                for (InetAddressAndPort target : targets)
                    getHintsInProgressFor(target).decrementAndGet();
            }
        }

        abstract protected void runMayThrow() throws Exception;
    }

    public long getTotalHints()
    {
        return StorageMetrics.totalHints.getCount();
    }

    public int getMaxHintsInProgress()
    {
        return maxHintsInProgress;
    }

    public void setMaxHintsInProgress(int qs)
    {
        maxHintsInProgress = qs;
    }

    public int getHintsInProgress()
    {
        return (int) StorageMetrics.totalHintsInProgress.getCount();
    }

    public void verifyNoHintsInProgress()
    {
        if (getHintsInProgress() > 0)
            logger.warn("Some hints were not written before shutdown.  This is not supposed to happen.  You should (a) run repair, and (b) file a bug report");
    }

    private static AtomicInteger getHintsInProgressFor(InetAddressAndPort destination)
    {
        try
        {
            return hintsInProgress.load(destination);
        }
        catch (Exception e)
        {
            throw new AssertionError(e);
        }
    }

    public static void submitHintForRetryOnDifferentSystem(Mutation mutation)
    {
        submitHint(mutation, ImmutableSet.of(HintsService.RETRY_ON_DIFFERENT_SYSTEM_ADDRESS), null);
    }

    public static Future<Void> submitHint(Mutation mutation, Replica target, AbstractWriteResponseHandler<IMutation> responseHandler)
    {
        return submitHint(mutation, EndpointsForToken.of(target.range().right, target), responseHandler);
    }

    private static Future<Void> submitHint(Mutation mutation,
                                           EndpointsForToken targets,
                                           AbstractWriteResponseHandler<IMutation> responseHandler)
    {
        // hints should not be written for transient replicas because there is no point if they didn't contribute
        // to quorum, they would eventually be removed anyways after running incremental repair.
        // This logic assumes we don't always write to transient replicas to minimize incremental repair mismatches
        // so we may want to walk this back when revisiting transient replication
        Replicas.assertFull(targets);
        return submitHint(mutation, targets.endpoints(), responseHandler);
    }

    private static Future<Void> submitHint(Mutation mutation,
                                          Set<InetAddressAndPort> targets,
                                          AbstractWriteResponseHandler<IMutation> responseHandler)
    {
        HintRunnable runnable = new HintRunnable(targets)
        {
            public void runMayThrow()
            {
                Set<InetAddressAndPort> validTargets = new HashSet<>(targets.size());
                Set<UUID> hostIds = new HashSet<>(targets.size());
                for (InetAddressAndPort target : targets)
                {
                    UUID hostId = target == HintsService.RETRY_ON_DIFFERENT_SYSTEM_ADDRESS ?
                                  HintsService.RETRY_ON_DIFFERENT_SYSTEM_UUID :
                                  StorageService.instance.getHostIdForEndpoint(target);
                    if (hostId != null)
                    {
                        hostIds.add(hostId);
                        validTargets.add(target);
                    }
                    else
                        logger.debug("Discarding hint for endpoint not part of ring: {}", target);
                }

                long creationTime = currentTimeMillis();
                if (DatabaseDescriptor.isUseCreationTimeForHintTtl())
                {
                    long mutationCreationTimeNanos = responseHandler != null ? responseHandler.getRequestTime().startedAtNanos() : mutation.getApproxCreatedAtNanos();
                    creationTime -= TimeUnit.MILLISECONDS.convert(Math.max(0, approxTime.now() - mutationCreationTimeNanos), NANOSECONDS);
                }
                logger.trace("Adding hints for {} with creation time {} ms", validTargets, creationTime);
                HintsService.instance.write(hostIds, Hint.create(mutation,  creationTime));
                validTargets.forEach(HintsService.instance.metrics::incrCreatedHints);
                // Notify the handler only for CL == ANY
                if (responseHandler != null && responseHandler.replicaPlan.consistencyLevel() == ConsistencyLevel.ANY)
                    responseHandler.onResponse(null);
            }
        };

        return submitHint(runnable);
    }

    private static Future<Void> submitHint(HintRunnable runnable)
    {
        StorageMetrics.totalHintsInProgress.inc(runnable.targets.size());
        for (InetAddressAndPort target : runnable.targets)
            getHintsInProgressFor(target).incrementAndGet();
        return (Future<Void>) Stage.MUTATION.submit(runnable);
    }

    public Long getRpcTimeout() { return DatabaseDescriptor.getRpcTimeout(MILLISECONDS); }
    public void setRpcTimeout(Long timeoutInMillis) { DatabaseDescriptor.setRpcTimeout(timeoutInMillis); }

    public Long getReadRpcTimeout() { return DatabaseDescriptor.getReadRpcTimeout(MILLISECONDS); }
    public void setReadRpcTimeout(Long timeoutInMillis) { DatabaseDescriptor.setReadRpcTimeout(timeoutInMillis); }

    public Long getWriteRpcTimeout() { return DatabaseDescriptor.getWriteRpcTimeout(MILLISECONDS); }
    public void setWriteRpcTimeout(Long timeoutInMillis) { DatabaseDescriptor.setWriteRpcTimeout(timeoutInMillis); }

    public Long getCounterWriteRpcTimeout() { return DatabaseDescriptor.getCounterWriteRpcTimeout(MILLISECONDS); }
    public void setCounterWriteRpcTimeout(Long timeoutInMillis) { DatabaseDescriptor.setCounterWriteRpcTimeout(timeoutInMillis); }

    public Long getCasContentionTimeout() { return DatabaseDescriptor.getCasContentionTimeout(MILLISECONDS); }
    public void setCasContentionTimeout(Long timeoutInMillis) { DatabaseDescriptor.setCasContentionTimeout(timeoutInMillis); }

    public Long getRangeRpcTimeout() { return DatabaseDescriptor.getRangeRpcTimeout(MILLISECONDS); }
    public void setRangeRpcTimeout(Long timeoutInMillis) { DatabaseDescriptor.setRangeRpcTimeout(timeoutInMillis); }

    public Long getTruncateRpcTimeout() { return DatabaseDescriptor.getTruncateRpcTimeout(MILLISECONDS); }
    public void setTruncateRpcTimeout(Long timeoutInMillis) { DatabaseDescriptor.setTruncateRpcTimeout(timeoutInMillis); }

    public boolean getArtificialLatencyEnabled() { return ArtificialLatency.isEnabled(); }
    public void setArtificialLatencyEnabled(boolean enabled) { ArtificialLatency.setEnabled(enabled); }

    public String getArtificialLatencyVerbs() { return ArtificialLatency.getArtificialLatencyVerbs(); }
    public void setArtificialLatencyVerbs(String commaDelimitedVerbs) { ArtificialLatency.setArtificialLatencyVerbs(commaDelimitedVerbs); }

    public String getArtificialLatencies() { return ArtificialLatency.getArtificialLatencies(); }
    public void setArtificialLatencies(String latencies) { ArtificialLatency.setArtificialLatencies(latencies); }

    public boolean getAllowArtificialLatencyForAllConsistencyLevels() { return ArtificialLatency.getArtificialLatencyOnlyPermittedConsistencyLevels(); }
    public void setAllowArtificialLatencyForAllConsistencyLevels(boolean onlyPermitted) { ArtificialLatency.setArtificialLatencyOnlyPermittedConsistencyLevels(onlyPermitted); }

    public Long getNativeTransportMaxConcurrentConnections() { return DatabaseDescriptor.getNativeTransportMaxConcurrentConnections(); }
    public void setNativeTransportMaxConcurrentConnections(Long nativeTransportMaxConcurrentConnections) { DatabaseDescriptor.setNativeTransportMaxConcurrentConnections(nativeTransportMaxConcurrentConnections); }

    public Long getNativeTransportMaxConcurrentConnectionsPerIp() { return DatabaseDescriptor.getNativeTransportMaxConcurrentConnectionsPerIp(); }
    public void setNativeTransportMaxConcurrentConnectionsPerIp(Long nativeTransportMaxConcurrentConnections) { DatabaseDescriptor.setNativeTransportMaxConcurrentConnectionsPerIp(nativeTransportMaxConcurrentConnections); }

    public void reloadTriggerClasses() { TriggerExecutor.instance.reloadClasses(); }

    public long getReadRepairAttempted()
    {
        return ReadRepairMetrics.attempted.getCount();
    }

    public long getReadRepairRepairedBlocking()
    {
        return ReadRepairMetrics.repairedBlocking.getCount();
    }

    public long getReadRepairRepairedBackground()
    {
        return ReadRepairMetrics.repairedBackground.getCount();
    }

    public long getReadRepairRepairTimedOut()
    {
        return ReadRepairMetrics.timedOut.getCount();
    }

    public int getNumberOfTables()
    {
        return Schema.instance.getNumberOfTables();
    }

    public String getIdealConsistencyLevel()
    {
        return Objects.toString(DatabaseDescriptor.getIdealConsistencyLevel(), "");
    }

    public String setIdealConsistencyLevel(String cl)
    {
        ConsistencyLevel original = DatabaseDescriptor.getIdealConsistencyLevel();
        ConsistencyLevel newCL = ConsistencyLevel.valueOf(toUpperCaseLocalized(cl.trim()));
        DatabaseDescriptor.setIdealConsistencyLevel(newCL);
        return String.format("Updating ideal consistency level new value: %s old value %s", newCL, original.toString());
    }

    /** @deprecated See CASSANDRA-15066 */
    @Deprecated(since = "4.0")
    public int getOtcBacklogExpirationInterval() {
        return 0;
    }

    /** @deprecated See CASSANDRA-15066 */
    @Deprecated(since = "4.0")
    public void setOtcBacklogExpirationInterval(int intervalInMillis) { }

    @Override
    public void enableRepairedDataTrackingForRangeReads()
    {
        DatabaseDescriptor.setRepairedDataTrackingForRangeReadsEnabled(true);
    }

    @Override
    public void disableRepairedDataTrackingForRangeReads()
    {
        DatabaseDescriptor.setRepairedDataTrackingForRangeReadsEnabled(false);
    }

    @Override
    public boolean getRepairedDataTrackingEnabledForRangeReads()
    {
        return DatabaseDescriptor.getRepairedDataTrackingForRangeReadsEnabled();
    }

    @Override
    public void enableRepairedDataTrackingForPartitionReads()
    {
        DatabaseDescriptor.setRepairedDataTrackingForPartitionReadsEnabled(true);
    }

    @Override
    public void disableRepairedDataTrackingForPartitionReads()
    {
        DatabaseDescriptor.setRepairedDataTrackingForPartitionReadsEnabled(false);
    }

    @Override
    public boolean getRepairedDataTrackingEnabledForPartitionReads()
    {
        return DatabaseDescriptor.getRepairedDataTrackingForPartitionReadsEnabled();
    }

    @Override
    public void enableReportingUnconfirmedRepairedDataMismatches()
    {
        DatabaseDescriptor.reportUnconfirmedRepairedDataMismatches(true);
    }

    @Override
    public void disableReportingUnconfirmedRepairedDataMismatches()
    {
       DatabaseDescriptor.reportUnconfirmedRepairedDataMismatches(false);
    }

    @Override
    public boolean getReportingUnconfirmedRepairedDataMismatchesEnabled()
    {
        return DatabaseDescriptor.reportUnconfirmedRepairedDataMismatches();
    }

    @Override
    public boolean getSnapshotOnRepairedDataMismatchEnabled()
    {
        return DatabaseDescriptor.snapshotOnRepairedDataMismatch();
    }

    @Override
    public void enableSnapshotOnRepairedDataMismatch()
    {
        DatabaseDescriptor.setSnapshotOnRepairedDataMismatch(true);
    }

    @Override
    public void disableSnapshotOnRepairedDataMismatch()
    {
        DatabaseDescriptor.setSnapshotOnRepairedDataMismatch(false);
    }

    static class PaxosBallotAndContention
    {
        final Ballot ballot;
        final int contentions;

        PaxosBallotAndContention(Ballot ballot, int contentions)
        {
            this.ballot = ballot;
            this.contentions = contentions;
        }

        @Override
        public final int hashCode()
        {
            int hashCode = 31 + (ballot == null ? 0 : ballot.hashCode());
            return 31 * hashCode * this.contentions;
        }

        @Override
        public final boolean equals(Object o)
        {
            if(!(o instanceof PaxosBallotAndContention))
                return false;
            PaxosBallotAndContention that = (PaxosBallotAndContention)o;
            // handles nulls properly
            return Objects.equals(ballot, that.ballot) && contentions == that.contentions;
        }
    }

    public static class ConsensusAttemptResult
    {
        public static final ConsensusAttemptResult RETRY_NEW_PROTOCOL = new ConsensusAttemptResult(null, null, true);

        @Nullable
        RowIterator casResult;

        @Nonnull
        public final PartitionIterator serialReadResult;

        public final boolean shouldRetryOnNewConsensusProtocol;

        private ConsensusAttemptResult(@Nullable RowIterator casResult, @Nullable PartitionIterator serialReadResult, boolean shouldRetryOnNewConsensusProtocol)
        {
            this.casResult = casResult;
            this.serialReadResult = serialReadResult;
            this.shouldRetryOnNewConsensusProtocol = shouldRetryOnNewConsensusProtocol;
        }

        public static ConsensusAttemptResult serialReadResult(@Nonnull PartitionIterator serialReadResult)
        {
            checkNotNull(serialReadResult, "serialReadResult should not be null");
            return new ConsensusAttemptResult(null, serialReadResult, false);
        }

        public static ConsensusAttemptResult casResult(@Nullable RowIterator casResult)
        {
            return new ConsensusAttemptResult(casResult, null, false);
        }
    }

    @Override
    public boolean getSnapshotOnDuplicateRowDetectionEnabled()
    {
        return DatabaseDescriptor.snapshotOnDuplicateRowDetection();
    }

    @Override
    public void enableSnapshotOnDuplicateRowDetection()
    {
        DatabaseDescriptor.setSnapshotOnDuplicateRowDetection(true);
    }

    @Override
    public void disableSnapshotOnDuplicateRowDetection()
    {
        DatabaseDescriptor.setSnapshotOnDuplicateRowDetection(false);
    }

    @Override
    public boolean getCheckForDuplicateRowsDuringReads()
    {
        return DatabaseDescriptor.checkForDuplicateRowsDuringReads();
    }

    @Override
    public void enableCheckForDuplicateRowsDuringReads()
    {
        DatabaseDescriptor.setCheckForDuplicateRowsDuringReads(true);
    }

    @Override
    public void disableCheckForDuplicateRowsDuringReads()
    {
        DatabaseDescriptor.setCheckForDuplicateRowsDuringReads(false);
    }

    @Override
    public boolean getCheckForDuplicateRowsDuringCompaction()
    {
        return DatabaseDescriptor.checkForDuplicateRowsDuringCompaction();
    }

    @Override
    public void enableCheckForDuplicateRowsDuringCompaction()
    {
        DatabaseDescriptor.setCheckForDuplicateRowsDuringCompaction(true);
    }

    @Override
    public void disableCheckForDuplicateRowsDuringCompaction()
    {
        DatabaseDescriptor.setCheckForDuplicateRowsDuringCompaction(false);
    }

    public void initialLoadPartitionDenylist()
    {
        partitionDenylist.initialLoad();
    }

    @Override
    public void loadPartitionDenylist()
    {
        partitionDenylist.load();
    }

    @Override
    public int getPartitionDenylistLoadAttempts()
    {
        return partitionDenylist.getLoadAttempts();
    }

    @Override
    public int getPartitionDenylistLoadSuccesses()
    {
        return partitionDenylist.getLoadSuccesses();
    }

    @Override
    public void setEnablePartitionDenylist(boolean enabled)
    {
        DatabaseDescriptor.setPartitionDenylistEnabled(enabled);
    }

    @Override
    public void setEnableDenylistWrites(boolean enabled)
    {
        DatabaseDescriptor.setDenylistWritesEnabled(enabled);
    }

    @Override
    public void setEnableDenylistReads(boolean enabled)
    {
        DatabaseDescriptor.setDenylistReadsEnabled(enabled);
    }

    @Override
    public void setEnableDenylistRangeReads(boolean enabled)
    {
        DatabaseDescriptor.setDenylistRangeReadsEnabled(enabled);
    }

    @Override
    public void setDenylistMaxKeysPerTable(int value)
    {
        DatabaseDescriptor.setDenylistMaxKeysPerTable(value);
    }

    @Override
    public void setDenylistMaxKeysTotal(int value)
    {
        DatabaseDescriptor.setDenylistMaxKeysTotal(value);
    }

    /**
     * Actively denies read and write access to the provided Partition Key
     * @param keyspace Name of keyspace containing the PK you wish to deny access to
     * @param table Name of table containing the PK you wish to deny access to
     * @param partitionKeyAsString String representation of the PK you want to deny access to
     * @return true if successfully added, false if failure
     */
    @Override
    public boolean denylistKey(String keyspace, String table, String partitionKeyAsString)
    {
        if (!Schema.instance.getKeyspaces().contains(keyspace))
            return false;

        final ColumnFamilyStore cfs = ColumnFamilyStore.getIfExists(keyspace, table);
        if (cfs == null)
            return false;

        final ByteBuffer bytes = cfs.metadata.get().partitionKeyType.fromString(partitionKeyAsString);
        return partitionDenylist.addKeyToDenylist(keyspace, table, bytes);
    }

    /**
     * Attempts to remove the provided pk from the ks + table deny list
     * @param keyspace Keyspace containing the pk to remove the denylist entry for
     * @param table Table containing the pk to remove denylist entry for
     * @param partitionKeyAsString String representation of the PK you want to re-allow access to
     * @return true if found and removed, false if not
     */
    @Override
    public boolean removeDenylistKey(String keyspace, String table, String partitionKeyAsString)
    {
        if (!Schema.instance.getKeyspaces().contains(keyspace))
            return false;

        final ColumnFamilyStore cfs = ColumnFamilyStore.getIfExists(keyspace, table);
        if (cfs == null)
            return false;

        final ByteBuffer bytes = cfs.metadata.get().partitionKeyType.fromString(partitionKeyAsString);
        return partitionDenylist.removeKeyFromDenylist(keyspace, table, bytes);
    }

    /**
     * A simple check for operators to determine what the denylisted value for a pk is on a node
     */
    public boolean isKeyDenylisted(String keyspace, String table, String partitionKeyAsString)
    {
        if (!Schema.instance.getKeyspaces().contains(keyspace))
            return false;

        final ColumnFamilyStore cfs = ColumnFamilyStore.getIfExists(keyspace, table);
        if (cfs == null)
            return false;

        final ByteBuffer bytes = cfs.metadata.get().partitionKeyType.fromString(partitionKeyAsString);
        return !partitionDenylist.isKeyPermitted(keyspace, table, bytes);
    }

    @Override
    public void logBlockingReadRepairAttemptsForNSeconds(int seconds)
    {
        logBlockingReadRepairAttemptsUntilNanos = nanoTime() + TimeUnit.SECONDS.toNanos(seconds);
    }

    @Override
    public boolean isLoggingReadRepairs()
    {
        return nanoTime() <= StorageProxy.instance.logBlockingReadRepairAttemptsUntilNanos;
    }

    @Override
    public void setPaxosVariant(String variant)
    {
        checkNotNull(variant);
        Paxos.setPaxosVariant(Config.PaxosVariant.valueOf(variant));
    }

    @Override
    public String getPaxosVariant()
    {
        return Paxos.getPaxosVariant().toString();
    }

    @Override
    public boolean getUseStatementsEnabled()
    {
        return DatabaseDescriptor.getUseStatementsEnabled();
    }

    @Override
    public void setUseStatementsEnabled(boolean enabled)
    {
        DatabaseDescriptor.setUseStatementsEnabled(enabled);
    }

    public void setPaxosContentionStrategy(String spec)
    {
        ContentionStrategy.setStrategy(spec);
    }

    public String getPaxosContentionStrategy()
    {
        return ContentionStrategy.getStrategySpec();
    }

    @Override
    public void setPaxosCoordinatorLockingDisabled(boolean disabled)
    {
        PaxosState.setDisableCoordinatorLocking(disabled);
    }

    @Override
    public boolean getPaxosCoordinatorLockingDisabled()
    {
        return PaxosState.getDisableCoordinatorLocking();
    }

    @Override
    public boolean getDumpHeapOnUncaughtException()
    {
        return DatabaseDescriptor.getDumpHeapOnUncaughtException();
    }

    @Override
    public void setDumpHeapOnUncaughtException(boolean enabled)
    {
        DatabaseDescriptor.setDumpHeapOnUncaughtException(enabled);
    }

    @Override
    public boolean getSStableReadRatePersistenceEnabled()
    {
        return DatabaseDescriptor.getSStableReadRatePersistenceEnabled();
    }

    @Override
    public void setSStableReadRatePersistenceEnabled(boolean enabled)
    {
        DatabaseDescriptor.setSStableReadRatePersistenceEnabled(enabled);
    }

    @Override
    public boolean getClientRequestSizeMetricsEnabled()
    {
        return DatabaseDescriptor.getClientRequestSizeMetricsEnabled();
    }

    @Override
    public void setClientRequestSizeMetricsEnabled(boolean enabled)
    {
        DatabaseDescriptor.setClientRequestSizeMetricsEnabled(enabled);
    }
}
