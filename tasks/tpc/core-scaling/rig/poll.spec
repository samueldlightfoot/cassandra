# label	objectNamePattern	attribute   (summed over matching beans; read every second by Poll.java)
reads	org.apache.cassandra.metrics:type=ClientRequest,scope=Read,name=Latency	Count
writes	org.apache.cassandra.metrics:type=ClientRequest,scope=Write,name=Latency	Count
read_timeouts	org.apache.cassandra.metrics:type=ClientRequest,scope=Read,name=Timeouts	Count
write_timeouts	org.apache.cassandra.metrics:type=ClientRequest,scope=Write,name=Timeouts	Count
read_failures	org.apache.cassandra.metrics:type=ClientRequest,scope=Read,name=Failures	Count
write_failures	org.apache.cassandra.metrics:type=ClientRequest,scope=Write,name=Failures	Count
inline_reads	org.apache.cassandra.metrics:type=Client,name=CqlInlineReads	Count
inline_not_local	org.apache.cassandra.metrics:type=Client,name=CqlInlineReadNotLocal	Count
ingress_routed	org.apache.cassandra.metrics:type=Client,name=CqlIngressRouted	Count
ingress_fallbacks	org.apache.cassandra.metrics:type=Client,name=CqlIngressFallbacks	Count
contended_puts	org.apache.cassandra.metrics:type=TrieMemtable,name=Contended memtable puts,*	Count
uncontended_puts	org.apache.cassandra.metrics:type=TrieMemtable,name=Uncontended memtable puts,*	Count
gc_young_ms	java.lang:type=GarbageCollector,name=G1 Young Generation	CollectionTime
gc_young_n	java.lang:type=GarbageCollector,name=G1 Young Generation	CollectionCount
gc_old_ms	java.lang:type=GarbageCollector,name=G1 Old Generation	CollectionTime
ntr_active	org.apache.cassandra.metrics:type=ThreadPools,path=transport,scope=Native-Transport-Requests,name=ActiveTasks	Value
ntr_pending	org.apache.cassandra.metrics:type=ThreadPools,path=transport,scope=Native-Transport-Requests,name=PendingTasks	Value
ntr_max	org.apache.cassandra.metrics:type=ThreadPools,path=transport,scope=Native-Transport-Requests,name=MaxPoolSize	Value
read_active	org.apache.cassandra.metrics:type=ThreadPools,path=request,scope=ReadStage,name=ActiveTasks	Value
read_pending	org.apache.cassandra.metrics:type=ThreadPools,path=request,scope=ReadStage,name=PendingTasks	Value
read_max	org.apache.cassandra.metrics:type=ThreadPools,path=request,scope=ReadStage,name=MaxPoolSize	Value
mut_active	org.apache.cassandra.metrics:type=ThreadPools,path=request,scope=MutationStage,name=ActiveTasks	Value
mut_pending	org.apache.cassandra.metrics:type=ThreadPools,path=request,scope=MutationStage,name=PendingTasks	Value
mut_max	org.apache.cassandra.metrics:type=ThreadPools,path=request,scope=MutationStage,name=MaxPoolSize	Value
dropped_read	org.apache.cassandra.metrics:type=DroppedMessage,scope=READ,name=Dropped	Count
dropped_mut	org.apache.cassandra.metrics:type=DroppedMessage,scope=MUTATION,name=Dropped	Count
memtable_switch	org.apache.cassandra.metrics:type=Table,keyspace=cassandra_easy_stress,scope=keyvalue,name=MemtableSwitchCount	Count
live_sstables	org.apache.cassandra.metrics:type=Table,keyspace=cassandra_easy_stress,scope=keyvalue,name=LiveSSTableCount	Value
compactions_done	org.apache.cassandra.metrics:type=Compaction,name=TotalCompactionsCompleted	Count
shard_count	org.apache.cassandra.db:type=ShardedMemtableConfig	DefaultShardCount
misrouted_puts	org.apache.cassandra.metrics:type=TrieMemtable,name=Misrouted memtable puts,*	Count
read_p99_us	org.apache.cassandra.metrics:type=ClientRequest,scope=Read,name=Latency	99thPercentile
write_p99_us	org.apache.cassandra.metrics:type=ClientRequest,scope=Write,name=Latency	99thPercentile
table_writes	org.apache.cassandra.metrics:type=Table,keyspace=cassandra_easy_stress,scope=keyvalue,name=WriteLatency	Count
table_reads	org.apache.cassandra.metrics:type=Table,keyspace=cassandra_easy_stress,scope=keyvalue,name=ReadLatency	Count
queued_n	org.apache.cassandra.metrics:type=Client,name=Queued	Count
queued_p99_us	org.apache.cassandra.metrics:type=Client,name=Queued	99thPercentile
queued_mean_us	org.apache.cassandra.metrics:type=Client,name=Queued	Mean
