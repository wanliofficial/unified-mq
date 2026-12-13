%% @doc S5 Kafka adapter over real sockets: ApiVersions, Metadata, Produce,
%% Fetch, ListOffsets, the consumer-group protocol and offset storage.
%%
%% The suite's client is intentionally byte-level: it speaks the documented
%% Kafka subset directly. The Gate S5 evidence for a third-party client comes
%% from `test/protocol-compatibility/kafka/' (Apache `kafka-clients` 3.7.1).
-module(kafka_conn_SUITE).

-compile([export_all, nowarn_export_all]).

-include_lib("common_test/include/ct.hrl").
-include_lib("stdlib/include/assert.hrl").
-include_lib("broker_core/include/broker_message.hrl").
-include_lib("broker_router/include/broker_router.hrl").
-include_lib("broker_proto_mqtt/include/mqtt_frame.hrl").
-include("../../broker_proto_mqtt/test/mqtt_client.hrl").

-define(N, 2).
-define(REF, {kafka, 0}).

-record(c, {s :: gen_tcp:socket()}).

all() ->
    [api_versions_v3,
     api_versions_v0,
     %% Multi-version support: the advertised range must be exactly what the
     %% dispatcher implements, and the older wire shapes must not carry the
     %% newer tails (sarama pins Metadata v7 / Produce v7 / LeaveGroup v2).
     api_versions_advertises_implemented_ranges,
     metadata_v7_stops_before_authorized_operations,
     produce_v7_stops_before_record_errors,
     leave_group_v2_reply_is_throttle_and_error,
     metadata_lists_partitions,
     produce_then_fetch,
     produce_offsets_are_topic_relative,
     batch_offsets_are_contiguous,
     produce_preserves_multiple_record_batches,
     fetch_uses_the_topic_index,
     concurrent_produces_get_distinct_base_offsets,
     concurrent_produce_and_shared_queue_append_keep_offsets_distinct,
     failed_batch_does_not_append_a_prefix,
     produce_limit_failure_does_not_append_a_prefix,
     list_offsets_earliest_latest,
     gzip_produce_roundtrip,
     unsupported_compression_is_refused_with_76,
     transactional_init_producer_id_is_refused,
     transactional_produce_is_refused,
     fetch_out_of_range_is_reported,
     list_offsets_by_timestamp,
     %% K-10 protocol surface: DeleteRecords moves the logical start, which
     %% ListOffsets -2, Fetch's log_start_offset and OFFSET_OUT_OF_RANGE follow.
     delete_records_advances_the_logical_start,
     delete_records_clamps_offsets_to_the_log,
     %% K-11 increment 1: read-only admin (ListGroups/DescribeGroups/
     %% DescribeConfigs).
     list_groups_lists_tenant_groups,
     describe_groups_reports_members,
     describe_groups_unknown_group_is_group_id_not_found,
     describe_configs_reports_the_honoured_config,
     describe_configs_group_reports_offsets_retention,
     %% K-11 increment 2: write-class admin (CreateTopics/DeleteTopics/
     %% CreatePartitions/DeleteGroups/AlterConfigs).
     create_topics_registers_a_topic,
     create_topics_rejects_a_bad_replication_factor,
     create_topics_rejects_a_duplicate,
     delete_topics_is_idempotent,
     create_partitions_extends_a_registered_topic,
     create_partitions_on_unknown_topic_is_an_error,
     delete_groups_removes_a_group_and_its_offsets,
     delete_groups_refuses_a_non_empty_group,
     alter_configs_sets_a_per_topic_retention_override,
     alter_configs_rejects_an_unknown_key,
     idempotent_produce_deduplicates_a_retry,
     producer_epoch_fences_older_batches,
     empty_topic_fetch_is_empty,
     unknown_partition_is_an_error,
     %% K-07 delayed Fetch (max_wait / min_bytes)
     fetch_wakes_when_a_record_arrives,
     fetch_times_out_at_max_wait_when_min_bytes_unmet,
     fetch_min_bytes_gate_returns_immediately_when_met,
     %% K-13: isolation.level controls the stability fields of a Fetch answer.
     fetch_isolation_level_controls_stability_fields,
     fetch_read_committed_on_empty_log_reports_stable_zero,
     %% K-14: consumer lag (per-group query + node-wide gauge).
     consumer_lag_tracks_committed_vs_high_watermark,
     consumer_lag_gauge_reports_the_worst_group,
     %% K-15: incremental fetch sessions (KIP-227).
     fetch_session_incremental_delta_round_trip,
     fetch_session_errors_and_sessionless_fallback,
     fetch_session_partition_cap_falls_back_to_sessionless,
     find_coordinator_points_here,
     consumer_group_join_sync_heartbeat,
     concurrent_member_syncs_keep_response_correlations,
     stale_sync_generation_does_not_consume_pending_correlation,
     immediate_sync_success_discards_previous_generation,
     immediate_sync_error_discards_previous_generation,
     offset_commit_and_fetch,
     offset_commit_fences_stale_members,
     committed_offsets_survive_a_coordinator_restart,
     offset_commit_response_uses_the_authorization_that_allowed_the_mutation,
     leave_group_removes_member,
     %% K-12 (KIP-394): static membership over the wire.
     static_membership_rejoin_keeps_assignment_without_rebalance,
     static_membership_fences_a_parked_sync_with_73,
     correlation_id_is_echoed,
     sasl_plain_authenticates_against_the_shared_table,
     sasl_plain_with_a_wrong_password_is_refused,
     sasl_plain_with_an_unknown_mechanism_is_refused,
     repeated_sasl_same_tenant_preserves_groups_and_pending_sync,
     repeated_sasl_cross_tenant_preserves_groups_and_pending_sync,
     anonymous_sasl_cannot_replace_identity_with_pending_state,
     required_sasl_blocks_reads_before_authentication,
     a_revoked_principal_live_kafka_session_is_evicted,
     %% docs/security.md §4: the ACL gate on the produce path.
     acl_denies_a_produce_outside_the_rule,
     acl_allows_a_produce_inside_the_rule,
     connections_current_tracks_the_connection_lifecycle,
     %% S12-B (ADR-032 D7): the node-level admission gate.
     over_capacity_is_refused_in_the_api_versions_response,
     a_released_slot_is_usable_again,
     %% ADR-036: destination-wide logical B, tenant-filtered reads/state.
     interleaved_tenants_destinations_and_partitions_keep_shared_offsets,
     offset_holes_and_an_empty_visible_tail,
     mqtt_produced_records_are_visible_only_to_their_tenant,
     forged_tenant_headers_cannot_change_record_ownership,
     same_group_name_scopes_members_and_offsets_by_tenant,
     consume_acl_denial_has_no_data_count_or_metadata_side_channel,
     compound_filtering_crosses_scan_pages,
     restart_preserves_compound_filtering_and_offset_holes].

suite() -> [{timetrap, {seconds, 90}}].

init_per_suite(Config) ->
    _ = application:load(broker_storage),
    _ = application:load(broker_router),
    _ = application:load(broker_queue),
    _ = application:load(broker_subscription),
    _ = application:load(broker_event),
    _ = application:load(broker_security),
    _ = application:load(broker_retain),
    _ = application:load(broker_proto_kafka),
    Config.

end_per_suite(_Config) ->
    stop_all(),
    ok.

init_per_testcase(Case, Config) ->
    stop_all(),
    DataDir = filename:join([?config(priv_dir, Config), atom_to_list(Case), "data"]),
    ok = filelib:ensure_dir(filename:join([DataDir, "x"])),
    ok = application:set_env(broker_storage, backend, broker_storage_wal),
    ok = application:set_env(broker_storage, data_dir, DataDir),
    ok = application:set_env(broker_storage, wal, #{require_durable_fs => false}),
    ok = application:set_env(broker_queue, partitions, ?N),
    ok = application:set_env(broker_router, partitions, ?N),
    ok = application:set_env(broker_subscription, data_dir, DataDir),
    ok = application:set_env(broker_retain, data_dir, DataDir),
    ok = application:set_env(broker_event, policy, pass_through),
    %% S7: Kafka's SASL PLAIN credential resolves against the shared
    %% broker_security identity table, so the suite needs a user to
    %% authenticate as.
    ok = application:set_env(broker_security, users,
                             [{<<"alice">>, #{password => <<"pw">>, tenant_id => <<"t1">>}},
                              {<<"carol">>, #{password => <<"pw">>, tenant_id => <<"t1">>}},
                              {<<"bob">>, #{password => <<"pw">>, tenant_id => <<"t2">>}}]),
    ok = application:set_env(broker_security, acl, allow),
    %% S12-B: the admission gate's budget. Written in every case so a case that
    %% pushes it down to one cannot starve the next one.
    ok = application:set_env(broker_security, limits,
                             #{max_connections => infinity}),
    ok = application:set_env(broker_security, require_auth, []),
    ok = application:set_env(broker_proto_kafka, listeners,
                             [#{port => 0, ref => ?REF,
                                num_acceptors => 4, max_connections => 128}]),
    %% K-06: this suite runs the full app (broker_storage first), so offset
    %% commits go through the durable path. Written every case because
    %% `kafka_group_SUITE' turns it off for its standalone coordinator.
    ok = application:set_env(broker_proto_kafka, offset_persistence, true),
    %% K-11: DescribeConfigs reports `retention.ms' from this env. Pin it so the
    %% case does not inherit whatever `kafka_retention_SUITE' set earlier on the
    %% shared CT node.
    ok = application:set_env(broker_proto_kafka, retention_ms, 0),
    %% K-14: the lag reporter ticks quickly in this suite so the gauge test does
    %% not wait the production 5 s.
    ok = application:set_env(broker_proto_kafka, lag_report_interval_ms, 100),
    {ok, _} = application:ensure_all_started(broker_storage),
    ok = create_partitions(),
    {ok, _} = application:ensure_all_started(broker_proto_kafka),
    [{port, listener_port()} | Config].

end_per_testcase(_Case, _Config) ->
    stop_all(),
    %% S12-B: the admission budget is node state, not case state. A case that
    %% pushed it down to one must hand it back, or every later suite in this
    %% shared CT node inherits "capacity 1" and its second connection is refused.
    ok = application:set_env(broker_security, limits,
                             #{max_connections => infinity}),
    ok.

create_partitions() ->
    lists:foreach(
      fun(P) ->
              case broker_queue:create_partition(P) of
                  ok -> ok;
                  {error, {already_exists, P}} -> ok;
                  {error, Other} -> exit({create_partition, P, Other})
              end
      end, broker_queue:partition_ids()).

listener_port() ->
    case ranch:get_port(?REF) of
        Port when is_integer(Port) -> Port;
        Other -> exit({listener_port_unavailable, Other})
    end.

stop_all() ->
    _ = application:stop(broker_proto_mqtt),
    _ = application:stop(broker_proto_kafka),
    _ = application:stop(broker_retain),
    _ = application:stop(broker_event),
    _ = application:stop(broker_security),
    _ = application:stop(broker_subscription),
    _ = application:stop(broker_queue),
    _ = application:stop(broker_router),
    _ = application:stop(broker_storage),
    ok.

%% S12-B (ADR-032 D7): the negative control the ADR asks for. Before this, only
%% the MQTT front ends wrote `connections_current', so the gauge did not describe
%% the node. Measured as a delta against a baseline rather than an absolute
%% number: other suites on the shared CT node may hold connections of their own,
%% and an absolute assertion would make this case order-dependent.
%%%_* S12-B: the node-level admission gate (ADR-032 D7) -----------------------

%% Kafka answers every request with a correlation id, so a refusal has to be a
%% response frame -- a bare close would leave the client retrying a socket that
%% never explains itself. ApiVersions is where the gate is asked because it is the
%% first request any client sends.
over_capacity_is_refused_in_the_api_versions_response(Config) ->
    ok = application:set_env(broker_security, limits, #{max_connections => 1}),
    Holder = connect(Config),
    _ = request(Holder, 18, 0, <<>>),
    Refused = connect(Config),
    Body = iolist_to_binary(
             [kafka_codec:compact_string(<<"ct">>),
              kafka_codec:compact_string(<<"1">>),
              kafka_codec:tagged_fields(#{})]),
    Resp = request(Refused, 18, 3, Body),
    %% error_code 56 = KAFKA_STORAGE_ERROR, the nearest "this broker cannot serve
    %% you"; the text says what actually happened.
    {56, R1} = kafka_codec:get_int16(Resp),
    {Text, _R2} = kafka_codec:get_nullable_string(R1),
    ?assertEqual(<<"broker is at connection capacity">>, Text),
    %% The holder is still served.
    _ = request(Holder, 18, 0, <<>>),
    ok.

a_released_slot_is_usable_again(Config) ->
    ok = application:set_env(broker_security, limits, #{max_connections => 1}),
    Holder = connect(Config),
    _ = request(Holder, 18, 0, <<>>),
    Refused = connect(Config),
    {56, _} = kafka_codec:get_int16(
                request(Refused, 18, 0, <<>>)),
    gen_tcp:close(Holder#c.s),
    ok = wait_admission_released(),
    Again = connect(Config),
    Resp = request(Again, 18, 0, <<>>),
    {0, _} = kafka_codec:get_int16(Resp),
    ok.

wait_admission_released() ->
    wait_admission_released(200).

wait_admission_released(0) ->
    exit({admission_slot_leaked, broker_admission:snapshot()});
wait_admission_released(Budget) ->
    case maps:get(in_use, broker_admission:snapshot()) of
        0 -> ok;
        _ -> timer:sleep(20), wait_admission_released(Budget - 1)
    end.

connections_current_tracks_the_connection_lifecycle(Config) ->
    Base = current(),
    C = connect(Config),
    %% The count is written in the connection process's `init/1', which starts
    %% after ranch accepts, so wait for it rather than assuming the accept has
    %% already happened.
    wait_until_current(Base + 1),
    %% This suite has no `close/1' of its own: it closes by dropping the socket.
    _ = gen_tcp:close(C#c.s),
    wait_until_current(Base).

current() ->
    maps:get(connections_current, broker_metrics:snapshot()).

wait_until_current(Expected) ->
    wait_until_current(Expected, 5000).

wait_until_current(Expected, Left) when Left =< 0 ->
    ?assertEqual(Expected, current());
wait_until_current(Expected, Left) ->
    case current() of
        Expected -> ok;
        _ -> timer:sleep(25), wait_until_current(Expected, Left - 25)
    end.

%%%_* Cases -----------------------------------------------------------------

api_versions_v3(Config) ->
    C = connect(Config),
    Body = iolist_to_binary(
             [kafka_codec:compact_string(<<"ct">>),
              kafka_codec:compact_string(<<"1">>),
              kafka_codec:tagged_fields(#{})]),
    Resp = request(C, 18, 3, Body),
    {ok, Versions} = parse_api_versions(Resp, 3),
    ?assertEqual(8, proplists:get_value(0, Versions)),    % Produce
    ?assertEqual(11, proplists:get_value(1, Versions)),   % Fetch
    ?assertEqual(5, proplists:get_value(2, Versions)),    % ListOffsets
    ?assertEqual(8, proplists:get_value(3, Versions)),    % Metadata
    ?assertEqual(5, proplists:get_value(9, Versions)),    % OffsetFetch
    ?assertEqual(3, proplists:get_value(18, Versions)),   % ApiVersions
    ok.

api_versions_v0(Config) ->
    C = connect(Config),
    Resp = request(C, 18, 0, <<>>),
    {ok, Versions} = parse_api_versions(Resp, 0),
    ?assertEqual(8, proplists:get_value(0, Versions)),
    ?assertEqual(11, proplists:get_value(1, Versions)),
    ok.

%% A client that honours the advertised minimum must never be steered into a
%% version the dispatcher rejects. sarama at `V2_3_0_0' selects Metadata v7 /
%% Produce v7 / LeaveGroup v2 purely from these bounds, so `min' has to be the
%% lowest version actually implemented -- advertising `min = 0' promised
%% versions that answered `{unsupported_api, _}'.
api_versions_advertises_implemented_ranges(Config) ->
    C = connect(Config),
    Body = iolist_to_binary(
             [kafka_codec:compact_string(<<"ct">>),
              kafka_codec:compact_string(<<"1">>),
              kafka_codec:tagged_fields(#{})]),
    Resp = request(C, 18, 3, Body),
    {ok, Ranges} = parse_api_version_ranges(Resp, 3),
    ?assertEqual({7, 8}, proplists:get_value(0, Ranges)),    % Produce
    ?assertEqual({11, 11}, proplists:get_value(1, Ranges)),  % Fetch
    ?assertEqual({5, 5}, proplists:get_value(2, Ranges)),    % ListOffsets
    ?assertEqual({7, 8}, proplists:get_value(3, Ranges)),    % Metadata
    ?assertEqual({5, 5}, proplists:get_value(11, Ranges)),   % JoinGroup
    ?assertEqual({2, 3}, proplists:get_value(13, Ranges)),   % LeaveGroup
    ?assertEqual({0, 0}, proplists:get_value(22, Ranges)),   % InitProducerID
    ?assertEqual({2, 2}, proplists:get_value(21, Ranges)),   % DeleteRecords
    ?assertEqual({4, 4}, proplists:get_value(15, Ranges)),   % DescribeGroups
    ?assertEqual({2, 2}, proplists:get_value(16, Ranges)),   % ListGroups
    ?assertEqual({1, 1}, proplists:get_value(32, Ranges)),   % DescribeConfigs
    ?assertEqual({0, 0}, proplists:get_value(19, Ranges)),   % CreateTopics
    ?assertEqual({0, 0}, proplists:get_value(20, Ranges)),   % DeleteTopics
    ?assertEqual({0, 0}, proplists:get_value(33, Ranges)),   % AlterConfigs
    ?assertEqual({0, 0}, proplists:get_value(37, Ranges)),   % CreatePartitions
    ?assertEqual({0, 0}, proplists:get_value(42, Ranges)),   % DeleteGroups
    ?assertEqual({0, 3}, proplists:get_value(18, Ranges)),   % ApiVersions
    ok.

%% Metadata v8 ends with the cluster's authorized operations; v7 does not. An
%% extra field leaves the client with bytes it reads as the next response.
metadata_v7_stops_before_authorized_operations(Config) ->
    C = connect(Config),
    Body = iolist_to_binary(
             [kafka_codec:nullable_array(fun kafka_codec:string/1,
                                         [<<"ct.meta7">>]),
              <<1>>]),
    {ok, Meta7, <<>>} = parse_metadata_v7(request(C, 3, 7, Body)),
    ?assertEqual(2, maps:get(partition_count, Meta7)),
    %% v8 carries the tails -- per-topic authorized operations (4 bytes for the
    %% one topic) plus the cluster's (4) -- and the v7 shape must leave them
    %% behind.
    {ok, Meta8, Tail} = parse_metadata_v7(request(C, 3, 8, Body)),
    ?assertEqual(2, maps:get(partition_count, Meta8)),
    ?assertEqual(8, byte_size(Tail)),
    ok.

%% Produce v8 adds `record_errors' and `error_message' per partition; v7 ends
%% at `log_start_offset'.
produce_v7_stops_before_record_errors(Config) ->
    C = connect(Config),
    Records = [#{offset => 0, timestamp => 0, key => undefined,
                 value => <<"v7">>, headers => []}],
    Batch = iolist_to_binary(kafka_codec:encode_record_batch(0, Records)),
    Body = produce_body(<<"ct.produce7">>, 0, Batch),
    {[#{name := <<"ct.produce7">>,
        partitions := [#{partition := 0, error := 0, base_offset := 0}]}], <<>>} =
        parse_produce_v7(request(C, 0, 7, Body)),
    {_, Tail} = parse_produce_v7(request(C, 0, 8, Body)),
    ?assertEqual(6, byte_size(Tail)),       % empty record_errors (4) + null message (2)
    ok.

%% LeaveGroup v2's reply is `throttle_time + error_code'; v3 adds one result
%% record per member. Sharing the v3 encoder here shifts every later field.
leave_group_v2_reply_is_throttle_and_error(Config) ->
    C = connect(Config),
    Group = <<"ct-leave-v2">>,
    #{error := 79, member_id := MemberId} = join_group(C, Group, <<>>, []),
    #{error := 0, generation := 1} = join_group(C, Group, MemberId, []),
    Body = iolist_to_binary([kafka_codec:string(Group),
                             kafka_codec:string(MemberId)]),
    ?assertEqual(<<0:32/signed, 0:16/signed>>, request(C, 13, 2, Body)),
    ?assertEqual(25, heartbeat(C, Group, 1, MemberId)),   % UNKNOWN_MEMBER_ID
    ok.

metadata_lists_partitions(Config) ->
    C = connect(Config),
    Body = iolist_to_binary(
             [kafka_codec:nullable_array(fun kafka_codec:string/1,
                                         [<<"ct.meta">>]),
              <<1>>]),                                   % allow auto topic creation
    Resp = request(C, 3, 8, Body),
    {ok, Meta} = parse_metadata(Resp),
    ?assertEqual(2, maps:get(partition_count, Meta)),
    ?assertEqual(<<"127.0.0.1">>, maps:get(host, Meta)),
    ?assertEqual(?config(port, Config), maps:get(port, Meta)),
    ok.

produce_then_fetch(Config) ->
    C = connect(Config),
    {0, 0} = produce_one(C, <<"ct.pubsub">>, 0, <<"k">>, <<"hello-ct">>),
    {High, Records} = fetch(C, <<"ct.pubsub">>, 0, 0),
    ?assertEqual(1, High),
    ?assertMatch([#{offset := 0, value := <<"hello-ct">>}], Records),
    ok.

produce_offsets_are_topic_relative(Config) ->
    C = connect(Config),
    {0, 0} = produce_one(C, <<"ct.offsets">>, 0, undefined, <<"a">>),
    {0, 1} = produce_one(C, <<"ct.offsets">>, 0, undefined, <<"b">>),
    {0, 0} = produce_one(C, <<"ct.other">>, 0, undefined, <<"x">>),
    {2, Two} = fetch(C, <<"ct.offsets">>, 0, 0),
    ?assertEqual([0, 1], [maps:get(offset, R) || R <- Two]),
    {1, One} = fetch(C, <<"ct.other">>, 0, 0),
    ?assertEqual([0], [maps:get(offset, R) || R <- One]),
    ok.

batch_offsets_are_contiguous(Config) ->
    C = connect(Config),
    Records = [#{offset => N, timestamp => 1000 + N, key => undefined,
                 value => <<"v", (integer_to_binary(N))/binary>>,
                 headers => []} || N <- [0, 1, 2]],
    Batch = iolist_to_binary(kafka_codec:encode_record_batch(0, Records)),
    {0, 0} = produce_batch(C, <<"ct.batch">>, 0, Batch),
    {3, Got} = fetch(C, <<"ct.batch">>, 0, 0),
    ?assertEqual([0, 1, 2], [maps:get(offset, R) || R <- Got]),
    ?assertEqual([<<"v0">>, <<"v1">>, <<"v2">>],
                 [maps:get(value, R) || R <- Got]),
    ok.

%% K-08: Fetch must be served by the logical-offset index, not by scanning the
%% partition from physical 0. The index's own counters prove it: after the
%% produce path has warmed it, a Fetch increments `lookups' but scans no more
%% records; a Fetch that fell back to `topic_entries' would leave `lookups'
%% unchanged (that case is what the red run of this test pins).
fetch_uses_the_topic_index(Config) ->
    C = connect(Config),
    Topic = <<"ct.indexed-fetch">>,
    N = 40,
    [begin
         {0, K} = produce_one(C, Topic, 0, undefined,
                              <<"v", (integer_to_binary(K))/binary>>),
         K
     end || K <- lists:seq(0, N - 1)],
    Destination = <<"kafka/", Topic/binary>>,
    %% Warm the index for the destination the Fetch will read.
    {ok, N} = kafka_topic_index:count(0, Destination),
    #{lookups := L0, scanned := S0} = kafka_topic_index:stats(),
    {N, Records} = fetch(C, Topic, 0, 0),
    ?assertEqual(N, length(Records)),
    ?assertEqual(0, maps:get(offset, hd(Records))),
    ?assertEqual(N - 1, maps:get(offset, lists:last(Records))),
    #{lookups := L1, scanned := S1} = kafka_topic_index:stats(),
    ?assert(L1 > L0),
    ?assertEqual(S0, S1),
    ok.

produce_preserves_multiple_record_batches(Config) ->
    C = connect(Config),
    First = [#{offset => 0, timestamp => 1000, key => undefined,
               value => <<"first">>, headers => []}],
    Second = [#{offset => 1, timestamp => 1001, key => undefined,
                value => <<"second">>, headers => []}],
    Records = iolist_to_binary([kafka_codec:encode_record_batch(0, First),
                                kafka_codec:encode_record_batch(1, Second)]),
    {0, 0} = produce_batch(C, <<"ct.multi-batch">>, 0, Records),
    {2, Got} = fetch(C, <<"ct.multi-batch">>, 0, 0),
    ?assertEqual([0, 1], [maps:get(offset, R) || R <- Got]),
    ?assertEqual([<<"first">>, <<"second">>],
                 [maps:get(value, R) || R <- Got]),
    ok.

concurrent_produces_get_distinct_base_offsets(Config) ->
    C1 = connect(Config),
    C2 = connect(Config),
    Topic = <<"ct.concurrent-produce">>,
    First = iolist_to_binary(kafka_codec:encode_record_batch(
                              0, records(0, [<<"a0">>, <<"a1">>]))),
    Second = iolist_to_binary(kafka_codec:encode_record_batch(
                               0, records(0, [<<"b0">>, <<"b1">>]))),
    Writer = writer_pid(0),
    ok = sys:suspend(Writer),
    A = async(fun() -> produce_batch(C1, Topic, 0, First) end),
    B = async(fun() -> produce_batch(C2, Topic, 0, Second) end),
    timer:sleep(100),
    ok = sys:resume(Writer),
    Results = lists:sort([async_result(A), async_result(B)]),
    ?assertEqual([{0, 0}, {0, 2}], Results),
    {4, Got} = fetch(C1, Topic, 0, 0),
    ?assertEqual([0, 1, 2, 3], [maps:get(offset, R) || R <- Got]),
    ?assertEqual([<<"a0">>, <<"a1">>, <<"b0">>, <<"b1">>],
                 lists:sort([maps:get(value, R) || R <- Got])),
    ok.

concurrent_produce_and_shared_queue_append_keep_offsets_distinct(Config) ->
    C = connect(Config),
    Topic = <<"ct.shared-queue-produce">>,
    Batch = iolist_to_binary(kafka_codec:encode_record_batch(
                              0, records(0, [<<"kafka">>]))),
    Msg = #broker_message{message_id = <<"shared">>,
                          tenant_id = broker_security:default_tenant(),
                          destination = <<"kafka/", Topic/binary>>,
                          partition_id = 0,
                          payload = <<"shared">>,
                          payload_encoding = raw,
                          headers = #{},
                          proto_meta = #{},
                          persistence = durable,
                          reliability = fsync,
                          created_at = 1,
                          expires_at = undefined,
                          event = undefined},
    Writer = writer_pid(0),
    ok = sys:suspend(Writer),
    A = async(fun() -> produce_batch(C, Topic, 0, Batch) end),
    B = async(fun() -> broker_queue:append(0, Msg, fsync) end),
    timer:sleep(100),
    ok = sys:resume(Writer),
    {0, KafkaBase} = async_result(A),
    {ok, _Physical} = async_result(B),
    ?assert(lists:member(KafkaBase, [0, 1])),
    {2, Got} = fetch(C, Topic, 0, 0),
    ?assertEqual([0, 1], [maps:get(offset, R) || R <- Got]),
    ?assertEqual([<<"kafka">>, <<"shared">>],
                 lists:sort([maps:get(value, R) || R <- Got])),
    ok.

failed_batch_does_not_append_a_prefix(Config) ->
    ok = application:set_env(broker_event, policy, validate_if_present),
    C = connect(Config),
    Topic = <<"ct.failed-policy-batch">>,
    Records = [#{offset => 0, timestamp => 1000, key => undefined,
                 value => <<"accepted-prefix">>, headers => []},
               #{offset => 1, timestamp => 1001, key => undefined,
                 value => <<"invalid-event">>,
                 headers => [{<<"ce-specversion">>, <<"9.0">>}]}],
    {87, _} = produce_batch(C, Topic, 0,
                           iolist_to_binary(kafka_codec:encode_record_batch(
                                             0, records(0, Records)))),
    {0, []} = fetch(C, Topic, 0, 0),
    {0, 0} = produce_one(C, Topic, 0, undefined, <<"after-failure">>),
    ok.

produce_limit_failure_does_not_append_a_prefix(Config) ->
    ok = application:set_env(broker_security, limits,
                             #{max_message_bytes => 4, max_connections => infinity}),
    C = connect(Config),
    Topic = <<"ct.failed-limit-batch">>,
    Records = [#{offset => 0, timestamp => 1000, key => undefined,
                 value => <<"ok">>, headers => []},
               #{offset => 1, timestamp => 1001, key => undefined,
                 value => <<"too-large">>, headers => []}],
    {2, _} = produce_batch(C, Topic, 0,
                          iolist_to_binary(kafka_codec:encode_record_batch(
                                            0, records(0, Records)))),
    {0, []} = fetch(C, Topic, 0, 0),
    {0, 0} = produce_one(C, Topic, 0, undefined, <<"next">>),
    ok.

list_offsets_earliest_latest(Config) ->
    C = connect(Config),
    [begin
         {0, K} = produce_one(C, <<"ct.list">>, 0, undefined, <<"x">>),
         _ = K
     end || _ <- [1, 2, 3]],
    {Earliest, Latest} = list_offsets(C, <<"ct.list">>, 0),
    ?assertEqual(0, Earliest),
    ?assertEqual(3, Latest),
    ok.

%% K-01: a gzip-compressed Produce batch is decoded and stored, and Fetch
%% returns the records (uncompressed on the wire, since the adapter re-encodes).
%% kafka-clients with `compression.type=gzip' sends exactly this shape; before
%% the fix the produce was refused as CORRUPT_MESSAGE.
gzip_produce_roundtrip(Config) ->
    C = connect(Config),
    Value = binary:copy(<<"gzip-payload-">>, 64),
    Records = [#{offset => 0, timestamp => 4242, key => <<"k">>,
                 value => Value, headers => []}],
    Batch = iolist_to_binary(kafka_codec:encode_record_batch(0, Records, gzip)),
    ?assertEqual({0, 0}, produce_batch(C, <<"ct.gzip">>, 0, Batch)),
    {1, [Fetched]} = fetch(C, <<"ct.gzip">>, 0, 0),
    ?assertEqual(<<"k">>, maps:get(key, Fetched)),
    ?assertEqual(Value, maps:get(value, Fetched)),
    ?assertEqual(4242, maps:get(timestamp, Fetched)),
    ok.

%% K-01: a compression type the adapter does not implement must be refused
%% with UNSUPPORTED_COMPRESSION_TYPE (76), not CORRUPT_MESSAGE (2): the bytes
%% are well-formed, only the codec is missing. The batch below is a valid
%% uncompressed one with its compression bits flipped and the CRC recomputed,
%% so only the compression check can reject it.
unsupported_compression_is_refused_with_76(Config) ->
    C = connect(Config),
    Records = [#{offset => 0, timestamp => 1, key => undefined,
                 value => <<"snappy">>, headers => []}],
    Plain = iolist_to_binary(kafka_codec:encode_record_batch(0, Records)),
    ?assertEqual({76, -1},
                 produce_batch(C, <<"ct.snappy">>, 0,
                               retag_compression(Plain, 2))),
    %% Nothing was appended: a valid batch on the same topic starts at 0.
    ?assertEqual({0, 0},
                 produce_one(C, <<"ct.snappy">>, 0, undefined, <<"ok">>)),
    ok.

%% K-02: a transactional producer must be told the truth. `transactional_id'
%% is only meaningful with AddPartitionsToTxn/EndTxn/read_committed, none of
%% which exist here, so InitProducerId refuses it with INVALID_TXN_STATE (48).
%% An idempotent producer (null transactional id) still gets a producer id.
transactional_init_producer_id_is_refused(Config) ->
    C = connect(Config),
    {0, ProducerId} = init_producer_id(C, undefined),
    ?assert(ProducerId >= 0),
    ?assertEqual({48, -1}, init_producer_id(C, <<"ct-txn">>)),
    ok.

%% K-02: Produce carrying a transactional id is refused per partition with 48
%% and appends nothing; the same records without the transactional id succeed.
transactional_produce_is_refused(Config) ->
    C = connect(Config),
    Batch = iolist_to_binary(
              kafka_codec:encode_record_batch(
                0, records(0, [<<"txn-value">>]))),
    ?assertEqual({48, -1},
                 produce_batch_txn(C, <<"ct.txn">>, 0, <<"ct-txn">>, Batch)),
    %% No prefix was written.
    ?assertEqual({0, 0}, produce_batch(C, <<"ct.txn">>, 0, Batch)),
    {1, [Record]} = fetch(C, <<"ct.txn">>, 0, 0),
    ?assertEqual(<<"txn-value">>, maps:get(value, Record)),
    ok.

%% K-03: an offset past the log end is OFFSET_OUT_OF_RANGE (1) so the client
%% can apply auto.offset.reset; only offset == log end is a legal empty batch.
%% Before this both cases returned error 0, leaving a consumer that had seeked
%% past the end spinning forever.
fetch_out_of_range_is_reported(Config) ->
    C = connect(Config),
    ?assertEqual({0, 0}, produce_one(C, <<"ct.range">>, 0, undefined, <<"one">>)),
    ?assertMatch({0, 1, [#{offset := 0, value := <<"one">>}]},
                 fetch_raw(C, <<"ct.range">>, 0, 0)),
    ?assertEqual({0, 1, []}, fetch_raw(C, <<"ct.range">>, 0, 1)),
    ?assertEqual({1, -1, []}, fetch_raw(C, <<"ct.range">>, 0, 2)),
    ?assertEqual({1, -1, []}, fetch_raw(C, <<"ct.range">>, 0, -1)),
    ok.

%% K-04: ListOffsets must implement the real timestamp semantics.
%%   -3 -> offset of the record with the highest timestamp
%%   >= 0 -> first record whose timestamp is at or after the value, else -1
%% Before this every timestamp other than -2 returned the log end.
list_offsets_by_timestamp(Config) ->
    C = connect(Config),
    Topic = <<"ct.time">>,
    ?assertEqual({0, 0}, produce_one_at(C, Topic, 0, 1000, <<"t1000">>)),
    ?assertEqual({0, 1}, produce_one_at(C, Topic, 0, 2000, <<"t2000">>)),
    ?assertEqual({0, 2}, produce_one_at(C, Topic, 0, 3000, <<"t3000">>)),
    %% An out-of-order append: the newest offset is not the newest timestamp.
    ?assertEqual({0, 3}, produce_one_at(C, Topic, 0, 1500, <<"t1500">>)),
    %% -2/-1 keep their meaning: earliest 0, latest = log end.
    ?assertEqual({0, 4}, list_offsets(C, Topic, 0)),
    %% -3 is the highest timestamp (B=2), not the log end (B=4).
    ?assertEqual(2, list_offset_at(C, Topic, 0, -3)),
    %% First record at or after the timestamp, scanning in offset order.
    ?assertEqual(1, list_offset_at(C, Topic, 0, 2000)),
    ?assertEqual(1, list_offset_at(C, Topic, 0, 1600)),
    ?assertEqual(2, list_offset_at(C, Topic, 0, 2500)),
    ?assertEqual(2, list_offset_at(C, Topic, 0, 3000)),
    ?assertEqual(-1, list_offset_at(C, Topic, 0, 3001)),
    ok.

%% K-10: DeleteRecords is logical (design D4). It advances one destination's
%% low watermark without unlinking anything, so ListOffsets -2 and the Fetch
%% `log_start_offset' follow it, and a Fetch below it answers
%% OFFSET_OUT_OF_RANGE (1) -- the signal a consumer resets on.
delete_records_advances_the_logical_start(Config) ->
    C = connect(Config),
    Topic = <<"ct.delete.logical">>,
    [?assertMatch({0, _}, produce_one(C, Topic, 0, undefined, <<"x">>))
     || _ <- [1, 2, 3, 4]],
    ?assertEqual({0, 4}, list_offsets(C, Topic, 0)),
    ?assertEqual({0, 2}, delete_records(C, Topic, 0, 2)),
    %% Only the earliest moves; the log end is untouched.
    ?assertEqual({2, 4}, list_offsets(C, Topic, 0)),
    %% Below the start: error 1, and the response carries the valid start so a
    %% client can reset without another round trip.
    ?assertEqual({1, -1, 2, []}, fetch_reply(C, Topic, 0, 1)),
    %% At the start: a normal batch of the two survivors, offsets unchanged.
    {0, 4, 2, Records} = fetch_reply(C, Topic, 0, 2),
    ?assertEqual([2, 3], [O || #{offset := O} <- Records]),
    ok.

%% `offset = -1' means "everything"; a value past the log end is clamped to it,
%% and a later lower request is a no-op (the floor is monotone). Appends after
%% the floor keep the offsets they were given: deleting never renumbers.
delete_records_clamps_offsets_to_the_log(Config) ->
    C = connect(Config),
    Topic = <<"ct.delete.clamp">>,
    [?assertMatch({0, _}, produce_one(C, Topic, 0, undefined, <<"x">>))
     || _ <- [1, 2]],
    ?assertEqual({0, 2}, delete_records(C, Topic, 0, -1)),   % -1 = high watermark
    ?assertEqual({0, 2}, delete_records(C, Topic, 0, 99)),   % past the end = end
    ?assertEqual({0, 2}, delete_records(C, Topic, 0, 0)),    % below start = start
    ?assertEqual({2, 2}, list_offsets(C, Topic, 0)),
    ?assertEqual({0, 2}, produce_one(C, Topic, 0, undefined, <<"y">>)),
    ?assertEqual({2, 3}, list_offsets(C, Topic, 0)),
    ?assertEqual({1, -1, 2, []}, fetch_reply(C, Topic, 0, 0)),
    {0, 3, 2, [Record]} = fetch_reply(C, Topic, 0, 2),
    ?assertEqual(<<"y">>, maps:get(value, Record)),
    ok.

%% K-11 increment 1: ListGroups only sees this tenant's groups, and an empty
%% answer is `{0, []}' rather than an error -- the case a fresh node hits. A
%% group with committed offsets but no live members stays visible (Empty):
%% that is what a client that stopped consuming looks like, and it is why the
%% offset log, not just the in-memory member map, is consulted.
list_groups_lists_tenant_groups(Config) ->
    C = connect(Config),
    ?assertEqual({0, []}, list_groups(C)),
    Group = <<"ct-admin-list">>,
    Topic = <<"ct-admin-list-topic">>,
    #{error := 79, member_id := NewId} = join_group(C, Group, <<>>, []),
    #{error := 0, generation := Gen, member_id := MemberId} =
        join_group(C, Group, NewId, []),
    {0, _} = commit_offsets(C, Group, Gen, MemberId, [{Topic, [{0, 5, <<>>}]}]),
    ?assertEqual({0, [{Group, <<"consumer">>}]}, list_groups(C)),
    %% Last member gone: the members map drops the group, the committed offset
    %% keeps it listed, with state Empty.
    _ = leave_group(C, Group, [MemberId]),
    ?assertEqual({0, [{Group, <<"consumer">>}]}, list_groups(C)),
    [Described] = describe_groups(C, [Group]),
    ?assertMatch(#{error := 0, group_id := Group, state := <<"Empty">>,
                   members := []}, Described),
    ok.

%% K-11: DescribeGroups reports the member list with the client identity the
%% connection carried (client_id from the request header, client_host from the
%% socket), and the metadata/assignment bytes the members exchanged -- not a
%% synthesis of them.
describe_groups_reports_members(Config) ->
    C = connect(Config),
    Group = <<"ct-admin-describe">>,
    Metadata = <<"member-metadata-bytes">>,
    Protocols = [{<<"range">>, Metadata}],
    #{error := 79, member_id := NewId} = join_group(C, Group, <<>>, Protocols),
    #{error := 0, member_id := MemberId} = join_group(C, Group, NewId, Protocols),
    [Described] = describe_groups(C, [Group]),
    ?assertMatch(#{error := 0, group_id := Group, state := <<"Stable">>,
                   protocol_type := <<"consumer">>, protocol := <<"range">>},
                 Described),
    [Member] = maps:get(members, Described),
    ?assertEqual(MemberId, maps:get(member_id, Member)),
    ?assertEqual(<<"ct">>, maps:get(client_id, Member)),
    ?assert(byte_size(maps:get(client_host, Member)) > 0),
    ?assertEqual(Metadata, maps:get(metadata, Member)),
    %% No SyncGroup has run, so there is no assignment yet. Empty is the honest
    %% answer; inventing one would be worse than useless.
    ?assertEqual(<<>>, maps:get(assignment, Member)),
    ok.

%% Unknown group is GROUP_ID_NOT_FOUND (69), per group, so one bad name does not
%% spoil the answer for the others.
describe_groups_unknown_group_is_group_id_not_found(Config) ->
    C = connect(Config),
    Group = <<"ct-admin-known">>,
    #{error := 79, member_id := NewId} = join_group(C, Group, <<>>, []),
    #{error := 0} = join_group(C, Group, NewId, []),
    [Known, Unknown] = describe_groups(C, [Group, <<"ct-admin-missing">>]),
    ?assertEqual(0, maps:get(error, Known)),
    ?assertMatch(#{error := 69, group_id := <<"ct-admin-missing">>,
                   state := <<>>, members := []}, Unknown),
    ok.

%% K-11: DescribeConfigs reports what this adapter actually honours. Nothing is
%% dynamic, so every value is static broker config (source 4) and a keys filter
%% narrows the answer; a resource type this broker does not model answers
%% INVALID_REQUEST with no configs.
describe_configs_reports_the_honoured_config(Config) ->
    C = connect(Config),
    Topic = <<"ct-admin-config">>,
    [#{error := 0, resource_type := 2, resource_name := Topic,
       configs := Configs}] = describe_configs(C, [{2, Topic, undefined}]),
    ?assertEqual(<<"delete">>, config_value(<<"cleanup.policy">>, Configs)),
    ?assertEqual(<<"0">>, config_value(<<"retention.ms">>, Configs)),
    ?assertEqual(<<"1">>, config_value(<<"min.insync.replicas">>, Configs)),
    %% Every entry carries the static-broker source and is not sensitive.
    ?assert(lists:all(fun({_N, _V, false, 4, false}) -> true; (_) -> false end,
                      Configs)),
    %% A filter returns only the named keys; an unknown key is simply absent.
    [#{configs := Filtered}] =
        describe_configs(C, [{2, Topic, [<<"retention.ms">>, <<"nope">>]}]),
    ?assertEqual([<<"retention.ms">>], [N || {N, _, _, _, _} <- Filtered]),
    %% Broker (4) configs are not modelled: INVALID_REQUEST, empty list.
    [#{error := 42, configs := []}] = describe_configs(C, [{4, <<"1">>, undefined}]),
    ok.

%% Group config describe (resource type 32) uses the group-scoped admin rule,
%% which is a different destination namespace than a topic's `kafka/<name>'
%% pattern.
describe_configs_group_reports_offsets_retention(Config) ->
    C = connect(Config),
    [#{error := 0, resource_type := 32, resource_name := <<"ct-admin-group">>,
       configs := Configs}] =
        describe_configs(C, [{32, <<"ct-admin-group">>, undefined}]),
    ?assertEqual(<<"-1">>, config_value(<<"offsets.retention.minutes">>, Configs)),
    ok.

%% K-05: an idempotent producer's retry must not duplicate. The batch header
%% carries producer_id/epoch/base_sequence; the receiver remembers the sequence
%% range per {ProducerId, Topic, Partition} (Kafka's key, plus the topic because
%% a broker partition here holds every topic). A retried range is answered with
%% the offset the records already have, a gap is OUT_OF_ORDER_SEQUENCE_NUMBER
%% (45) and appends nothing, and a batch without producer state (the default
%% `-1' header) is never deduplicated.
idempotent_produce_deduplicates_a_retry(Config) ->
    C = connect(Config),
    Topic = <<"ct.idem">>,
    Batch = idempotent_batch(7, 0, 0, [<<"a">>, <<"b">>]),
    ?assertEqual({0, 0}, produce_batch(C, Topic, 0, Batch)),
    %% The same producer re-sends the same sequence range: a retry.
    ?assertEqual({0, 0}, produce_batch(C, Topic, 0, Batch)),
    ?assertMatch({2, [#{offset := 0, value := <<"a">>},
                      #{offset := 1, value := <<"b">>}]},
                 fetch(C, Topic, 0, 0)),
    %% A gap in the sequence is refused and appends nothing.
    ?assertEqual({45, -1},
                 produce_batch(C, Topic, 0,
                               idempotent_batch(7, 0, 5, [<<"gap">>]))),
    ?assertEqual(2, element(1, fetch(C, Topic, 0, 0))),
    %% The next sequence continues where the log ends.
    ?assertEqual({0, 2},
                 produce_batch(C, Topic, 0, idempotent_batch(7, 0, 2, [<<"c">>]))),
    %% No producer state: the client opted out of idempotence, so two
    %% identical batches are two records (the pre-existing behaviour).
    Plain = iolist_to_binary(kafka_codec:encode_record_batch(0, records(0, [<<"p">>]))),
    ?assertEqual({0, 3}, produce_batch(C, Topic, 0, Plain)),
    ?assertEqual({0, 4}, produce_batch(C, Topic, 0, Plain)),
    ?assertEqual(5, element(1, fetch(C, Topic, 0, 0))),
    ok.

%% K-05: a producer epoch the broker has already moved past is fenced with
%% INVALID_PRODUCER_EPOCH (47); a higher epoch starts the sequence over at 0.
%% Without this a restarted producer that reused a sequence number would be
%% mistaken for a retry and silently dropped.
producer_epoch_fences_older_batches(Config) ->
    C = connect(Config),
    Topic = <<"ct.epoch">>,
    ?assertEqual({0, 0},
                 produce_batch(C, Topic, 0, idempotent_batch(11, 2, 0, [<<"e2">>]))),
    ?assertEqual({47, -1},
                 produce_batch(C, Topic, 0, idempotent_batch(11, 1, 1, [<<"stale">>]))),
    ?assertEqual({0, 1},
                 produce_batch(C, Topic, 0, idempotent_batch(11, 3, 0, [<<"e3">>]))),
    ?assertMatch({2, [#{value := <<"e2">>}, #{value := <<"e3">>}]},
                 fetch(C, Topic, 0, 0)),
    ok.

empty_topic_fetch_is_empty(Config) ->
    C = connect(Config),
    {High, Records} = fetch(C, <<"ct.empty">>, 0, 0),
    ?assertEqual(0, High),
    ?assertEqual([], Records),
    ok.

%% K-07: a Fetch that cannot meet `min_bytes' on an empty log parks. A
%% publish from another connection wakes it well before `max_wait', and the
%% reply carries the freshly produced record. With no parking (the pre-K-07
%% adapter) the empty Fetch would have returned immediately with no record.
fetch_wakes_when_a_record_arrives(Config) ->
    C = connect(Config),
    Topic = <<"ct.wake">>,
    Other = connect(Config),
    Start = erlang:monotonic_time(millisecond),
    %% Send the Fetch but read nothing yet; on an empty log it must park.
    _Corr = send_request(C, 1, 11, fetch_body_opts(Topic, 0, 0, 30000, 1)),
    %% Give the server time to park and register its wake-up subscription.
    timer:sleep(150),
    {0, _} = produce_one(Other, Topic, 0, undefined, <<"late">>),
    {High, Records} = read_fetch(C),
    Elapsed = erlang:monotonic_time(millisecond) - Start,
    ?assertEqual(1, High),
    ?assertMatch([#{offset := 0, value := <<"late">>}], Records),
    %% Woken by the record, not by the 30s deadline.
    ?assert(Elapsed < 5000),
    ok.

%% K-07: `min_bytes' that can never be met turns the Fetch into a wait until
%% `max_wait', after which it answers empty -- exactly Kafka's contract.
fetch_times_out_at_max_wait_when_min_bytes_unmet(Config) ->
    C = connect(Config),
    Topic = <<"ct.timeout">>,
    Start = erlang:monotonic_time(millisecond),
    %% Empty log + `min_bytes' that never arrives: the Fetch waits out the
    %% full `max_wait' and then answers empty, exactly as Kafka does.
    {High, Records} = fetch(C, Topic, 0, 0, 200, 1048576),
    Elapsed = erlang:monotonic_time(millisecond) - Start,
    ?assertEqual(0, High),
    ?assertMatch([], Records),
    %% It waited for the deadline rather than returning immediately.
    ?assert(Elapsed >= 150),
    ok.

%% K-07: when the bytes already in the log satisfy `min_bytes', the Fetch
%% does NOT park -- it answers on the spot with the record.
fetch_min_bytes_gate_returns_immediately_when_met(Config) ->
    C = connect(Config),
    Topic = <<"ct.gate">>,
    Other = connect(Config),
    {0, _} = produce_one(Other, Topic, 0, undefined, <<"hello">>),
    Start = erlang:monotonic_time(millisecond),
    %% max_wait is large; a correct `min_bytes' check must not wait it out.
    {High, Records} = fetch(C, Topic, 0, 0, 30000, 1),
    Elapsed = erlang:monotonic_time(millisecond) - Start,
    ?assertEqual(1, High),
    ?assertMatch([#{offset := 0, value := <<"hello">>}], Records),
    ?assert(Elapsed < 500),
    ok.

%% K-13: `isolation_level' is parsed, not ignored. A `read_uncommitted' (0)
%% Fetch reports no stability information (LSO -1, null aborted list); a
%% `read_committed' (1) Fetch reports every accepted record as stable (LSO =
%% high watermark, empty aborted list) and returns exactly the same records.
%% Before the fix both levels got LSO = high watermark and a null aborted list.
fetch_isolation_level_controls_stability_fields(Config) ->
    C = connect(Config),
    Topic = <<"ct.isolation">>,
    {0, 0} = produce_one(C, Topic, 0, undefined, <<"a">>),
    {0, 1} = produce_one(C, Topic, 0, undefined, <<"b">>),
    Uncommitted = fetch_isolation(C, Topic, 0, 0, 0),
    Committed = fetch_isolation(C, Topic, 0, 0, 1),
    ?assertMatch(#{high := 2, lso := -1, aborted := undefined,
                   records := [_, _]}, Uncommitted),
    ?assertMatch(#{high := 2, lso := 2, aborted := [],
                   records := [_, _]}, Committed),
    %% The isolation level changes only the promises, never the data.
    ?assertEqual(maps:get(records, Uncommitted), maps:get(records, Committed)),
    ?assertEqual([<<"a">>, <<"b">>],
                 [maps:get(value, R) || R <- maps:get(records, Committed)]),
    ok.

%% K-13: a `read_committed' Fetch over an empty partition reports a stable
%% offset of 0 (the log end) and an empty aborted list, so the consumer sees a
%% defined boundary rather than -1.
fetch_read_committed_on_empty_log_reports_stable_zero(Config) ->
    C = connect(Config),
    #{high := 0, lso := 0, aborted := [], records := []} =
        fetch_isolation(C, <<"ct.isolation.empty">>, 0, 0, 1),
    ok.

%% K-14: `kafka_group:lag/3' reports `high watermark - committed offset' per
%% committed `{Topic, Partition}', and is scoped by tenant like every other
%% group query.
consumer_lag_tracks_committed_vs_high_watermark(Config) ->
    C = connect(Config),
    Topic = <<"ct.lag">>,
    {0, _} = produce_one(C, Topic, 0, undefined, <<"a">>),
    {0, _} = produce_one(C, Topic, 0, undefined, <<"b">>),
    {0, _} = produce_one(C, Topic, 0, undefined, <<"c">>),
    Group = <<"ct-lag-group">>,
    Tenant = <<"t0">>,
    ok = kafka_group:commit(Tenant, Group, -1, <<>>,
                            [{Topic, 0, 1, <<>>}]),
    ?assertMatch([#{topic := Topic, partition := 0, committed := 1,
                    high := 3, lag := 2}],
                 kafka_group:lag(Tenant, Group, [{Topic, [0]}])),
    %% `all' returns the same single committed entry.
    ?assertMatch([#{partition := 0, committed := 1, high := 3, lag := 2}],
                 kafka_group:lag(Tenant, Group, all)),
    %% A different tenant does not see this group's commit.
    ?assertEqual([], kafka_group:lag(<<"t2">>, Group, all)),
    ok.

%% K-14: the node-wide `kafka_consumer_lag_max' gauge follows the worst lag
%% across every committed partition. The reporter ticks every 100 ms here.
consumer_lag_gauge_reports_the_worst_group(Config) ->
    C = connect(Config),
    Topic = <<"ct.lag.gauge">>,
    {0, _} = produce_one(C, Topic, 0, undefined, <<"a">>),
    {0, _} = produce_one(C, Topic, 0, undefined, <<"b">>),
    {0, _} = produce_one(C, Topic, 0, undefined, <<"c">>),
    Tenant = <<"t0">>,
    %% Two groups at different lags; the gauge must report the worst (3).
    ok = kafka_group:commit(Tenant, <<"ct-lag-a">>, -1, <<>>,
                            [{Topic, 0, 0, <<>>}]),
    ok = kafka_group:commit(Tenant, <<"ct-lag-b">>, -1, <<>>,
                            [{Topic, 0, 2, <<>>}]),
    wait_for_lag_gauge(3, 100),
    ok.

wait_for_lag_gauge(Expected, Tries) ->
    Got = maps:get(kafka_consumer_lag_max, broker_metrics:snapshot(), undefined),
    case Got of
        Expected ->
            ok;
        _ when Tries =< 0 ->
            ct:fail({lag_gauge, expected, Expected, got, Got});
        _ ->
            timer:sleep(50),
            wait_for_lag_gauge(Expected, Tries - 1)
    end.

%% K-15: the first request starts a session; later requests send only the
%% delta (added partitions in `topics', removed ones in `forgotten'), and the
%% response still carries every partition in the session. The unchanged
%% partition's offset comes from the session, not from the request.
fetch_session_incremental_delta_round_trip(Config) ->
    C = connect(Config),
    Topic = <<"ct.session">>,
    {0, _} = produce_one(C, Topic, 0, undefined, <<"a">>),
    {0, _} = produce_one(C, Topic, 1, undefined, <<"b">>),
    Resp0 = fetch_session(C, [{Topic, [{0, 0}]}], [], 0, 0),
    #{error := 0, session := Session0, topics := Topics0} = Resp0,
    ?assertNotEqual(0, Session0),
    #{0 := P0} = partitions_by_id(Topics0),
    ?assertMatch([#{offset := 0, value := <<"a">>}], maps:get(records, P0)),
    %% Add partition 1, send no offset for partition 0: the session supplies it.
    Resp1 = fetch_session(C, [{Topic, [{1, 0}]}], [], Session0, 1),
    #{error := 0, session := Session1, topics := Topics1} = Resp1,
    ?assertEqual(Session0, Session1),
    #{0 := P1a, 1 := P1b} = partitions_by_id(Topics1),
    ?assertMatch([#{value := <<"a">>}], maps:get(records, P1a)),
    ?assertMatch([#{value := <<"b">>}], maps:get(records, P1b)),
    %% No delta at all: the whole session is still answered.
    Resp2 = fetch_session(C, [], [], Session0, 2),
    #{error := 0, session := Session0, topics := Topics2} = Resp2,
    ?assertEqual([0, 1], lists:sort(maps:keys(partitions_by_id(Topics2)))),
    %% Forget partition 0: only partition 1 remains in the session.
    Resp3 = fetch_session(C, [], [{Topic, [0]}], Session0, 3),
    #{error := 0, session := Session0, topics := Topics3} = Resp3,
    ?assertEqual([1], maps:keys(partitions_by_id(Topics3))),
    ok.

%% K-15: session protocol errors are the two Kafka codes -- unknown id (70)
%% and a skipped/foreign epoch (71) -- and an epoch of -1 keeps the client
%% sessionless (id 0), which is the pre-session behaviour.
fetch_session_errors_and_sessionless_fallback(Config) ->
    C = connect(Config),
    Topic = <<"ct.session.err">>,
    {0, _} = produce_one(C, Topic, 0, undefined, <<"a">>),
    %% No session with id 42 was ever created.
    #{error := 70, session := 42, topics := []} =
        fetch_session(C, [{Topic, [{0, 0}]}], [], 42, 1),
    %% Sessionless request: answer with id 0 and the request's own partitions.
    #{error := 0, session := 0, topics := Topics} =
        fetch_session(C, [{Topic, [{0, 0}]}], [], 0, -1),
    #{0 := P} = partitions_by_id(Topics),
    ?assertMatch([#{value := <<"a">>}], maps:get(records, P)),
    %% Start a session, then skip an epoch (2 instead of 1).
    #{error := 0, session := Id} =
        fetch_session(C, [{Topic, [{0, 0}]}], [], 0, 0),
    ?assertNotEqual(0, Id),
    #{error := 71, session := Id} =
        fetch_session(C, [{Topic, [{0, 0}]}], [], Id, 2),
    %% A final epoch with the live id closes the session: id 0 again.
    #{error := 0, session := 0} =
        fetch_session(C, [{Topic, [{0, 0}]}], [], Id, -1),
    ok.

%% K-15: a session that would exceed the partition cap is not created; the
%% broker answers sessionless so the client falls back to full requests. The
%% cap can also evict a live session on an incremental add.
fetch_session_partition_cap_falls_back_to_sessionless(Config) ->
    Old = application:get_env(broker_proto_kafka, max_fetch_session_partitions),
    try
        ok = application:set_env(broker_proto_kafka,
                                 max_fetch_session_partitions, 1),
        C = connect(Config),
        Topic = <<"ct.session.cap">>,
        {0, _} = produce_one(C, Topic, 0, undefined, <<"a">>),
        {0, _} = produce_one(C, Topic, 1, undefined, <<"b">>),
        %% One partition fits: a real session is created.
        #{error := 0, session := Id} =
            fetch_session(C, [{Topic, [{0, 0}]}], [], 0, 0),
        ?assertNotEqual(0, Id),
        %% Adding a second partition exceeds the cap: sessionless answer and
        %% the session is dropped.
        #{error := 0, session := 0} =
            fetch_session(C, [{Topic, [{1, 0}]}], [], Id, 1),
        ok
    after
        case Old of
            {ok, V} ->
                _ = application:set_env(
                      broker_proto_kafka, max_fetch_session_partitions, V);
            undefined ->
                _ = application:unset_env(
                      broker_proto_kafka, max_fetch_session_partitions)
        end
    end.

%% `#{Partition => PartitionMap}' for one response's topics. Responses can
%% list several topics; the id is unique within a topic, so tests here use one.
partitions_by_id(Topics) ->
    lists:foldl(
      fun(#{partitions := Parts}, Acc) ->
              lists:foldl(
                fun(#{partition := P} = M, Acc1) -> maps:put(P, M, Acc1) end,
                Acc, Parts)
      end, #{}, Topics).

%% Like fetch/4 but with an explicit max_wait and min_bytes.
fetch(C, Topic, Partition, Offset, MaxWait, MinBytes) ->
    Resp = request(C, 1, 11,
                   fetch_body_opts(Topic, Partition, Offset, MaxWait, MinBytes)),
    {ok, [#{partitions := [#{error := Error, high := High,
                             records := Records}]}]} = parse_fetch(Resp),
    ?assertEqual(0, Error),
    {High, Records}.

%% Fetch with an explicit `isolation_level' (0 read_uncommitted, 1
%% read_committed). Returns the partition fields the stability contract lives
%% in: `high', `lso', `aborted' and `records'.
fetch_isolation(C, Topic, Partition, Offset, Isolation) ->
    Resp = request(C, 1, 11,
                   fetch_body_isolation(Topic, Partition, Offset, Isolation)),
    {ok, [#{partitions := [#{error := Error, high := High, lso := Lso,
                             aborted := Aborted, records := Records}]}]} =
        parse_fetch(Resp),
    ?assertEqual(0, Error),
    #{high => High, lso => Lso, aborted => Aborted, records => Records}.

%% K-15: raw Fetch v11 with explicit session fields and the request's
%% topic/forgotten lists. Returns the top-level error, the response session id
%% and the decoded topic list.
fetch_session(C, Topics, Forgotten, SessionId, Epoch) ->
    Resp = request(C, 1, 11,
                   fetch_session_body(Topics, Forgotten, SessionId, Epoch)),
    parse_fetch_full(Resp).

%% Read the reply to a Fetch that was sent with `send_request/4' (i.e. the
%% request and its response are read in separate steps, needed to interpose
%% a produce between them for the wake-up case).
read_fetch(C) ->
    {_Corr, Resp} = recv_response_any(C#c.s),
    {ok, [#{partitions := [#{error := Error, high := High,
                             records := Records}]}]} = parse_fetch(Resp),
    ?assertEqual(0, Error),
    {High, Records}.

unknown_partition_is_an_error(Config) ->
    C = connect(Config),
    Records = [#{offset => 0, timestamp => 1, key => undefined,
                 value => <<"x">>, headers => []}],
    Batch = iolist_to_binary(kafka_codec:encode_record_batch(0, Records)),
    {3, _} = produce_batch(C, <<"ct.bad">>, 5, Batch),
    Body = fetch_body(<<"ct.bad">>, 5, 0),
    Resp = request(C, 1, 11, Body),
    {ok, [#{partitions := [#{error := 3}]}]} = parse_fetch(Resp),
    ok.

find_coordinator_points_here(Config) ->
    C = connect(Config),
    Body = iolist_to_binary([kafka_codec:string(<<"ct-group">>), <<0>>]),
    Resp = request(C, 10, 2, Body),
    {ok, Info} = parse_find_coordinator(Resp),
    ?assertEqual(<<"127.0.0.1">>, maps:get(host, Info)),
    ?assertEqual(?config(port, Config), maps:get(port, Info)),
    ok.

consumer_group_join_sync_heartbeat(Config) ->
    C = connect(Config),
    Group = <<"ct-group-1">>,
    Protocols = [{<<"range">>, <<1, 0, 0, 0>>}],
    %% Empty member id: KIP-394 gives one back with MEMBER_ID_REQUIRED.
    #{error := 79, member_id := MemberId} =
        join_group(C, Group, <<>>, Protocols),
    ?assert(byte_size(MemberId) > 0),
    #{error := 0, generation := Gen1, member_id := MemberId,
      leader := Leader, members := Members} =
        join_group(C, Group, MemberId, Protocols),
    ?assertEqual(1, Gen1),
    ?assertEqual(MemberId, Leader),
    ?assertEqual([MemberId], Members),
    Assignment = <<0, 0, 0, 0, 0, 0, 0, 2, 0, 0, 0, 0, 0, 0, 0, 2, 0, 0, 0, 0,
                   255, 255, 255, 255>>,
    {0, Assignment} = sync_group(C, Group, Gen1, MemberId, [{MemberId, Assignment}]),
    ?assertEqual(0, heartbeat(C, Group, Gen1, MemberId)),
    ok.

concurrent_member_syncs_keep_response_correlations(Config) ->
    Followers = connect(Config),
    MemberAConn = connect(Config),
    MemberBConn = connect(Config),
    Leader = connect(Config),
    Group = <<"ct-concurrent-sync">>,
    LeaderMember = <<"a-leader">>,
    MemberA = <<"m-a">>,
    MemberB = <<"m-b">>,
    #{error := 0, generation := 1} =
        join_group(Leader, Group, LeaderMember, []),
    %% Queue the two followers and the leader's rejoin while the coordinator is
    %% suspended. Resuming in that order completes one deterministic rebalance.
    GroupPid = whereis(kafka_group),
    ok = sys:suspend(GroupPid),
    {JoinA, JoinB, JoinLeader} =
        try
            CorrA = send_request(MemberAConn, 11, 5,
                                 join_group_body(Group, MemberA, [])),
            CorrB = send_request(MemberBConn, 11, 5,
                                 join_group_body(Group, MemberB, [])),
            ok = wait_for_group_join(GroupPid, <<"t0">>, Group, MemberA),
            ok = wait_for_group_join(GroupPid, <<"t0">>, Group, MemberB),
            CorrLeader = send_request(Leader, 11, 5,
                                      join_group_body(Group, LeaderMember, [])),
            {CorrA, CorrB, CorrLeader}
        after
            ok = sys:resume(GroupPid)
        end,
    {JoinA, JoinAResponse} = recv_response(MemberAConn#c.s, JoinA),
    {JoinB, JoinBResponse} = recv_response(MemberBConn#c.s, JoinB),
    {JoinLeader, JoinLeaderResponse} = recv_response(Leader#c.s, JoinLeader),
    {ok, #{error := 0, generation := Generation}} = parse_join_group(JoinAResponse),
    {ok, #{error := 0, generation := Generation}} = parse_join_group(JoinBResponse),
    {ok, #{error := 0, generation := Generation}} =
        parse_join_group(JoinLeaderResponse),
    %% Both members park SyncGroup on the same connection. ApiVersions is a
    %% protocol barrier: its response proves both pending entries were recorded
    %% before the leader publishes assignments.
    SyncA = send_request(Followers, 14, 3,
                         sync_group_body(Group, Generation, MemberA, [])),
    SyncB = send_request(Followers, 14, 3,
                         sync_group_body(Group, Generation, MemberB, [])),
    {ok, _Versions} = parse_api_versions(request(Followers, 18, 0, <<>>), 0),
    AssignmentA = <<"assignment-for-a">>,
    AssignmentB = <<"assignment-for-b">>,
    {0, <<"assignment-for-leader">>} =
        sync_group(Leader, Group, Generation, LeaderMember,
                   [{LeaderMember, <<"assignment-for-leader">>},
                    {MemberA, AssignmentA}, {MemberB, AssignmentB}]),
    %% The coordinator sent both results before answering the leader. A second
    %% protocol barrier therefore drains every preceding response without a
    %% timeout-based guess about arrival order.
    Barrier = send_request(Followers, 18, 0, <<>>),
    {Responses, BarrierResponse} = recv_through(Followers#c.s, Barrier, []),
    {ok, _} = parse_api_versions(BarrierResponse, 0),
    ?assertEqual(#{SyncA => AssignmentA, SyncB => AssignmentB},
                 maps:from_list(
                   [{Corr, parse_sync_assignment(Response)}
                    || {Corr, Response} <- Responses])),
    ok.

stale_sync_generation_does_not_consume_pending_correlation(Config) ->
    C = connect(Config),
    Group = <<"ct-sync-generation">>,
    MemberId = <<"member-generation">>,
    #{error := 0, generation := 1} = join_group(C, Group, MemberId, []),
    _Sync1 = send_request(C, 14, 3,
                         sync_group_body(Group, 1, MemberId, [])),
    ok = wait_group_state(<<"t0">>, Group, sync_waiters, MemberId),
    #{error := 0, generation := 2} = join_group(C, Group, MemberId, []),
    Sync2 = send_request(C, 14, 3,
                         sync_group_body(Group, 2, MemberId, [])),
    {ok, _Versions} = parse_api_versions(request(C, 18, 0, <<>>), 0),
    ConnPid = connection_pid(kafka_conn),
    Assignment = <<"generation-two-assignment">>,
    ok = sys:suspend(ConnPid),
    try
        ConnPid ! {kafka_sync_result, {<<"t0">>, Group}, 1, MemberId, <<"stale">>}
    after
        ok = sys:resume(ConnPid)
    end,
    ?assertEqual({error, timeout}, gen_tcp:recv(C#c.s, 0, 100)),
    ok = sys:suspend(ConnPid),
    try
        ConnPid ! {kafka_sync_result, {<<"t0">>, Group}, 2, MemberId, Assignment}
    after
        ok = sys:resume(ConnPid)
    end,
    {Sync2, Response} = recv_response(C#c.s, Sync2),
    {ok, #{error := 0, assignment := Assignment}} = parse_sync_group(Response),
    ok.

immediate_sync_success_discards_previous_generation(Config) ->
    immediate_sync_successor_discards_previous_generation(Config, success).

immediate_sync_error_discards_previous_generation(Config) ->
    immediate_sync_successor_discards_previous_generation(Config, error).

immediate_sync_successor_discards_previous_generation(Config, Result) ->
    C = connect(Config),
    Group = <<"ct-immediate-sync-", (atom_to_binary(Result, utf8))/binary>>,
    MemberId = <<"member-immediate-sync">>,
    #{error := 0, generation := 1} = join_group(C, Group, MemberId, []),
    _Sync1 = send_request(C, 14, 3,
                         sync_group_body(Group, 1, MemberId, [])),
    ok = wait_group_state(<<"t0">>, Group, sync_waiters, MemberId),
    %% Drain the pending SyncGroup so its correlation is known to be recorded.
    {ok, _} = parse_api_versions(request(C, 18, 0, <<>>), 0),
    #{error := 0, generation := 2} = join_group(C, Group, MemberId, []),
    Assignment = <<"current-generation-assignment">>,
    case Result of
        success ->
            Sync2 = send_request(C, 14, 3,
                                 sync_group_body(Group, 2, MemberId,
                                                 [{MemberId, Assignment}])),
            {Sync2, Response} = recv_response(C#c.s, Sync2),
            {ok, #{error := 0, assignment := Assignment}} =
                parse_sync_group(Response);
        error ->
            Sync2 = send_request(C, 14, 3,
                                 sync_group_body(Group, 1, MemberId,
                                                 [{MemberId, Assignment}])),
            {Sync2, Response} = recv_response(C#c.s, Sync2),
            {ok, #{error := 22, assignment := <<>>}} = parse_sync_group(Response)
    end,
    %% This notification used to answer the already superseded generation.
    ConnPid = connection_pid(kafka_conn),
    ConnPid ! {kafka_sync_result, {<<"t0">>, Group}, 1, MemberId, <<"stale">>},
    %% A call from the same sender is ordered after the injected notification;
    %% its reply proves the connection processed it before the protocol barrier.
    {error, unsupported} = gen_server:call(ConnPid, sync_notification_barrier),
    Barrier = send_request(C, 18, 0, <<>>),
    {Responses, BarrierResponse} = recv_through(C#c.s, Barrier, []),
    ?assertEqual([], Responses),
    {ok, _Versions} = parse_api_versions(BarrierResponse, 0),
    %% The immediate successor did not disturb the current generation's result.
    ?assertEqual({0, Assignment},
                 sync_group(C, Group, 2, MemberId, [{MemberId, Assignment}])),
    ok.

offset_commit_and_fetch(Config) ->
    C = connect(Config),
    Group = <<"ct-commit">>,
    #{member_id := MemberId} = join_group(C, Group, <<>>, []),
    #{error := 0} = join_group(C, Group, MemberId, []),
    {0, _} = commit_offsets(C, Group, 1, MemberId,
                            [{<<"ct.commit">>, [{0, 2, <<"meta">>}]}]),
    {2, [{<<"ct.commit">>, 0, 2, <<"meta">>, 0}]} =
        fetch_offsets(C, Group, [{<<"ct.commit">>, [0]}]),
    ?assertEqual({-1, [{<<"ct.commit">>, 1, -1, <<>>, 0}]},
                 fetch_offsets(C, Group, [{<<"ct.commit">>, [1]}])),
    ok.

offset_commit_fences_stale_members(Config) ->
    C = connect(Config),
    Group = <<"ct-commit-fencing">>,
    Topic = <<"ct.commit.fencing">>,
    #{member_id := MemberId} = join_group(C, Group, <<>>, []),
    #{error := 0, generation := Generation} =
        join_group(C, Group, MemberId, []),
    Parts = [{0, 5, <<"committed">>}],
    {0, [{Topic, [{0, 22}]}]} =
        commit_offsets(C, Group, Generation + 1, MemberId, [{Topic, Parts}]),
    {0, [{Topic, [{0, 25}]}]} =
        commit_offsets(C, Group, Generation, <<"unknown-member">>,
                       [{Topic, Parts}]),
    ?assertEqual({-1, [{Topic, 0, -1, <<>>, 0}]},
                 fetch_offsets(C, Group, [{Topic, [0]}])),
    {0, [{Topic, [{0, 0}]}]} =
        commit_offsets(C, Group, Generation, MemberId, [{Topic, Parts}]),
    ?assertEqual({5, [{Topic, 0, 5, <<"committed">>, 0}]},
                 fetch_offsets(C, Group, [{Topic, [0]}])),
    ok.

%% K-06: an acknowledged OffsetCommit is durable. The regression is a
%% coordinator restart: before the fix the map was in-memory only, so the
%% fetch below answered -1. Only the coordinator is restarted; storage and the
%% WAL writer stay up, exactly like a supervisor restart in production.
committed_offsets_survive_a_coordinator_restart(Config) ->
    C = connect(Config),
    Group = <<"ct-durable-offsets">>,
    Topic = <<"ct.durable.offsets">>,
    #{member_id := MemberId} = join_group(C, Group, <<>>, []),
    #{error := 0, generation := Generation} =
        join_group(C, Group, MemberId, []),
    {0, _} = commit_offsets(C, Group, Generation, MemberId,
                            [{Topic, [{0, 42, <<"durable">>}]}]),
    ?assertEqual({42, [{Topic, 0, 42, <<"durable">>, 0}]},
                 fetch_offsets(C, Group, [{Topic, [0]}])),
    ok = supervisor:terminate_child(broker_proto_kafka_sup, kafka_group),
    {ok, _} = supervisor:restart_child(broker_proto_kafka_sup, kafka_group),
    ?assertEqual({42, [{Topic, 0, 42, <<"durable">>, 0}]},
                 fetch_offsets(C, Group, [{Topic, [0]}])),
    ok.

offset_commit_response_uses_the_authorization_that_allowed_the_mutation(Config) ->
    C = authed_connect(Config, <<"alice">>, <<"pw">>),
    Group = <<"commit-boundary">>,
    Topic = <<"commit.boundary">>,
    Parts = [{0, 11, <<"committed">>}],
    ok = application:set_env(broker_security, acl,
                             [#{effect => allow, principal => <<"alice">>,
                                action => subscribe, pattern => <<"kafka/", Topic/binary>>}]),
    %% Stop the coordinator after the connection's first ACL decision but before
    %% its mutation. Revoking at that exact boundary used to make the response
    %% recheck return TOPIC_AUTHORIZATION_FAILED for an already committed offset.
    GroupPid = whereis(kafka_group),
    ok = sys:suspend(GroupPid),
    Commit = async(fun() -> commit_offsets(C, Group, -1, <<>>,
                                           [{Topic, Parts}]) end),
    try
        ok = wait_for_group_commit(GroupPid, <<"t1">>, Group, [{Topic, Parts}]),
        ok = application:set_env(broker_security, acl,
                                 [#{effect => allow, principal => <<"alice">>,
                                    action => publish,
                                    pattern => <<"kafka/commit.boundary">>}]),
        ok = sys:resume(GroupPid),
        Result = async_result(Commit),
        ?assertEqual([{Topic, 0, 11, <<"committed">>}],
                     kafka_group:fetch_offsets(<<"t1">>, Group, [{Topic, [0]}])),
        ?assertEqual({0, [{Topic, [{0, 0}]}]}, Result)
    after
        _ = try sys:resume(GroupPid) catch _:_ -> ok end
    end,
    ok.

leave_group_removes_member(Config) ->
    C = connect(Config),
    Group = <<"ct-leave">>,
    #{member_id := MemberId} = join_group(C, Group, <<>>, []),
    #{error := 0} = join_group(C, Group, MemberId, []),
    {0, [MemberId]} = leave_group(C, Group, [MemberId]),
    ?assertEqual(25, heartbeat(C, Group, 1, MemberId)),
    ok.

%% K-12 (KIP-394) over the wire: JoinGroup v5 already carries
%% `group.instance.id', so a static member's rejoin keeps the generation and its
%% assignment, and a restart (new member id, same instance) is adopted in place.
static_membership_rejoin_keeps_assignment_without_rebalance(Config) ->
    C = connect(Config),
    Group = <<"ct-static-rejoin">>,
    Inst = <<"inst-rejoin">>,
    #{error := 79, member_id := Id} = join_group_inst(C, Group, <<>>, Inst, []),
    #{error := 0, generation := Gen, member_id := Id} =
        join_group_inst(C, Group, Id, Inst, []),
    ?assertEqual(1, Gen),
    Assignment = <<"static-assignment">>,
    {0, Assignment} = sync_group_inst(C, Group, Gen, Id, Inst,
                                      [{Id, Assignment}]),
    %% Same id, same instance: refresh in place, no rebalance.
    #{error := 0, generation := Gen, member_id := Id} =
        join_group_inst(C, Group, Id, Inst, []),
    ?assertEqual(0, heartbeat(C, Group, Gen, Id)),
    %% Restart: fresh member id, same instance -> adopted, still generation 1.
    #{error := 79, member_id := Id2} = join_group_inst(C, Group, <<>>, Inst, []),
    #{error := 0, generation := Gen, member_id := Id2} =
        join_group_inst(C, Group, Id2, Inst, []),
    ?assertEqual({0, Assignment},
                 sync_group_inst(C, Group, Gen, Id2, Inst, [])),
    %% The old id no longer owns the instance.
    ?assertEqual(25, heartbeat(C, Group, Gen, Id)),
    ok.

%% K-12: a newer member id that takes over an instance fences the old member's
%% parked SyncGroup with FENCED_INSTANCE_ID (73) rather than leaving it to act
%% on a group it no longer owns.
static_membership_fences_a_parked_sync_with_73(Config) ->
    C = connect(Config),
    Group = <<"ct-static-fence">>,
    Inst = <<"inst-fence">>,
    #{error := 79, member_id := Id} = join_group_inst(C, Group, <<>>, Inst, []),
    #{error := 0, generation := Gen} = join_group_inst(C, Group, Id, Inst, []),
    %% No assignment has been published, so this SyncGroup parks.
    SyncCorr = send_request(C, 14, 3,
                            sync_group_body_inst(Group, Gen, Id, Inst, [])),
    ok = wait_group_state(<<"t0">>, Group, sync_waiters, Id),
    #{error := 79, member_id := Id2} = join_group_inst(C, Group, <<>>, Inst, []),
    #{error := 0, generation := Gen} =
        join_group_inst(C, Group, Id2, Inst, []),
    {SyncCorr, SyncResp} = recv_response(C#c.s, SyncCorr),
    {ok, #{error := 73, assignment := <<>>}} = parse_sync_group(SyncResp),
    ok.

correlation_id_is_echoed(Config) ->
    C = connect(Config),
    Corr = 424242,
    Body = iolist_to_binary(
             [kafka_codec:nullable_array(fun kafka_codec:string/1, []),
              <<0>>]),
    C2 = request_with_correlation(C, 3, 8, Body, Corr),
    ?assertEqual(Corr, C2),
    ok.

%%%_* S7: the shared identity table (SASL PLAIN) -----------------------------

sasl_plain_authenticates_against_the_shared_table(Config) ->
    C = connect(Config),
    %% SaslHandshake (API 17, v1): the client names PLAIN.
    Handshake = request(C, 17, 1, kafka_codec:string(<<"PLAIN">>)),
    <<ErrorCode:16/signed, _Mechanisms/binary>> = Handshake,
    ?assertEqual(0, ErrorCode),
    %% SaslAuthenticate (API 36, v1): the credentials.
    Auth = request(C, 36, 1, kafka_codec:bytes(<<0, "alice", 0, "pw">>)),
    <<AuthCode:16/signed, _Rest/binary>> = Auth,
    ?assertEqual(0, AuthCode),
    ok.

sasl_plain_with_a_wrong_password_is_refused(Config) ->
    C = connect(Config),
    <<_ErrorCode:16/signed, _/binary>> = request(C, 17, 1, kafka_codec:string(<<"PLAIN">>)),
    Auth = request(C, 36, 1, kafka_codec:bytes(<<0, "alice", 0, "wrong">>)),
    <<AuthCode:16/signed, _Rest/binary>> = Auth,
    %% 58 = SASL_AUTHENTICATION_FAILED.
    ?assertEqual(58, AuthCode),
    ok.

sasl_plain_with_an_unknown_mechanism_is_refused(Config) ->
    C = connect(Config),
    Handshake = request(C, 17, 1, kafka_codec:string(<<"SCRAM-SHA-256">>)),
    <<ErrorCode:16/signed, _/binary>> = Handshake,
    %% 33 = UNSUPPORTED_SASL_MECHANISM.
    ?assertEqual(33, ErrorCode),
    ok.

repeated_sasl_same_tenant_preserves_groups_and_pending_sync(Config) ->
    repeated_sasl_preserves_groups_and_pending_sync(Config, <<"carol">>, <<"t1">>).

repeated_sasl_cross_tenant_preserves_groups_and_pending_sync(Config) ->
    repeated_sasl_preserves_groups_and_pending_sync(Config, <<"bob">>, <<"t2">>).

repeated_sasl_preserves_groups_and_pending_sync(Config, SecondUser, OtherTenant) ->
    Topic = <<"reauth.identity">>,
    ok = application:set_env(broker_security, acl,
                             [#{effect => allow, principal => <<"alice">>,
                                action => publish, pattern => <<"kafka/", Topic/binary>>}]),
    Leader = authed_connect(Config, <<"carol">>, <<"pw">>),
    Follower = authed_connect(Config, <<"alice">>, <<"pw">>),
    Group = <<"reauth-group">>,
    LeaderMember = <<"member-a">>,
    FollowerMember = <<"member-z">>,
    #{error := 0, generation := 1} =
        join_group(Leader, Group, LeaderMember, []),
    Joining = async(fun() -> join_group(Follower, Group, FollowerMember, []) end),
    ok = wait_group_state(<<"t1">>, Group, join_waiters, FollowerMember),
    #{error := 0, generation := Generation} =
        join_group(Leader, Group, LeaderMember, []),
    #{error := 0, generation := Generation} = async_result(Joining),
    %% Park a SyncGroup response in this connection before attempting re-auth.
    SyncCorr = send_request(Follower, 14, 3,
                           sync_group_body(Group, Generation, FollowerMember, [])),
    ok = wait_group_state(<<"t1">>, Group, sync_waiters, FollowerMember),
    Auth = request(Follower, 36, 1,
                   kafka_codec:bytes(<<0, SecondUser/binary, 0, "pw">>)),
    <<58:16/signed, _/binary>> = Auth,
    %% The original principal still owns its publish ACL.
    ?assertEqual({0, 0}, produce_one(Follower, Topic, 0, undefined, <<"still-alice">>)),
    Assignment = <<"original-tenant-assignment">>,
    {0, Assignment} = sync_group(Leader, Group, Generation, LeaderMember,
                                 [{LeaderMember, Assignment},
                                  {FollowerMember, Assignment}]),
    %% The old tenant/group pending_sync entry still receives this response.
    {SyncCorr, SyncResponse} = recv_response(Follower#c.s, SyncCorr),
    {ok, #{error := 0, assignment := Assignment}} =
        parse_sync_group(SyncResponse),
    ?assertEqual(0, heartbeat(Follower, Group, Generation, FollowerMember)),
    case OtherTenant of
        <<"t1">> -> ok;
        _ -> ?assertEqual({error, 25},
                          kafka_group:heartbeat(OtherTenant, Group, Generation,
                                                FollowerMember))
    end,
    ok.

anonymous_sasl_cannot_replace_identity_with_pending_state(Config) ->
    C = connect(Config),
    Group = <<"anonymous-reauth">>,
    MemberId = <<"anonymous-member">>,
    #{error := 0, generation := 1} = join_group(C, Group, MemberId, []),
    _Sync = send_request(C, 14, 3,
                         sync_group_body(Group, 1, MemberId, [])),
    ok = wait_group_state(<<"t0">>, Group, sync_waiters, MemberId),
    Auth = kafka_codec:bytes(<<0, "alice", 0, "pw">>),
    <<58:16/signed, _/binary>> = request(C, 36, 1, Auth),
    <<58:16/signed, _/binary>> = request(C, 36, 1, Auth),
    ?assertEqual({error, 27}, kafka_group:heartbeat(<<"t0">>, Group, 1, MemberId)),
    ?assertEqual({error, 25},
                 kafka_group:heartbeat(<<"t1">>, Group, 1, MemberId)),
    ok.

required_sasl_blocks_reads_before_authentication(Config) ->
    ok = application:set_env(broker_security, require_auth, [<<"kafka">>]),
    C = connect(Config),
    Body = iolist_to_binary(
             [kafka_codec:nullable_array(fun kafka_codec:string/1,
                                        [<<"secret">>]),
              kafka_codec:bool(false)]),
    ?assertError(_, request(C, 3, 8, Body)),
    %% Failed authentication does not authenticate the connection, but it also
    %% must not open the pre-SASL gate. A valid retry is still allowed.
    Retry = connect(Config),
    <<58:16/signed, _/binary>> =
        request(Retry, 36, 1, kafka_codec:bytes(<<0, "alice", 0, "wrong">>)),
    <<0:16/signed, _/binary>> =
        request(Retry, 36, 1, kafka_codec:bytes(<<0, "alice", 0, "pw">>)),
    {ok, [#{name := <<"secret">>, error := 0}]} =
        parse_metadata_response(request(Retry, 3, 8, Body)),
    ok.

%% MQ-17 #10: a revocation must act on the sessions that are live *now*, not
%% only refuse the next CONNECT. Kafka registers each SASL-authenticated session
%% under its principal and evicts it on revoke (stop; ranch closes the socket).
a_revoked_principal_live_kafka_session_is_evicted(Config) ->
    ok = broker_security:clear_revocation(<<"alice">>),
    C = authed_connect(Config, <<"alice">>, <<"pw">>),
    ok = broker_security:revoke(<<"alice">>, undefined),
    {error, closed} = gen_tcp:recv(C#c.s, 0, 5000),
    ok = broker_security:clear_revocation(<<"alice">>).

%%%_* docs/security.md §4: the ACL gate on the produce path --------------------
%% Before this, a SASL-authenticated producer could write to any topic: the
%% produce path consulted the event policy (apply_policy) but never
%% broker_security:authorize/2. Under a rule list with no matching allow rule
%% the produce must now be refused with Kafka's own authorization-failure code
%% 29 (TOPIC_AUTHORIZATION_FAILED), and nothing may be appended. The positive
%% control (a topic the rule allows) proves the gate is not refusing everybody.

%% An SASL-authenticated connection (alice, tenant t1) from the shared table.
authed_connect(Config, User, Pass) ->
    C = connect(Config),
    <<0:16/signed, _/binary>> = request(C, 17, 1, kafka_codec:string(<<"PLAIN">>)),
    <<0:16/signed, _/binary>> = request(C, 36, 1, kafka_codec:bytes(<<0, User/binary, 0, Pass/binary>>)),
    C.

acl_denies_a_produce_outside_the_rule(Config) ->
    ok = application:set_env(broker_security, acl,
                             [#{effect => allow,
                                principal => <<"alice">>,
                                action => publish,
                                %% The destination a Kafka record is stored and
                                %% fetched under is `kafka/<topic>' (see
                                %% `kafka_conn:destination/1'); an ACL pattern
                                %% matches that same form.
                                pattern => <<"kafka/aclprod.ok">>}]),
    C = authed_connect(Config, <<"alice">>, <<"pw">>),
    %% `kafka/aclprod.deny' matches no allow rule -> no-match is deny under a rule list.
    {29, _Base} = produce_batch(C, <<"aclprod.deny">>, 0,
                                iolist_to_binary(kafka_codec:encode_record_batch(
                                                 0, [#{offset => 0, timestamp => 0,
                                                       key => undefined, value => <<"x">>,
                                                       headers => []}]))),
    ok.

acl_allows_a_produce_inside_the_rule(Config) ->
    ok = application:set_env(broker_security, acl,
                             [#{effect => allow,
                                principal => <<"alice">>,
                                action => publish,
                                pattern => <<"kafka/aclprod.ok">>}]),
    C = authed_connect(Config, <<"alice">>, <<"pw">>),
    %% Exact destination match; error 0 and a real base offset prove the message
    %% was appended, not silently dropped.
    {0, Base} = produce_batch(C, <<"aclprod.ok">>, 0,
                              iolist_to_binary(kafka_codec:encode_record_batch(
                                               0, [#{offset => 0, timestamp => 0,
                                                     key => undefined, value => <<"x">>,
                                                     headers => []}]))),
    ?assert(Base >= 0),
    ok.

%%%_* ADR-036: read-side tenant isolation ------------------------------------

interleaved_tenants_destinations_and_partitions_keep_shared_offsets(Config) ->
    A = authed_connect(Config, <<"alice">>, <<"pw">>),
    B = authed_connect(Config, <<"bob">>, <<"pw">>),
    Topic = <<"shared.offsets">>,
    Other = <<"other.offsets">>,
    ?assertEqual({0, 0}, produce_one(A, Topic, 0, undefined, <<"a0">>)),
    ?assertEqual({0, 1}, produce_one(B, Topic, 0, undefined, <<"b1">>)),
    ?assertEqual({0, 0}, produce_one(B, Other, 0, undefined, <<"other0">>)),
    ?assertEqual({0, 2}, produce_one(A, Topic, 0, undefined, <<"a2">>)),
    ?assertEqual({0, 3}, produce_one(B, Topic, 0, undefined, <<"b3">>)),
    ?assertEqual({0, 0}, produce_one(A, Topic, 1, undefined, <<"a-part1">>)),
    {4, Records} = fetch(A, Topic, 0, 0),
    ?assertEqual([0, 2], [maps:get(offset, R) || R <- Records]),
    ?assertEqual([<<"a0">>, <<"a2">>], [maps:get(value, R) || R <- Records]),
    {4, BRecords} = fetch(B, Topic, 0, 0),
    ?assertEqual([1, 3], [maps:get(offset, R) || R <- BRecords]),
    ?assertEqual([<<"b1">>, <<"b3">>], [maps:get(value, R) || R <- BRecords]),
    ?assertMatch({1, [_]}, fetch(B, Other, 0, 0)),
    ?assertEqual({1, []}, fetch(A, Other, 0, 0)),
    ?assertMatch({1, [_]}, fetch(A, Topic, 1, 0)),
    ?assertEqual({1, []}, fetch(B, Topic, 1, 0)),
    %% The returned Kafka B and physical WAL offsets are different coordinate
    %% systems: foreign destinations in the same partition consume Abs, not B.
    {ok, Page, _} = broker_queue:read_from(0, 0, 16),
    {Abs, #broker_message{tenant_id = <<"t2">>, destination = OtherDest}} =
        hd([{O, M} || {O, #broker_message{destination = D} = M} <- Page,
                       D =:= <<"kafka/", Other/binary>>]),
    ?assertEqual(<<"kafka/", Other/binary>>, OtherDest),
    ?assert(Abs >= 1),
    ok.

offset_holes_and_an_empty_visible_tail(Config) ->
    A = authed_connect(Config, <<"alice">>, <<"pw">>),
    B = authed_connect(Config, <<"bob">>, <<"pw">>),
    Topic = <<"holes.tail">>,
    ?assertEqual({0, 0}, produce_one(A, Topic, 0, undefined, <<"a">>)),
    ?assertEqual({0, 1}, produce_one(B, Topic, 0, undefined, <<"b">>)),
    ?assertEqual({0, 2}, produce_one(B, Topic, 0, undefined, <<"b2">>)),
    {3, Tail} = fetch(A, Topic, 0, 2),
    ?assertEqual([], Tail),
    {0, 3} = list_offsets(A, Topic, 0),
    ?assertEqual({3, []}, fetch(A, Topic, 0, 3)),
    ?assertEqual({0, 3}, produce_one(A, Topic, 0, undefined, <<"a3">>)),
    {4, Records} = fetch(A, Topic, 0, 2),
    ?assertMatch([#{offset := 3, value := <<"a3">>}], Records),
    ok.

mqtt_produced_records_are_visible_only_to_their_tenant(Config) ->
    {ok, _} = application:ensure_all_started(broker_proto_mqtt),
    {MA, #connack{return_code = 0}} = mqtt_open(#{client_id => <<"mqtt-a">>,
                                                 username => <<"alice">>, password => <<"pw">>}),
    {MB, #connack{return_code = 0}} = mqtt_open(#{client_id => <<"mqtt-b">>,
                                                 username => <<"bob">>, password => <<"pw">>}),
    Topic = <<"kafka/mqtt.bridge">>,
    mqtt_publish(MA, 1, Topic, <<"from-mqtt-a">>, 1),
    mqtt_publish(MB, 2, Topic, <<"from-mqtt-b">>, 1),
    #puback{packet_id = 1} = mqtt_recv(maps:get(sock, MA)),
    #puback{packet_id = 2} = mqtt_recv(maps:get(sock, MB)),
    {ok, Env} = broker_router:env(),
    {ok, [{Partition, _}]} = broker_router_hash:route(
                              Topic, #route_ctx{tenant_id = <<"t1">>,
                                               publisher = <<"alice">>,
                                               reliability = fsync}, Env),
    A = authed_connect(Config, <<"alice">>, <<"pw">>),
    B = authed_connect(Config, <<"bob">>, <<"pw">>),
    {2, AR} = fetch(A, <<"mqtt.bridge">>, Partition, 0),
    {2, BR} = fetch(B, <<"mqtt.bridge">>, Partition, 0),
    ?assertEqual([0, 1], lists:sort([maps:get(offset, R) || R <- AR ++ BR])),
    ?assertEqual([<<"from-mqtt-a">>], [maps:get(value, R) || R <- AR]),
    ?assertEqual([<<"from-mqtt-b">>], [maps:get(value, R) || R <- BR]),
    ?assertEqual({ok, normal}, mqtt_close(MA)),
    ?assertEqual({ok, normal}, mqtt_close(MB)),
    ok.

forged_tenant_headers_cannot_change_record_ownership(Config) ->
    A = authed_connect(Config, <<"alice">>, <<"pw">>),
    B = authed_connect(Config, <<"bob">>, <<"pw">>),
    Records = [#{offset => 0, timestamp => 1, key => undefined, value => <<"owned-by-a">>,
                 headers => [{<<"tenant_id">>, <<"t2">>},
                             {<<"principal">>, <<"bob">>}]}],
    Batch = iolist_to_binary(kafka_codec:encode_record_batch(0, Records)),
    ?assertEqual({0, 0}, produce_batch(A, <<"forged.headers">>, 0, Batch)),
    ?assertMatch({1, [_]}, fetch(A, <<"forged.headers">>, 0, 0)),
    ?assertEqual({1, []}, fetch(B, <<"forged.headers">>, 0, 0)),
    ok.

same_group_name_scopes_members_and_offsets_by_tenant(Config) ->
    A = authed_connect(Config, <<"alice">>, <<"pw">>),
    B = authed_connect(Config, <<"bob">>, <<"pw">>),
    Group = <<"same-group">>,
    Member = <<"same-member">>,
    Topic = <<"group.topic">>,
    #{error := 79, member_id := AliceGenerated} =
        join_group(A, Group, <<>>, []),
    #{error := 79, member_id := BobGenerated} =
        join_group(B, Group, <<>>, []),
    ?assert(AliceGenerated =/= BobGenerated),
    %% Choose the same wire member id in both tenants; the coordinator must not
    %% share membership merely because the ids and group name are identical.
    #{error := 0, generation := 1, members := [Member]} =
        join_group(A, Group, Member, []),
    #{error := 0, generation := 1, members := [Member]} =
        join_group(B, Group, Member, []),
    {0, _} = commit_offsets(A, Group, 1, Member, [{Topic, [{0, 7, <<"a">>}]}]),
    {0, _} = commit_offsets(B, Group, 1, Member, [{Topic, [{0, 13, <<"b">>}]}]),
    ?assertEqual({7, [{Topic, 0, 7, <<"a">>, 0}]}, fetch_offsets(A, Group, [{Topic, [0]}])),
    ?assertEqual({13, [{Topic, 0, 13, <<"b">>, 0}]}, fetch_offsets(B, Group, [{Topic, [0]}])),
    ?assertEqual({7, [{Topic, 0, 7, <<"a">>, 0}]}, fetch_offsets(A, Group, undefined)),
    ?assertEqual({13, [{Topic, 0, 13, <<"b">>, 0}]}, fetch_offsets(B, Group, undefined)),
    ?assertEqual(25, heartbeat(A, Group, 1, <<"foreign-member">>)),
    {0, <<"bob-assignment">>} = sync_group(B, Group, 1, Member,
                                            [{Member, <<"bob-assignment">>}]),
    {0, [Member]} = leave_group(A, Group, [Member]),
    ?assertMatch({ok, _}, parse_simple_error(request(B, 12, 3,
        iolist_to_binary([kafka_codec:string(Group), kafka_codec:int32(1),
                          kafka_codec:string(Member)])))),
    ok.

consume_acl_denial_has_no_data_count_or_metadata_side_channel(Config) ->
    Writer = authed_connect(Config, <<"alice">>, <<"pw">>),
    Topic = <<"acl.secret">>,
    Other = <<"acl.hidden">>,
    Group = <<"acl-offsets">>,
    ?assertEqual({0, 0}, produce_one(Writer, Topic, 0, undefined, <<"secret">>)),
    {0, _} = commit_offsets(Writer, Group, -1, <<>>,
                            [{Topic, [{0, 5, <<"visible">>}]},
                             {Other, [{0, 9, <<"hidden">>}]}]),
    ok = application:set_env(broker_security, acl,
                             [#{effect => allow, principal => <<"alice">>,
                                action => publish, pattern => <<"kafka/acl.secret">>},
                              #{effect => allow, principal => <<"carol">>,
                                action => subscribe, pattern => <<"kafka/acl.secret">>}]),
    Denied = authed_connect(Config, <<"bob">>, <<"pw">>),
    MetadataBody = iolist_to_binary(
                     [kafka_codec:nullable_array(fun kafka_codec:string/1,
                                                 [<<"acl.secret">>]), <<0>>]),
    {ok, [#{name := <<"acl.secret">>, error := 29, partitions := []}]} =
        parse_metadata_response(request(Denied, 3, 8, MetadataBody)),
    {ok, [#{partitions := ListPartitions}]} =
        parse_list_offsets(request(Denied, 2, 5, list_offsets_body(<<"acl.secret">>, 0))),
    ?assert(ListPartitions =/= []),
    ?assert(lists:all(fun(#{error := Code}) -> Code =:= 29 end, ListPartitions)),
    {ok, [#{partitions := FetchPartitions}]} =
        parse_fetch(request(Denied, 1, 11, fetch_body(<<"acl.secret">>, 0, 0))),
    ?assert(FetchPartitions =/= []),
    ?assert(lists:all(fun(#{error := Code, high := -1, records := []}) ->
                              Code =:= 29
                      end, FetchPartitions)),
    ?assertEqual({-1, [{<<"acl.secret">>, 0, -1, <<>>, 29}]},
                 fetch_offsets(Denied, <<"no-leak">>, [{<<"acl.secret">>, [0]}])),
    %% Positive control: another principal in the owner tenant can consume it.
    Owner = authed_connect(Config, <<"carol">>, <<"pw">>),
    ?assertMatch({1, [_]}, fetch(Owner, <<"acl.secret">>, 0, 0)),
    %% Null topics means "all committed offsets", not "return nothing". Stored
    %% topics outside this principal's ACL are omitted rather than disclosed.
    ?assertEqual({-1, []}, fetch_offsets(Denied, Group, undefined)),
    ?assertEqual({5, [{Topic, 0, 5, <<"visible">>, 0}]},
                 fetch_offsets(Owner, Group, undefined)),
    ok.

compound_filtering_crosses_scan_pages(Config) ->
    A = authed_connect(Config, <<"alice">>, <<"pw">>),
    Topic = <<"paged.tenants">>,
    Destination = <<"kafka/", Topic/binary>>,
    lists:foreach(fun(_N) ->
                          seed_message(Destination, <<"t2">>, <<"bob">>)
                  end, lists:seq(1, 270)),
    ?assertEqual({0, 270}, produce_one(A, Topic, 0, undefined, <<"alice">>)),
    ?assertMatch({271, [#{offset := 270, value := <<"alice">>}]},
                 fetch(A, Topic, 0, 0)),
    ok.

restart_preserves_compound_filtering_and_offset_holes(Config) ->
    A = authed_connect(Config, <<"alice">>, <<"pw">>),
    B = authed_connect(Config, <<"bob">>, <<"pw">>),
    Topic = <<"restart.holes">>,
    ?assertEqual({0, 0}, produce_one(A, Topic, 0, undefined, <<"a0">>)),
    ?assertEqual({0, 1}, produce_one(B, Topic, 0, undefined, <<"b1">>)),
    ?assertEqual({0, 2}, produce_one(B, Topic, 0, undefined, <<"b2">>)),
    Config1 = restart_storage(Config),
    A2 = authed_connect(Config1, <<"alice">>, <<"pw">>),
    B2 = authed_connect(Config1, <<"bob">>, <<"pw">>),
    {3, AR} = fetch(A2, Topic, 0, 0),
    ?assertEqual([0], [maps:get(offset, R) || R <- AR]),
    ?assertEqual([<<"a0">>], [maps:get(value, R) || R <- AR]),
    {3, BR} = fetch(B2, Topic, 0, 0),
    ?assertEqual([1, 2], [maps:get(offset, R) || R <- BR]),
    ?assertEqual([<<"b1">>, <<"b2">>], [maps:get(value, R) || R <- BR]),
    ok.

restart_storage(Config) ->
    stop_all(),
    {ok, _} = application:ensure_all_started(broker_storage),
    ok = create_partitions(),
    {ok, _} = application:ensure_all_started(broker_proto_kafka),
    [{port, listener_port()} | Config].

%% The shared MQTT helper's v5 reader expects this accessor in its including
%% module (the v3 bridge below only needs mqtt_open/publish/recv/close).
csock(#{sock := S}) -> S.

seed_message(Destination, Tenant, Payload) ->
    Msg = #broker_message{message_id = message_id(), tenant_id = Tenant,
                          destination = Destination, partition_id = 0,
                          payload = Payload, payload_encoding = raw,
                          headers = #{}, proto_meta = #{}, persistence = durable,
                          reliability = fsync, created_at = 1,
                          expires_at = undefined, event = undefined},
    {ok, _} = broker_queue:append(0, Msg, fsync),
    ok.

message_id() ->
    integer_to_binary(erlang:unique_integer([positive, monotonic])).

writer_pid(PartitionId) ->
    case [Pid || {{wal_writer, Id}, Pid, worker, _Mods}
                     <- supervisor:which_children(broker_storage_wal_sup),
                 Id =:= PartitionId, is_pid(Pid)] of
        [Pid] -> Pid;
        Other -> ct:fail({no_single_writer, PartitionId, Other})
    end.

async(Fun) ->
    Parent = self(),
    Ref = make_ref(),
    _Pid = spawn_monitor(fun() -> Parent ! {async_result, Ref, Fun()} end),
    Ref.

async_result(Ref) ->
    receive
        {async_result, Ref, Result} ->
            erlang:demonitor(Ref, [flush]),
            Result;
        {'DOWN', Ref, process, _Pid, Reason} ->
            exit({async_failed, Reason})
    after 5000 ->
        exit({async_timeout, Ref})
    end.

wait_for_group_join(Pid, Tenant, Group, Member) ->
    wait_for_group_join(Pid, Tenant, Group, Member,
                        erlang:monotonic_time(millisecond) + 5000).

wait_for_group_join(Pid, Tenant, Group, Member, Deadline) ->
    {messages, Messages} = process_info(Pid, messages),
    Now = erlang:monotonic_time(millisecond),
    case lists:any(
           fun({'$gen_call', _, Msg}) ->
                   %% The join tuple grew a `client_info' field in K-11, so
                   %% match on position rather than on the exact arity.
                   is_tuple(Msg) andalso tuple_size(Msg) > 3 andalso
                       element(1, Msg) =:= join andalso
                       element(2, Msg) =:= {Tenant, Group} andalso
                       element(3, Msg) =:= Member;
              (_) -> false
           end, Messages) of
        true -> ok;
        false when Now >= Deadline ->
            exit({group_join_not_queued, Member});
        false ->
            erlang:yield(),
            wait_for_group_join(Pid, Tenant, Group, Member, Deadline)
    end.

wait_group_state(Tenant, Group, Field, Member) ->
    wait_group_state(Tenant, Group, Field, Member, 1000).

%% K-17: a group's internal state (waiters, members, generation) lives in the
%% shard that owns `{Tenant, Group}', not in the facade/router. The facade is
%% never suspended while these tests poll for state, so a shard lookup here is
%% safe.
shard_groups(Tenant, Group) ->
    Shards = kafka_group:shards(),
    Index = erlang:phash2({Tenant, Group}, length(Shards)),
    #{groups := Groups} = sys:get_state(lists:nth(Index + 1, Shards)),
    Groups.

wait_group_state(_Tenant, _Group, Field, Member, 0) ->
    exit({group_state_timeout, Field, Member});
wait_group_state(Tenant, Group, Field, Member, Left) ->
    Groups = shard_groups(Tenant, Group),
    case maps:find({Tenant, Group}, Groups) of
        {ok, Grp} ->
            case maps:is_key(Member, maps:get(Field, Grp)) of
                true -> ok;
                false -> timer:sleep(10), wait_group_state(Tenant, Group, Field,
                                                           Member, Left - 10)
            end;
        error ->
            timer:sleep(10),
            wait_group_state(Tenant, Group, Field, Member, Left - 10)
    end.

wait_for_group_commit(Pid, Tenant, Group, Topics) ->
    wait_for_group_commit(Pid, Tenant, Group, Topics, 1000).

wait_for_group_commit(_Pid, _Tenant, _Group, _Topics, 0) ->
    exit(commit_not_queued);
wait_for_group_commit(Pid, Tenant, Group, Topics, Left) ->
    Offsets = [{T, P, O, M} || {T, Parts} <- Topics, {P, O, M} <- Parts],
    {messages, Messages} = process_info(Pid, messages),
    case lists:any(fun({'$gen_call', _, {commit, {T, G}, _, _, Offs}}) ->
                           T =:= Tenant andalso G =:= Group andalso Offs =:= Offsets;
                      (_) -> false
                   end, Messages) of
        true -> ok;
        false when Left =< 10 ->
            exit({commit_not_queued, Messages});
        false ->
            timer:sleep(10),
            wait_for_group_commit(Pid, Tenant, Group, Topics, Left - 10)
    end.

%%%_* Byte-level client ----------------------------------------------------

connect(Config) ->
    {ok, S} = gen_tcp:connect({127, 0, 0, 1}, ?config(port, Config),
                              [binary, {active, false}, {packet, raw}], 5000),
    #c{s = S}.

request(#c{s = S}, ApiKey, Version, Body) ->
    request_frame(S, ApiKey, Version, Body, erlang:unique_integer([positive])).

request_with_correlation(#c{s = S}, ApiKey, Version, Body, Corr) ->
    {Corr, _Resp} = request_frame_with_id(S, ApiKey, Version, Body, Corr),
    Corr.

request_frame(S, ApiKey, Version, Body, Corr) ->
    {_Corr, Resp} = request_frame_with_id(S, ApiKey, Version, Body, Corr),
    Resp.

request_frame_with_id(S, ApiKey, Version, Body, Corr) ->
    ok = send_request_frame(S, ApiKey, Version, Body, Corr),
    recv_response(S, Corr).

send_request(#c{s = S}, ApiKey, Version, Body) ->
    Corr = erlang:unique_integer([positive]),
    ok = send_request_frame(S, ApiKey, Version, Body, Corr),
    Corr.

send_request_frame(S, ApiKey, Version, Body, Corr) ->
    ClientId = <<"ct">>,
    Payload = <<ApiKey:16/signed, Version:16/signed, Corr:32/signed,
                (byte_size(ClientId)):16/signed, ClientId/binary, Body/binary>>,
    gen_tcp:send(S, <<(byte_size(Payload)):32/signed, Payload/binary>>).

connection_pid(Module) ->
    case [P || P <- erlang:processes(),
               case process_info(P, dictionary) of
                   {dictionary, Dict} ->
                       proplists:get_value('$initial_call', Dict) =:=
                           {Module, init, 1};
                   _ -> false
               end] of
        [Pid] -> Pid;
        Pids -> exit({connection_pid, Module, Pids})
    end.

recv_response(S, Corr) ->
    {Corr, Resp} = recv_response_any(S),
    {Corr, Resp}.

recv_response_any(S) ->
    {ok, <<Size:32/signed>>} = gen_tcp:recv(S, 4, 10000),
    {ok, Frame} = gen_tcp:recv(S, Size, 10000),
    <<Corr:32/signed, Resp/binary>> = Frame,
    {Corr, Resp}.

recv_through(S, Corr, Acc) ->
    {NextCorr, Response} = recv_response_any(S),
    case NextCorr of
        Corr -> {lists:reverse(Acc), Response};
        _ -> recv_through(S, Corr, [{NextCorr, Response} | Acc])
    end.

%%%_* Requests -------------------------------------------------------------

records(BaseOffset, Items) ->
    lists:zipwith(
      fun(N, Item) ->
              Record = case Item of
                           #{}=Map -> Map;
                           Value -> #{key => undefined, value => Value, headers => []}
                       end,
              Record#{offset => BaseOffset + N - 1, timestamp => 1000 + N - 1}
      end, lists:seq(1, length(Items)), Items).

%% A v2 batch carrying the idempotent-producer header (K-05).
idempotent_batch(ProducerId, Epoch, BaseSequence, Values) ->
    iolist_to_binary(
      kafka_codec:encode_record_batch(
        0, records(0, Values), none,
        #{producer_id => ProducerId, producer_epoch => Epoch,
          base_sequence => BaseSequence})).

produce_one(C, Topic, Partition, Key, Value) ->
    Records = [#{offset => 0, timestamp => erlang:system_time(millisecond),
                 key => Key, value => Value, headers => []}],
    Batch = iolist_to_binary(kafka_codec:encode_record_batch(0, Records)),
    produce_batch(C, Topic, Partition, Batch).

produce_batch(C, Topic, Partition, Batch) ->
    Resp = request(C, 0, 8, produce_body(Topic, Partition, Batch)),
    {ok, [#{name := Topic, partitions := [#{error := Error,
                                            base_offset := Base}]}]} =
        parse_produce(Resp),
    {Error, Base}.

produce_body(Topic, Partition, Batch) ->
    produce_body(undefined, Topic, Partition, Batch).

produce_body(TransactionalId, Topic, Partition, Batch) ->
    iolist_to_binary(
      [kafka_codec:nullable_string(TransactionalId),
       kafka_codec:int16(1),                    % acks
       kafka_codec:int32(5000),
       kafka_codec:array(
         fun({T, P}) ->
                 iolist_to_binary(
                   [kafka_codec:string(T),
                    kafka_codec:array(
                      fun({Part, Records}) ->
                              iolist_to_binary(
                                [kafka_codec:int32(Part),
                                 kafka_codec:nullable_bytes(Records)])
                      end, [{P, Batch}])])
         end, [{Topic, Partition}])]).

produce_one_at(C, Topic, Partition, Timestamp, Value) ->
    Batch = iolist_to_binary(
              kafka_codec:encode_record_batch(
                0, [#{offset => 0, timestamp => Timestamp, key => undefined,
                      value => Value, headers => []}])),
    produce_batch(C, Topic, Partition, Batch).

produce_batch_txn(C, Topic, Partition, TransactionalId, Batch) ->
    Resp = request(C, 0, 8, produce_body(TransactionalId, Topic, Partition, Batch)),
    {ok, [#{name := Topic, partitions := [#{error := Error,
                                            base_offset := Base}]}]} =
        parse_produce(Resp),
    {Error, Base}.

%% Produce a valid batch with its compression type flipped and the CRC
%% recomputed: the decoder sees a well-formed batch whose codec is missing.
retag_compression(Bin, Type) ->
    <<BaseOffset:64/signed, _BatchLength:32/signed, Rest/binary>> = Bin,
    <<Epoch:32/signed, 2:8, _OldCrc:32/unsigned, Checked/binary>> = Rest,
    <<_OldAttributes:16/signed, CheckedTail/binary>> = Checked,
    NewChecked = <<Type:16/signed, CheckedTail/binary>>,
    NewCrc = kafka_codec:crc32c(NewChecked),
    After = <<Epoch:32/signed, 2:8, NewCrc:32/unsigned, NewChecked/binary>>,
    <<BaseOffset:64/signed, (byte_size(After)):32/signed, After/binary>>.

init_producer_id(C, TransactionalId) ->
    Body = iolist_to_binary([kafka_codec:nullable_string(TransactionalId),
                             kafka_codec:int32(60000)]),
    Resp = request(C, 22, 0, Body),
    {_Throttle, R1} = kafka_codec:get_int32(Resp),
    {Error, R2} = kafka_codec:get_int16(R1),
    {ProducerId, R3} = kafka_codec:get_int64(R2),
    {_Epoch, _R4} = kafka_codec:get_int16(R3),
    {Error, ProducerId}.

fetch(C, Topic, Partition, Offset) ->
    Resp = request(C, 1, 11, fetch_body(Topic, Partition, Offset)),
    {ok, [#{partitions := [#{error := Error, high := High,
                             records := Records}]}]} = parse_fetch(Resp),
    ?assertEqual(0, Error),
    {High, Records}.

%% Like fetch/4 but keeps the error code, for the OFFSET_OUT_OF_RANGE case.
fetch_raw(C, Topic, Partition, Offset) ->
    Resp = request(C, 1, 11, fetch_body(Topic, Partition, Offset)),
    {ok, [#{partitions := [#{error := Error, high := High,
                             records := Records}]}]} = parse_fetch(Resp),
    {Error, High, Records}.

%% Fetch with the `log_start_offset' the response carries (K-10). A consumer
%% reads it to learn the oldest offset it may ask for.
fetch_reply(C, Topic, Partition, Offset) ->
    Resp = request(C, 1, 11, fetch_body(Topic, Partition, Offset)),
    {ok, [#{partitions := [#{error := Error, high := High,
                             log_start := LogStart, records := Records}]}]} =
        parse_fetch(Resp),
    {Error, High, LogStart, Records}.

fetch_body(Topic, Partition, Offset) ->
    fetch_body_opts(Topic, Partition, Offset, 100, 1).

%% Fetch with an explicit `isolation_level' (0 read_uncommitted, 1
%% read_committed) and everything else at its default.
fetch_body_isolation(Topic, Partition, Offset, Isolation) ->
    fetch_body_opts(Topic, Partition, Offset, 100, 1, Isolation).

%% Same as `fetch_body/3' but with an explicit `max_wait' (ms) and
%% `min_bytes', so a test can drive the delayed-operation behaviour.
fetch_body_opts(Topic, Partition, Offset, MaxWait, MinBytes) ->
    fetch_body_opts(Topic, Partition, Offset, MaxWait, MinBytes, 0).

fetch_body_opts(Topic, Partition, Offset, MaxWait, MinBytes, Isolation) ->
    iolist_to_binary(
      [kafka_codec:int32(-1),                      % replica id
       kafka_codec:int32(MaxWait),                 % max wait
       kafka_codec:int32(MinBytes),                % min bytes
       kafka_codec:int32(1048576),                 % max bytes
       kafka_codec:int8(Isolation),                % isolation
       kafka_codec:int32(0),                       % session id
       kafka_codec:int32(0),                       % session epoch
       kafka_codec:array(
         fun({T, P}) ->
                 iolist_to_binary(
                   [kafka_codec:string(T),
                    kafka_codec:array(
                      fun({Part, Off}) ->
                              iolist_to_binary(
                                [kafka_codec:int32(Part),
                                 kafka_codec:int32(-1),
                                 kafka_codec:int64(Off),
                                 kafka_codec:int64(-1),
                                 kafka_codec:int32(1048576)])
                      end, [{P, Offset}])])
         end, [{Topic, Partition}]),
       kafka_codec:array(fun(X) -> X end, []),     % forgotten
       kafka_codec:string(<<>>)]).                 % rack id

%% K-15 Fetch v11 body: `Topics' are the partitions to add/update (the whole
%% set for an initial request, just the delta for an incremental one) and
%% `Forgotten' the partitions to drop.
fetch_session_body(Topics, Forgotten, SessionId, Epoch) ->
    iolist_to_binary(
      [kafka_codec:int32(-1),                      % replica id
       kafka_codec:int32(100),                     % max wait
       kafka_codec:int32(1),                       % min bytes
       kafka_codec:int32(1048576),                 % max bytes
       kafka_codec:int8(0),                        % isolation: uncommitted
       kafka_codec:int32(SessionId),               % session id
       kafka_codec:int32(Epoch),                   % session epoch
       kafka_codec:array(fun encode_fetch_topic/1, Topics),
       kafka_codec:array(fun encode_forgotten_topic/1, Forgotten),
       kafka_codec:string(<<>>)]).                 % rack id

encode_fetch_topic({Topic, Parts}) ->
    iolist_to_binary(
      [kafka_codec:string(Topic),
       kafka_codec:array(
         fun({Partition, Offset}) ->
                 iolist_to_binary(
                   [kafka_codec:int32(Partition),
                    kafka_codec:int32(-1),
                    kafka_codec:int64(Offset),
                    kafka_codec:int64(-1),
                    kafka_codec:int32(1048576)])
         end, Parts)]).

encode_forgotten_topic({Topic, Partitions}) ->
    iolist_to_binary(
      [kafka_codec:string(Topic),
       kafka_codec:array(fun kafka_codec:int32/1, Partitions)]).

list_offsets_body(Topic, Partition) ->
    list_offsets_body_at(Topic, Partition, [-2, -1]).

list_offsets_body_at(Topic, Partition, Timestamps) ->
    iolist_to_binary(
      [kafka_codec:int32(-1),
       kafka_codec:int8(0),
       kafka_codec:array(
         fun({T, Part}) ->
                 iolist_to_binary(
                   [kafka_codec:string(T),
                    kafka_codec:array(
                      fun(Ts) ->
                              iolist_to_binary(
                                [kafka_codec:int32(Part),
                                 kafka_codec:int32(-1),
                                 kafka_codec:int64(Ts)])
                      end, Timestamps)])
         end, [{Topic, Partition}])]).

parse_metadata_response(Bin) ->
    {_Throttle, R1} = kafka_codec:get_int32(Bin),
    {_Brokers, R2} = kafka_codec:get_array(fun parse_broker/1, R1),
    {_ClusterId, R3} = kafka_codec:get_nullable_string(R2),
    {_Controller, R4} = kafka_codec:get_int32(R3),
    {Topics, _} = kafka_codec:get_array(fun parse_metadata_topic_response/1, R4),
    {ok, [#{name => Name, error => Error, partitions => Parts}
          || {Name, Error, Parts} <- Topics]}.

parse_metadata_topic_response(Bin) ->
    {Error, R1} = kafka_codec:get_int16(Bin),
    {Name, R2} = kafka_codec:get_string(R1),
    {_Internal, R3} = kafka_codec:get_int8(R2),
    {Partitions, R4} = kafka_codec:get_array(fun parse_metadata_partition/1, R3),
    {_AuthOps, R5} = kafka_codec:get_int32(R4),
    {{Name, Error, Partitions}, R5}.

list_offsets(C, Topic, Partition) ->
    Resp = request(C, 2, 5, list_offsets_body(Topic, Partition)),
    {ok, [#{partitions := Parts}]} = parse_list_offsets(Resp),
    [Earliest, Latest] = [O || #{offset := O} <- Parts],
    {Earliest, Latest}.

list_offset_at(C, Topic, Partition, Timestamp) ->
    Resp = request(C, 2, 5,
                   list_offsets_body_at(Topic, Partition, [Timestamp])),
    {ok, [#{partitions := [#{error := 0, offset := Offset}]}]} =
        parse_list_offsets(Resp),
    Offset.

%% DeleteRecords (API 21, v2) advances one destination's low watermark and
%% answers the new one. It never unlinks anything (K-10 design D4).
delete_records(C, Topic, Partition, Offset) ->
    Resp = request(C, 21, 2, delete_records_body(Topic, Partition, Offset)),
    {[{Name, [{Part, Low, Error}]}], <<>>} = parse_delete_records(Resp),
    ?assertEqual({Topic, Partition}, {Name, Part}),
    {Error, Low}.

delete_records_body(Topic, Partition, Offset) ->
    iolist_to_binary(
      [kafka_codec:int32(5000),                      % timeout ms
       kafka_codec:array(
         fun({T, P, O}) ->
                 iolist_to_binary(
                   [kafka_codec:string(T),
                    kafka_codec:array(
                      fun({Part, Off}) ->
                              iolist_to_binary(
                                [kafka_codec:int32(Part),
                                 kafka_codec:int64(Off)])
                      end, [{P, O}])])
         end, [{Topic, Partition, Offset}])]).

parse_delete_records(Bin) ->
    {_Throttle, R1} = kafka_codec:get_int32(Bin),
    {Topics, R2} = kafka_codec:get_array(fun parse_delete_records_topic/1, R1),
    {Topics, R2}.

parse_delete_records_topic(Bin) ->
    {Name, R1} = kafka_codec:get_string(Bin),
    {Parts, R2} = kafka_codec:get_array(fun parse_delete_records_partition/1, R1),
    {{Name, Parts}, R2}.

parse_delete_records_partition(Bin) ->
    {Partition, R1} = kafka_codec:get_int32(Bin),
    {Low, R2} = kafka_codec:get_int64(R1),
    {Error, R3} = kafka_codec:get_int16(R2),
    {{Partition, Low, Error}, R3}.

%%%_* Admin: ListGroups / DescribeGroups / DescribeConfigs (K-11 inc 1) ---

%% ListGroups v2 has no request fields.
list_groups(C) ->
    Resp = request(C, 16, 2, <<>>),
    {Error, Groups} = parse_list_groups(Resp),
    {Error, Groups}.

parse_list_groups(Bin) ->
    {_Throttle, R1} = kafka_codec:get_int32(Bin),
    {Error, R2} = kafka_codec:get_int16(R1),
    {Entries, _R3} = kafka_codec:get_array(fun parse_listed_group/1, R2),
    {Error, Entries}.

parse_listed_group(Bin) ->
    {Id, R1} = kafka_codec:get_string(Bin),
    {ProtocolType, R2} = kafka_codec:get_string(R1),
    {{Id, ProtocolType}, R2}.

describe_groups(C, Names) ->
    Resp = request(C, 15, 4, describe_groups_body(Names, false)),
    {Groups, _Rest} = parse_describe_groups(Resp),
    Groups.

describe_groups_body(Names, IncludeAuthOps) ->
    iolist_to_binary([kafka_codec:array(fun kafka_codec:string/1, Names),
                      kafka_codec:bool(IncludeAuthOps)]).

parse_describe_groups(Bin) ->
    {_Throttle, R1} = kafka_codec:get_int32(Bin),
    kafka_codec:get_array(fun parse_described_group/1, R1).

parse_described_group(Bin) ->
    {Error, R1} = kafka_codec:get_int16(Bin),
    {Id, R2} = kafka_codec:get_string(R1),
    {State, R3} = kafka_codec:get_string(R2),
    {ProtocolType, R4} = kafka_codec:get_string(R3),
    {Protocol, R5} = kafka_codec:get_string(R4),
    {Members, R6} = kafka_codec:get_array(fun parse_described_member/1, R5),
    {_AuthorizedOps, R7} = kafka_codec:get_int32(R6),
    {#{error => Error, group_id => Id, state => State,
       protocol_type => ProtocolType, protocol => Protocol,
       members => Members}, R7}.

parse_described_member(Bin) ->
    {Id, R1} = kafka_codec:get_string(Bin),
    {InstanceId, R2} = kafka_codec:get_nullable_string(R1),
    {ClientId, R3} = kafka_codec:get_string(R2),
    {ClientHost, R4} = kafka_codec:get_string(R3),
    {Metadata, R5} = kafka_codec:get_bytes(R4),
    {Assignment, R6} = kafka_codec:get_bytes(R5),
    {#{member_id => Id, instance_id => InstanceId, client_id => ClientId,
       client_host => ClientHost, metadata => Metadata,
       assignment => Assignment}, R6}.

%% Resources are `{Type, Name, Keys}' where Keys is `undefined' (all) or a list.
describe_configs(C, Resources) ->
    Body = iolist_to_binary(
             [kafka_codec:array(
                fun({Type, Name, Keys}) ->
                        iolist_to_binary(
                          [kafka_codec:int8(Type),
                           kafka_codec:string(Name),
                           kafka_codec:nullable_array(
                             fun kafka_codec:string/1, Keys)])
                end, Resources)]),
    Resp = request(C, 32, 1, Body),
    {Results, _Rest} = parse_describe_configs(Resp),
    Results.

parse_describe_configs(Bin) ->
    {_Throttle, R1} = kafka_codec:get_int32(Bin),
    kafka_codec:get_array(fun parse_configs_result/1, R1).

parse_configs_result(Bin) ->
    {Error, R1} = kafka_codec:get_int16(Bin),
    {_ErrorMessage, R2} = kafka_codec:get_nullable_string(R1),
    {Type, R3} = kafka_codec:get_int8(R2),
    {Name, R4} = kafka_codec:get_string(R3),
    {Configs, R5} = kafka_codec:get_array(fun parse_config_entry/1, R4),
    {#{error => Error, resource_type => Type, resource_name => Name,
       configs => Configs}, R5}.

parse_config_entry(Bin) ->
    {Name, R1} = kafka_codec:get_string(Bin),
    {Value, R2} = kafka_codec:get_nullable_string(R1),
    {ReadOnly, R3} = kafka_codec:get_bool(R2),
    {Source, R4} = kafka_codec:get_int8(R3),
    {IsSensitive, R5} = kafka_codec:get_bool(R4),
    {_Synonyms, R6} = kafka_codec:get_array(fun parse_config_synonym/1, R5),
    {{Name, Value, ReadOnly, Source, IsSensitive}, R6}.

parse_config_synonym(Bin) ->
    {Name, R1} = kafka_codec:get_string(Bin),
    {Value, R2} = kafka_codec:get_nullable_string(R1),
    {{Name, Value}, R2}.

config_value(Name, Configs) ->
    case [V || {N, V, _, _, _} <- Configs, N =:= Name] of
        [Value] -> Value;
        [] -> missing
    end.

join_group(C, Group, MemberId, Protocols) ->
    Resp = request(C, 11, 5, join_group_body(Group, MemberId, Protocols)),
    {ok, #{error := Error, generation := Gen, member_id := NewId,
           leader := Leader, members := Members}} = parse_join_group(Resp),
    #{error => Error, generation => Gen, member_id => NewId,
      leader => Leader, members => Members}.

%% K-12: a JoinGroup carrying a non-null `group.instance.id'.
join_group_inst(C, Group, MemberId, InstanceId, Protocols) ->
    Resp = request(C, 11, 5,
                   join_group_body_inst(Group, MemberId, InstanceId, Protocols)),
    {ok, #{error := Error, generation := Gen, member_id := NewId,
           leader := Leader, members := Members}} = parse_join_group(Resp),
    #{error => Error, generation => Gen, member_id => NewId,
      leader => Leader, members => Members}.

join_group_body(Group, MemberId, Protocols) ->
    join_group_body_inst(Group, MemberId, undefined, Protocols).

join_group_body_inst(Group, MemberId, InstanceId, Protocols) ->
    iolist_to_binary(
      [kafka_codec:string(Group),
       kafka_codec:int32(6000),
       kafka_codec:int32(10000),
       kafka_codec:string(MemberId),
       kafka_codec:nullable_string(InstanceId),
       kafka_codec:string(<<"consumer">>),
       kafka_codec:array(
         fun({Name, Meta}) ->
                 iolist_to_binary([kafka_codec:string(Name),
                                   kafka_codec:bytes(Meta)])
         end, Protocols)]).

sync_group(C, Group, Gen, MemberId, Assignments) ->
    Resp = request(C, 14, 3, sync_group_body(Group, Gen, MemberId, Assignments)),
    {ok, #{error := Error, assignment := Assignment}} = parse_sync_group(Resp),
    {Error, Assignment}.

sync_group_inst(C, Group, Gen, MemberId, InstanceId, Assignments) ->
    Resp = request(C, 14, 3,
                   sync_group_body_inst(Group, Gen, MemberId, InstanceId,
                                        Assignments)),
    {ok, #{error := Error, assignment := Assignment}} = parse_sync_group(Resp),
    {Error, Assignment}.

sync_group_body(Group, Gen, MemberId, Assignments) ->
    sync_group_body_inst(Group, Gen, MemberId, undefined, Assignments).

sync_group_body_inst(Group, Gen, MemberId, InstanceId, Assignments) ->
    iolist_to_binary(
      [kafka_codec:string(Group),
       kafka_codec:int32(Gen),
       kafka_codec:string(MemberId),
       kafka_codec:nullable_string(InstanceId),
       kafka_codec:array(
         fun({Id, Data}) ->
                 iolist_to_binary([kafka_codec:string(Id),
                                   kafka_codec:bytes(Data)])
         end, Assignments)]).

heartbeat(C, Group, Gen, MemberId) ->
    Body = iolist_to_binary([kafka_codec:string(Group),
                             kafka_codec:int32(Gen),
                             kafka_codec:string(MemberId)]),
    Resp = request(C, 12, 3, Body),
    {ok, Error} = parse_simple_error(Resp),
    Error.

leave_group(C, Group, Members) ->
    Body = iolist_to_binary(
             [kafka_codec:string(Group),
              kafka_codec:array(
                fun(Id) ->
                        iolist_to_binary([kafka_codec:string(Id),
                                          kafka_codec:nullable_string(undefined)])
                end, Members)]),
    Resp = request(C, 13, 3, Body),
    {ok, Error, Left} = parse_leave_group(Resp),
    {Error, Left}.

commit_offsets(C, Group, Gen, MemberId, Topics) ->
    Body = iolist_to_binary(
             [kafka_codec:string(Group),
              kafka_codec:int32(Gen),
              kafka_codec:string(MemberId),
              kafka_codec:nullable_string(undefined),
              kafka_codec:array(
                fun({T, Parts}) ->
                        iolist_to_binary(
                          [kafka_codec:string(T),
                           kafka_codec:array(
                             fun({P, Offset, Meta}) ->
                                     iolist_to_binary(
                                       [kafka_codec:int32(P),
                                        kafka_codec:int64(Offset),
                                        kafka_codec:int32(-1),
                                        kafka_codec:nullable_string(Meta)])
                             end, Parts)])
                end, Topics)]),
    Resp = request(C, 8, 7, Body),
    {ok, Results} = parse_commit(Resp),
    {0, Results}.

fetch_offsets(C, Group, Topics) ->
    Body = iolist_to_binary(
             [kafka_codec:string(Group),
              kafka_codec:nullable_array(
                fun({T, Parts}) ->
                        iolist_to_binary(
                          [kafka_codec:string(T),
                           kafka_codec:array(fun kafka_codec:int32/1, Parts)])
                end, Topics)]),
    Resp = request(C, 9, 5, Body),
    {ok, Error, Entries} = parse_fetch_offsets(Resp),
    ?assertEqual(0, Error),
    Offset = case Entries of
                 [{_, _, O, _, _} | _] -> O;
                 [] -> -1
             end,
    {Offset, Entries}.

%%%_* K-11 increment 2: write-class admin -------------------------------------

%% CreateTopics registers a name and returns a topic_id. The topic is usable
%% immediately (produce/fetch work without registration), but the registry now
%% knows it and DescribeConfigs reports its retention override.
create_topics_registers_a_topic(Config) ->
    C = connect(Config),
    Topic = <<"ct-create-topic">>,
    ?assertEqual([], kafka_topics:list()),
    [#{error := 0, name := Topic}] =
        create_topics(C, [{Topic, 1, 1, [], []}]),
    %% The registry holds the name and generated a 16-byte topic_id.
    [{Topic, Id}] = [{N, I} || #{name := N, topic_id := I} <-
                                  kafka_topics:list()],
    ?assert(byte_size(Id) =:= 16),
    ok.

%% A replication factor other than 1 is refused (38) because this adapter has no
%% replication. A partition count of 0 is refused (37).
create_topics_rejects_a_bad_replication_factor(Config) ->
    C = connect(Config),
    [#{error := 38, name := <<"ct-bad-rf">>}] =
        create_topics(C, [{<<"ct-bad-rf">>, 1, 3, [], []}]),
    [#{error := 37, name := <<"ct-bad-parts">>}] =
        create_topics(C, [{<<"ct-bad-parts">>, 0, 1, [], []}]),
    ok.

%% A duplicate name is TOPIC_ALREADY_EXISTS (36).
create_topics_rejects_a_duplicate(Config) ->
    C = connect(Config),
    Topic = <<"ct-dup-topic">>,
    [#{error := 0}] = create_topics(C, [{Topic, 1, 1, [], []}]),
    [#{error := 36}] = create_topics(C, [{Topic, 1, 1, [], []}]),
    ok.

%% DeleteTopics is idempotent: an unknown name is ok, and a registered name is
%% removed.
delete_topics_is_idempotent(Config) ->
    C = connect(Config),
    Topic = <<"ct-delete-topic">>,
    [#{error := 0}] = create_topics(C, [{Topic, 1, 1, [], []}]),
    [#{error := 0, name := Topic}] = delete_topics(C, [Topic]),
    ?assertEqual([], [N || #{name := N} <- kafka_topics:list(),
                        N =:= Topic]),
    %% Deleting again is still ok.
    [#{error := 0, name := Topic}] = delete_topics(C, [Topic]),
    ok.

%% CreatePartitions on a registered topic succeeds (0). It extends the registry's
%% view, not the broker's physical partition set.
create_partitions_extends_a_registered_topic(Config) ->
    C = connect(Config),
    Topic = <<"ct-cp-topic">>,
    [#{error := 0}] = create_topics(C, [{Topic, 1, 1, [], []}]),
    [#{error := 0, name := Topic}] =
        create_partitions(C, [{Topic, 4, []}]),
    ok.

%% CreatePartitions on an unknown topic is UNKNOWN_TOPIC_ID (3).
create_partitions_on_unknown_topic_is_an_error(Config) ->
    C = connect(Config),
    [#{error := 3, name := <<"ct-nosuch">>}] =
        create_partitions(C, [{<<"ct-nosuch">>, 4, []}]),
    ok.

%% DeleteGroups removes a group's committed offsets and drops its live state.
%% A subsequent fetch_offsets returns -1 (no committed offset).
delete_groups_removes_a_group_and_its_offsets(Config) ->
    C = connect(Config),
    Group = <<"ct-del-group">>,
    Topic = <<"ct-del-group-topic">>,
    #{error := 79, member_id := NewId} = join_group(C, Group, <<>>, []),
    #{error := 0, generation := Gen, member_id := MemberId} =
        join_group(C, Group, NewId, []),
    {0, _} = commit_offsets(C, Group, Gen, MemberId, [{Topic, [{0, 5, <<>>}]}]),
    %% Leave the group: the member is gone, but the committed offsets keep the
    %% group visible as Empty (only an Empty group may be deleted).
    _ = leave_group(C, Group, [MemberId]),
    [#{error := 0, group_id := Group, state := <<"Empty">>,
       members := []}] = describe_groups(C, [Group]),
    [#{error := 0, name := Group}] = delete_groups(C, [Group]),
    %% The group is gone.
    [#{error := 69}] = describe_groups(C, [Group]),
    ok.

%% DeleteGroups refuses a non-empty group (68) while a member is alive.
delete_groups_refuses_a_non_empty_group(Config) ->
    C = connect(Config),
    Group = <<"ct-del-group-live">>,
    #{error := 79, member_id := NewId} = join_group(C, Group, <<>>, []),
    #{error := 0, member_id := _MemberId} = join_group(C, Group, NewId, []),
    [#{error := 68, name := Group}] = delete_groups(C, [Group]),
    ok.

%% AlterConfigs sets a per-topic retention.ms override. DescribeConfigs then
%% reports the override value (still source 4, since the registry is the source).
alter_configs_sets_a_per_topic_retention_override(Config) ->
    C = connect(Config),
    Topic = <<"ct-alter-retention">>,
    [#{error := 0}] = create_topics(C, [{Topic, 1, 1, [], []}]),
    [#{error := 0, resource_type := 2, resource_name := Topic}] =
        alter_configs(C, [{2, Topic, [{<<"retention.ms">>, <<"60000">>}]}]),
    %% DescribeConfigs now reports the override.
    [#{configs := Configs}] =
        describe_configs(C, [{2, Topic, [<<"retention.ms">>]}]),
    ?assertEqual(<<"60000">>, config_value(<<"retention.ms">>, Configs)),
    ok.

%% AlterConfigs rejects an unknown key with INVALID_CONFIG (40).
alter_configs_rejects_an_unknown_key(Config) ->
    C = connect(Config),
    Topic = <<"ct-alter-bad">>,
    [#{error := 0}] = create_topics(C, [{Topic, 1, 1, [], []}]),
    [#{error := 40, resource_type := 2, resource_name := Topic}] =
        alter_configs(C, [{2, Topic, [{<<"nope.key">>, <<"1">>}]}]),
    ok.

%%%_* Write-class admin helpers -----------------------------------------------

%% v0 CreateTopics: [{name, parts, rf, assignments, configs}], timeout_ms.
%% No validate_only (v1+) and the response is [{name, error_code}] with no
%% throttle and no topic_id.
create_topics(C, Topics) ->
    Body = iolist_to_binary(
             [kafka_codec:array(
                fun({Name, Parts, RF, Assignments, Configs}) ->
                        iolist_to_binary(
                          [kafka_codec:string(Name),
                           kafka_codec:int32(Parts),
                           kafka_codec:int16(RF),
                           kafka_codec:array(fun(X) -> X end, Assignments),
                           kafka_codec:array(
                             fun({K, V}) ->
                                     iolist_to_binary(
                                       [kafka_codec:string(K),
                                        kafka_codec:nullable_string(V)])
                             end, Configs)])
                end, Topics),
              kafka_codec:int32(5000)]),
    Resp = request(C, 19, 0, Body),
    {Results, _Rest} = parse_create_topics(Resp),
    Results.

parse_create_topics(Bin) ->
    kafka_codec:get_array(fun parse_create_topic_result/1, Bin).

parse_create_topic_result(Bin) ->
    {Name, R1} = kafka_codec:get_string(Bin),
    {Error, _R2} = kafka_codec:get_int16(R1),
    {#{error => Error, name => Name}, _R2}.

%% v0 DeleteTopics: [names], timeout_ms; response [{name, error_code}].
delete_topics(C, Names) ->
    Body = iolist_to_binary(
             [kafka_codec:array(fun kafka_codec:string/1, Names),
              kafka_codec:int32(5000)]),
    Resp = request(C, 20, 0, Body),
    {Results, _Rest} = parse_delete_topics(Resp),
    Results.

parse_delete_topics(Bin) ->
    kafka_codec:get_array(fun parse_delete_topic_result/1, Bin).

parse_delete_topic_result(Bin) ->
    {Name, R1} = kafka_codec:get_string(Bin),
    {Error, _R2} = kafka_codec:get_int16(R1),
    {#{error => Error, name => Name}, _R2}.

%% v0 CreatePartitions: [{name, count, assignments}], timeout_ms, validate_only;
%% response throttle + [{name, error_code, error_message}].
create_partitions(C, Topics) ->
    Body = iolist_to_binary(
             [kafka_codec:array(
                fun({Name, Count, Assignments}) ->
                        iolist_to_binary(
                          [kafka_codec:string(Name),
                           kafka_codec:int32(Count),
                           kafka_codec:nullable_array(fun(X) -> X end,
                                                      Assignments)])
                end, Topics),
              kafka_codec:int32(5000),
              kafka_codec:bool(false)]),
    Resp = request(C, 37, 0, Body),
    {Results, _Rest} = parse_create_partitions(Resp),
    Results.

parse_create_partitions(Bin) ->
    {_Throttle, R1} = kafka_codec:get_int32(Bin),
    kafka_codec:get_array(fun parse_create_partitions_result/1, R1).

parse_create_partitions_result(Bin) ->
    {Name, R1} = kafka_codec:get_string(Bin),
    {Error, R2} = kafka_codec:get_int16(R1),
    {_Msg, _R3} = kafka_codec:get_nullable_string(R2),
    {#{error => Error, name => Name}, _R3}.

%% v0 DeleteGroups: [groups]; response throttle + [{group_id, error_code}].
delete_groups(C, Groups) ->
    Body = iolist_to_binary(kafka_codec:array(fun kafka_codec:string/1, Groups)),
    Resp = request(C, 42, 0, Body),
    {Results, _Rest} = parse_delete_groups(Resp),
    Results.

parse_delete_groups(Bin) ->
    {_Throttle, R1} = kafka_codec:get_int32(Bin),
    kafka_codec:get_array(fun parse_delete_group_result/1, R1).

parse_delete_group_result(Bin) ->
    {Name, R1} = kafka_codec:get_string(Bin),
    {Error, _R2} = kafka_codec:get_int16(R1),
    {#{error => Error, name => Name}, _R2}.

%% v0 AlterConfigs: [{type, name, [{key, value}]}], validate_only; response
%% throttle + [{error_code, error_message, resource_type, resource_name}].
alter_configs(C, Resources) ->
    Body = iolist_to_binary(
             [kafka_codec:array(
                fun({Type, Name, Configs}) ->
                        iolist_to_binary(
                          [kafka_codec:int8(Type),
                           kafka_codec:string(Name),
                           kafka_codec:array(
                             fun({K, V}) ->
                                     iolist_to_binary(
                                       [kafka_codec:string(K),
                                        kafka_codec:nullable_string(V)])
                             end, Configs)])
                end, Resources),
              kafka_codec:bool(false)]),
    Resp = request(C, 33, 0, Body),
    {Results, _Rest} = parse_alter_configs(Resp),
    Results.

parse_alter_configs(Bin) ->
    {_Throttle, R1} = kafka_codec:get_int32(Bin),
    kafka_codec:get_array(fun parse_alter_resource_result/1, R1).

parse_alter_resource_result(Bin) ->
    {Error, R1} = kafka_codec:get_int16(Bin),
    {_Msg, R2} = kafka_codec:get_nullable_string(R1),
    {Type, R3} = kafka_codec:get_int8(R2),
    {Name, _R4} = kafka_codec:get_string(R3),
    {#{error => Error, resource_type => Type, resource_name => Name}, _R4}.

%%%_* Responses ------------------------------------------------------------

parse_api_versions(Bin, Version) ->
    {Error, R1} = kafka_codec:get_int16(Bin),
    {Entries, R2} =
        case Version >= 3 of
            true ->
                kafka_codec:get_compact_array(fun parse_api_entry_flexible/1, R1);
            false ->
                kafka_codec:get_array(fun parse_api_entry_plain/1, R1)
        end,
    {_Throttle, R3} =
        case Version of
            0 -> {0, R2};
            _ -> kafka_codec:get_int32(R2)
        end,
    {_Tags, _R4} =
        case Version >= 3 of
            true -> kafka_codec:get_tagged_fields(R3);
            false -> {#{}, R3}
        end,
    _ = Error,
    {ok, [{Key, Max} || {Key, _Min, Max} <- Entries]}.

%% The same decode, keeping the minimum: the advertised range is the contract a
%% version-negotiating client relies on.
parse_api_version_ranges(Bin, Version) ->
    {_Error, R1} = kafka_codec:get_int16(Bin),
    {Entries, R2} =
        case Version >= 3 of
            true ->
                kafka_codec:get_compact_array(fun parse_api_entry_flexible/1, R1);
            false ->
                kafka_codec:get_array(fun parse_api_entry_plain/1, R1)
        end,
    {_Throttle, R3} =
        case Version of
            0 -> {0, R2};
            _ -> kafka_codec:get_int32(R2)
        end,
    {_Tags, _R4} =
        case Version >= 3 of
            true -> kafka_codec:get_tagged_fields(R3);
            false -> {#{}, R3}
        end,
    {ok, [{Key, {Min, Max}} || {Key, Min, Max} <- Entries]}.

parse_api_entry_plain(Bin) ->
    {Key, R1} = kafka_codec:get_int16(Bin),
    {Min, R2} = kafka_codec:get_int16(R1),
    {Max, R3} = kafka_codec:get_int16(R2),
    {{Key, Min, Max}, R3}.

parse_api_entry_flexible(Bin) ->
    {Key, R1} = kafka_codec:get_int16(Bin),
    {Min, R2} = kafka_codec:get_int16(R1),
    {Max, R3} = kafka_codec:get_int16(R2),
    {_Tags, R4} = kafka_codec:get_tagged_fields(R3),
    {{Key, Min, Max}, R4}.

parse_metadata(Bin) ->
    {_Throttle, R1} = kafka_codec:get_int32(Bin),
    {Brokers, R2} = kafka_codec:get_array(fun parse_broker/1, R1),
    {_ClusterId, R3} = kafka_codec:get_nullable_string(R2),
    {_Controller, R4} = kafka_codec:get_int32(R3),
    {Topics, _R5} = kafka_codec:get_array(fun parse_metadata_topic/1, R4),
    [Broker | _] = Brokers,
    [{_Name, Partitions, _TopicError} | _] = Topics,
    {ok, #{host => maps:get(host, Broker),
           port => maps:get(port, Broker),
           partition_count => length(Partitions)}}.

parse_broker(Bin) ->
    {Id, R1} = kafka_codec:get_int32(Bin),
    {Host, R2} = kafka_codec:get_string(R1),
    {Port, R3} = kafka_codec:get_int32(R2),
    {Rack, _R4} = kafka_codec:get_nullable_string(R3),
    {#{id => Id, host => Host, port => Port, rack => Rack}, _R4}.

%% Metadata v7: same body as v8 except the trailing cluster_authorized_operations,
%% which is deliberately left in the returned rest so a shape mismatch shows up
%% as leftover bytes instead of a silently shifted parse.
parse_metadata_v7(Bin) ->
    {_Throttle, R1} = kafka_codec:get_int32(Bin),
    {Brokers, R2} = kafka_codec:get_array(fun parse_broker/1, R1),
    {_ClusterId, R3} = kafka_codec:get_nullable_string(R2),
    {_Controller, R4} = kafka_codec:get_int32(R3),
    {Topics, R5} = kafka_codec:get_array(fun parse_metadata_topic_v7/1, R4),
    [Broker | _] = Brokers,
    [{_Name, Partitions, _TopicError} | _] = Topics,
    {ok, #{host => maps:get(host, Broker),
           port => maps:get(port, Broker),
           partition_count => length(Partitions)}, R5}.

parse_metadata_topic_v7(Bin) ->
    {Error, R1} = kafka_codec:get_int16(Bin),
    {Name, R2} = kafka_codec:get_string(R1),
    {_Internal, R3} = kafka_codec:get_int8(R2),
    {Partitions, R4} = kafka_codec:get_array(fun parse_metadata_partition/1, R3),
    {{Name, Partitions, Error}, R4}.

parse_metadata_topic(Bin) ->
    {Error, R1} = kafka_codec:get_int16(Bin),
    {Name, R2} = kafka_codec:get_string(R1),
    {_Internal, R3} = kafka_codec:get_int8(R2),
    {Partitions, R4} = kafka_codec:get_array(fun parse_metadata_partition/1, R3),
    {_AuthOps, R5} = kafka_codec:get_int32(R4),
    {{Name, Partitions, Error}, R5}.

parse_metadata_partition(Bin) ->
    {Error, R1} = kafka_codec:get_int16(Bin),
    {Index, R2} = kafka_codec:get_int32(R1),
    {Leader, R3} = kafka_codec:get_int32(R2),
    {Epoch, R4} = kafka_codec:get_int32(R3),
    {Replicas, R5} = kafka_codec:get_array(fun kafka_codec:get_int32/1, R4),
    {Isr, R6} = kafka_codec:get_array(fun kafka_codec:get_int32/1, R5),
    {Offline, R7} = kafka_codec:get_array(fun kafka_codec:get_int32/1, R6),
    {#{error => Error, index => Index, leader => Leader, epoch => Epoch,
       replicas => Replicas, isr => Isr, offline => Offline}, R7}.

parse_produce(Bin) ->
    {Topics, R1} = kafka_codec:get_array(fun parse_produce_topic/1, Bin),
    {_Throttle, _R2} = kafka_codec:get_int32(R1),
    {ok, Topics}.

parse_produce_topic(Bin) ->
    {Name, R1} = kafka_codec:get_string(Bin),
    {Parts, R2} = kafka_codec:get_array(fun parse_produce_partition/1, R1),
    {#{name => Name, partitions => Parts}, R2}.

parse_produce_partition(Bin) ->
    {Partition, R1} = kafka_codec:get_int32(Bin),
    {Error, R2} = kafka_codec:get_int16(R1),
    {Base, R3} = kafka_codec:get_int64(R2),
    {_LogAppendTime, R4} = kafka_codec:get_int64(R3),
    {_LogStart, R5} = kafka_codec:get_int64(R4),
    {_RecordErrors, R6} = kafka_codec:get_array(fun parse_record_error/1, R5),
    {_ErrorMessage, R7} = kafka_codec:get_nullable_string(R6),
    {#{partition => Partition, error => Error, base_offset => Base}, R7}.

parse_record_error(Bin) ->
    {Index, R1} = kafka_codec:get_int32(Bin),
    {Message, R2} = kafka_codec:get_nullable_string(R1),
    {{Index, Message}, R2}.

%% Produce v7: the same prefix as v8, stopping at log_start_offset. Anything
%% newer is returned as leftover bytes so the v8 tail cannot hide in a v7 reply.
parse_produce_v7(Bin) ->
    {Topics, R1} = kafka_codec:get_array(fun parse_produce_topic_v7/1, Bin),
    {_Throttle, R2} = kafka_codec:get_int32(R1),
    {Topics, R2}.

parse_produce_topic_v7(Bin) ->
    {Name, R1} = kafka_codec:get_string(Bin),
    {Parts, R2} = kafka_codec:get_array(fun parse_produce_partition_v7/1, R1),
    {#{name => Name, partitions => Parts}, R2}.

parse_produce_partition_v7(Bin) ->
    {Partition, R1} = kafka_codec:get_int32(Bin),
    {Error, R2} = kafka_codec:get_int16(R1),
    {Base, R3} = kafka_codec:get_int64(R2),
    {_LogAppendTime, R4} = kafka_codec:get_int64(R3),
    {_LogStart, R5} = kafka_codec:get_int64(R4),
    {#{partition => Partition, error => Error, base_offset => Base}, R5}.

parse_fetch(Bin) ->
    #{topics := Topics} = parse_fetch_full(Bin),
    {ok, Topics}.

%% K-15: keep the top-level error and response session id, not just topics.
parse_fetch_full(Bin) ->
    {_Throttle, R1} = kafka_codec:get_int32(Bin),
    {Error, R2} = kafka_codec:get_int16(R1),
    {Session, R3} = kafka_codec:get_int32(R2),
    {Topics, _R4} = kafka_codec:get_array(fun parse_fetch_topic/1, R3),
    #{error => Error, session => Session, topics => Topics}.

parse_fetch_topic(Bin) ->
    {Name, R1} = kafka_codec:get_string(Bin),
    {Parts, R2} = kafka_codec:get_array(fun parse_fetch_partition/1, R1),
    {#{name => Name, partitions => Parts}, R2}.

parse_fetch_partition(Bin) ->
    {Partition, R1} = kafka_codec:get_int32(Bin),
    {Error, R2} = kafka_codec:get_int16(R1),
    {High, R3} = kafka_codec:get_int64(R2),
    {Lso, R4} = kafka_codec:get_int64(R3),
    {LogStart, R5} = kafka_codec:get_int64(R4),
    {Aborted, R6} = kafka_codec:get_nullable_array(fun parse_aborted/1, R5),
    {_Preferred, R7} = kafka_codec:get_int32(R6),
    {BatchBytes, R8} = kafka_codec:get_nullable_bytes(R7),
    Records = case kafka_codec:decode_record_batches(BatchBytes) of
                  {ok, Batches} ->
                      lists:append([Rs || #{records := Rs} <- Batches]);
                  {ok, Batches, _Tail} ->
                      lists:append([Rs || #{records := Rs} <- Batches]);
                  {error, _} ->
                      []
              end,
    {#{partition => Partition, error => Error, high => High, lso => Lso,
       log_start => LogStart, aborted => Aborted, records => Records}, R8}.

parse_aborted(Bin) ->
    {ProducerId, R1} = kafka_codec:get_int64(Bin),
    {FirstOffset, R2} = kafka_codec:get_int64(R1),
    {{ProducerId, FirstOffset}, R2}.

parse_list_offsets(Bin) ->
    {_Throttle, R1} = kafka_codec:get_int32(Bin),
    {Topics, _R2} = kafka_codec:get_array(fun parse_offsets_topic/1, R1),
    {ok, Topics}.

parse_offsets_topic(Bin) ->
    {Name, R1} = kafka_codec:get_string(Bin),
    {Parts, R2} = kafka_codec:get_array(fun parse_offsets_partition/1, R1),
    {#{name => Name, partitions => Parts}, R2}.

parse_offsets_partition(Bin) ->
    {Partition, R1} = kafka_codec:get_int32(Bin),
    {Error, R2} = kafka_codec:get_int16(R1),
    {Timestamp, R3} = kafka_codec:get_int64(R2),
    {Offset, R4} = kafka_codec:get_int64(R3),
    {LeaderEpoch, R5} = kafka_codec:get_int32(R4),
    {#{partition => Partition, error => Error, timestamp => Timestamp,
       offset => Offset, leader_epoch => LeaderEpoch}, R5}.

parse_find_coordinator(Bin) ->
    {_Throttle, R1} = kafka_codec:get_int32(Bin),
    {Error, R2} = kafka_codec:get_int16(R1),
    {_Message, R3} = kafka_codec:get_nullable_string(R2),
    {NodeId, R4} = kafka_codec:get_int32(R3),
    {Host, R5} = kafka_codec:get_string(R4),
    {Port, R6} = kafka_codec:get_int32(R5),
    {ok, #{error => Error, node_id => NodeId, host => Host, port => Port,
           rest => R6}}.

parse_join_group(Bin) ->
    {_Throttle, R1} = kafka_codec:get_int32(Bin),
    {Error, R2} = kafka_codec:get_int16(R1),
    {Gen, R3} = kafka_codec:get_int32(R2),
    {Protocol, R4} = kafka_codec:get_string(R3),
    {Leader, R5} = kafka_codec:get_string(R4),
    {MemberId, R6} = kafka_codec:get_string(R5),
    {Members, _R7} = kafka_codec:get_array(fun parse_join_member/1, R6),
    {ok, #{error => Error, generation => Gen, protocol => Protocol,
           leader => Leader, member_id => MemberId, members => Members}}.

parse_join_member(Bin) ->
    {Id, R1} = kafka_codec:get_string(Bin),
    {_Instance, R2} = kafka_codec:get_nullable_string(R1),
    {_Meta, R3} = kafka_codec:get_bytes(R2),
    {Id, R3}.

parse_sync_group(Bin) ->
    {_Throttle, R1} = kafka_codec:get_int32(Bin),
    {Error, R2} = kafka_codec:get_int16(R1),
    {Assignment, _R3} = kafka_codec:get_bytes(R2),
    {ok, #{error => Error, assignment => Assignment}}.

parse_sync_assignment(Bin) ->
    {ok, #{error := 0, assignment := Assignment}} = parse_sync_group(Bin),
    Assignment.

parse_simple_error(Bin) ->
    {_Throttle, R1} = kafka_codec:get_int32(Bin),
    {Error, _R2} = kafka_codec:get_int16(R1),
    {ok, Error}.

parse_leave_group(Bin) ->
    {_Throttle, R1} = kafka_codec:get_int32(Bin),
    {Error, R2} = kafka_codec:get_int16(R1),
    {Members, _R3} = kafka_codec:get_array(fun parse_leave_member/1, R2),
    {ok, Error, [Id || {Id, 0} <- Members]}.

parse_leave_member(Bin) ->
    {Id, R1} = kafka_codec:get_string(Bin),
    {_Instance, R2} = kafka_codec:get_nullable_string(R1),
    {Error, R3} = kafka_codec:get_int16(R2),
    {{Id, Error}, R3}.

parse_commit(Bin) ->
    {_Throttle, R1} = kafka_codec:get_int32(Bin),
    {Topics, _R2} = kafka_codec:get_array(fun parse_commit_topic/1, R1),
    {ok, Topics}.

parse_commit_topic(Bin) ->
    {Name, R1} = kafka_codec:get_string(Bin),
    {Parts, R2} = kafka_codec:get_array(fun parse_commit_partition/1, R1),
    {{Name, Parts}, R2}.

parse_commit_partition(Bin) ->
    {Partition, R1} = kafka_codec:get_int32(Bin),
    {Error, R2} = kafka_codec:get_int16(R1),
    {{Partition, Error}, R2}.

parse_fetch_offsets(Bin) ->
    {_Throttle, R1} = kafka_codec:get_int32(Bin),
    {Topics, R2} = kafka_codec:get_array(fun parse_fetch_offsets_topic/1, R1),
    {Error, _R3} = kafka_codec:get_int16(R2),
    {ok, Error, lists:append(Topics)}.

parse_fetch_offsets_topic(Bin) ->
    {Name, R1} = kafka_codec:get_string(Bin),
    {Parts, R2} = kafka_codec:get_array(fun parse_fetch_offsets_partition/1, R1),
    {[{Name, P, O, M, E} || {P, O, M, E} <- Parts], R2}.

parse_fetch_offsets_partition(Bin) ->
    {Partition, R1} = kafka_codec:get_int32(Bin),
    {Offset, R2} = kafka_codec:get_int64(R1),
    {_LeaderEpoch, R3} = kafka_codec:get_int32(R2),
    {Meta, R4} = kafka_codec:get_nullable_string(R3),
    {Error, R5} = kafka_codec:get_int16(R4),
    {{Partition, Offset, case Meta of undefined -> <<>>; _ -> Meta end, Error}, R5}.
