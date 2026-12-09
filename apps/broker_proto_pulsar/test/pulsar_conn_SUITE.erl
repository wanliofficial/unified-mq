%% @doc S5 Pulsar adapter over real sockets: connect, partitioned-metadata,
%% lookup, producer, send (single + batch), subscribe/flow, ack, redelivery,
%% seek, ping and the last-message-id query.
%%
%% The suite's client is byte-level: it speaks the documented Pulsar subset
%% directly. The Gate S5 evidence for a third-party client comes from
%% `test/protocol-compatibility/pulsar/' (official Apache Pulsar Java client).
-module(pulsar_conn_SUITE).

-compile([export_all, nowarn_export_all]).

-include_lib("common_test/include/ct.hrl").
-include_lib("stdlib/include/assert.hrl").
-include_lib("broker_core/include/broker_message.hrl").
-include_lib("broker_router/include/broker_router.hrl").
-include_lib("broker_proto_mqtt/include/mqtt_frame.hrl").
-include("../../broker_proto_mqtt/test/mqtt_client.hrl").

-define(N, 1).
-define(REF, {pulsar, 0}).
-define(PARTITION, 0).

-record(c, {s :: gen_tcp:socket(), port :: inet:port_number()}).

all() ->
    [connect_returns_connected,
     connect_rejects_trailing_frame_bytes,
     partitioned_metadata_zero,
     partitioned_metadata_allows_publish_only_principals,
     lookup_returns_broker_url,
     producer_success,
     send_single_then_receipt,
     send_batch_appends_all,
     subscribe_flow_delivers_in_order,
     consume_then_ack,
     ack_response_echoes_request_id,
     unknown_ack_consumer_returns_error,
     redelivery_after_consumer_close,
     connection_close_removes_registry_consumer,
     seek_replays_from_entry,
     ping_returns_pong,
     get_last_message_id,
     close_producer_success,
     unsubscribe_success,
     send_without_producer_errors,
     sasl_token_authenticates_against_the_shared_table,
     sasl_token_with_a_wrong_secret_is_refused,
     sasl_plain_authenticates_against_the_shared_table,
     required_connect_blocks_commands_before_authentication,
     a_revoked_principal_live_pulsar_session_is_evicted,
     a_revoked_principal_anonymous_pulsar_session_survives,
     acl_denies_a_send_outside_the_rule,
     acl_allows_a_send_inside_the_rule,
     connections_current_tracks_the_connection_lifecycle,
     %% S12-B (ADR-032 D7): the node-level admission gate.
     over_capacity_is_refused_with_an_error_command,
     a_released_slot_is_usable_again,
     %% ADR-036: shared destination-wide B, tenant-local subscription state.
     interleaved_tenants_keep_shared_entry_ids_and_subscription_state,
     offset_holes_empty_visible_tail_and_tenant_filtered_last_id,
     cross_tenant_ack_and_seek_cannot_touch_the_other_subscription,
     mqtt_produced_records_are_visible_only_to_their_tenant,
     forged_tenant_properties_cannot_change_record_ownership,
     consume_acl_denial_has_no_data_last_id_or_metadata_side_channel,
     empty_scan_pages_advance_past_foreign_destinations,
     latest_initial_position_uses_the_shared_watermark,
     a_consumer_id_cannot_alias_another_topic,
     a_consumer_id_cannot_collide_across_connections,
     a_second_connect_cannot_change_the_authenticated_identity,
     revoked_while_queued_subscribe_has_no_registry_state,
     revoked_while_queued_seek_preserves_subscription_state,
     revoked_while_queued_flow_preserves_permits_and_cursor,
     revoked_delivery_acl_does_not_consume_cursor_or_permits,
     reused_consumer_id_rejects_a_stale_delivery,
     queued_authorized_delivery_survives_later_acl_revocation,
     revoked_ack_preserves_unacked_state,
     delivery_recheck_rolls_back_scan_progress,
     denied_consumer_does_not_starve_a_later_permitted_consumer,
     denied_consumer_does_not_starve_redelivery_for_a_later_consumer,
     restart_preserves_compound_filtering_and_offset_holes,
     duplicate_producer_sequence_replays_the_original_receipt,
     older_duplicate_sequence_keeps_its_original_entry_id,
     evicted_duplicate_sequence_does_not_fabricate_a_receipt,
     unpublished_sequence_gap_does_not_fabricate_a_receipt,
     producer_recreation_reports_the_last_sequence_id,
     batch_highest_sequence_is_used_for_deduplication,
     batch_noncontiguous_sequence_ids_deduplicate_exactly,
     batch_metadata_fallback_and_split_delivery,
     batch_item_base64_partition_key_overrides_outer,
     batch_message_limit_is_enforced,
     active_producer_names_are_unique,
     consumer_connection_limit_is_enforced,
     subscription_registry_limit_is_enforced,
     concurrent_batches_receive_distinct_logical_ids,
     malformed_batches_are_rejected_without_appending,
     producer_creation_requires_publish_acl,
     lookup_allows_publish_only_principals,
     unsubscribe_removes_durable_subscription_state,
     non_durable_subscription_is_removed_on_disconnect,
     revoked_while_queued_unsubscribe_preserves_subscription_state,
     unsubscribe_notifies_every_attached_connection,
     delayed_unsubscribe_notification_preserves_a_recreated_consumer,
     subscription_types_cannot_change_while_attached,
     failover_delivers_only_to_the_active_consumer,
     seek_fences_deliveries_queued_before_it,
     stale_seek_registration_cannot_overwrite_reused_consumer_id,
    stale_seek_result_cannot_overwrite_a_newer_generation,
    recreated_consumer_rejects_stale_cumulative_ack,
    truncated_history_is_not_assigned_reused_logical_ids,
    subscription_rejects_missing_logical_history,
    consumer_identity_bytes_are_bounded,
    subscription_identity_bytes_are_bounded,
    subscription_identity_bytes_are_released,
    seek_latest_starts_after_existing_messages,
    pending_seek_rejects_close_and_unsubscribe,
    seek_worker_failure_closes_the_connection,
    shared_unsubscribe_cancels_a_rotated_seek,
    redelivery_count_increases,
     shared_seek_rotates_every_consumer_registration,
     shared_seek_waits_for_every_connection_registration,
     concurrent_shared_seeks_do_not_circular_wait,
     seek_timeout_reports_the_committed_seek,
    seek_barrier_prunes_a_departed_connection,
    seek_barrier_prunes_a_closed_consumer,
    seek_orphan_monitors_are_pruned_per_consumer,
    seek_detach_monitors_are_released_with_the_subscription,
     negative_ack_without_ids_redelivers_all_pending,
     stale_ack_deadline_does_not_block_newer_expiration,
     ack_prunes_deadline_tombstones,
     infinite_ack_timeout_does_not_queue_deadlines,
     registry_restart_closes_existing_connections,
     registry_restart_does_not_unregister_a_replacement_consumer,
     close_stops_the_registry_and_the_supervisor_restarts_it,
     sweep_delivery_budget_is_fair,
     sweep_scan_budget_is_enforced,
     sweep_expiration_budget_is_enforced,
     producer_history_is_bounded,
     producer_identity_bytes_are_bounded,
     truncated_command_frame_closes_the_connection,
     base64_partition_key_round_trips,
     flow_permits_are_capped,
     pulsar_metadata_round_trips,
     single_message_batch_payload_is_unwrapped,
     handshake_timeout_closes_a_silent_connection,
     preconnect_traffic_does_not_extend_the_handshake_deadline,
     idle_timeout_closes_an_unresponsive_connection,
     ping_resets_the_idle_deadline,
     ack_timeout_redelivers_an_unacknowledged_message,
     negative_ack_redelivers_the_requested_message,
     ack_response_error_is_structured,
     compressed_send_is_rejected_without_appending,
     key_shared_subscribe_is_rejected].

suite() -> [{timetrap, {seconds, 90}}].

init_per_suite(Config) ->
    _ = application:load(broker_storage),
    _ = application:load(broker_router),
    _ = application:load(broker_queue),
    _ = application:load(broker_subscription),
    _ = application:load(broker_event),
    _ = application:load(broker_security),
    _ = application:load(broker_retain),
    _ = application:load(broker_proto_pulsar),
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
    ok = application:set_env(broker_storage, wal,
                             case Case of
                                 T when T =:= truncated_history_is_not_assigned_reused_logical_ids;
                                        T =:= subscription_rejects_missing_logical_history ->
                                     #{require_durable_fs => false, segment_max_records => 2};
                                 _ -> #{require_durable_fs => false}
                             end),
    ok = application:set_env(broker_queue, partitions, ?N),
    ok = application:set_env(broker_router, partitions, ?N),
    ok = application:set_env(broker_subscription, data_dir, DataDir),
    ok = application:set_env(broker_retain, data_dir, DataDir),
    ok = application:set_env(broker_event, policy, pass_through),
    %% S7: Pulsar's CONNECT credential resolves against the shared
    %% broker_security identity table, so the suite needs a user to
    %% authenticate as.
    ok = application:set_env(broker_security, users,
                             [{<<"alice">>, #{password => <<"pw">>, tenant_id => <<"t1">>}},
                              {<<"carol">>, #{password => <<"pw">>, tenant_id => <<"t1">>}},
                              {<<"bob">>, #{password => <<"pw">>, tenant_id => <<"t2">>}},
                              {<<"svc">>, #{token => <<"tok">>, tenant_id => <<"t2">>}}]),
    ok = application:set_env(broker_security, acl, allow),
    %% S12-B: the admission gate's budget. Written in every case so a case that
    %% pushes it down to one cannot starve the next one.
    ok = application:set_env(broker_security, limits,
                             #{max_connections => infinity}),
    ok = application:set_env(broker_security, require_auth, []),
    ok = application:set_env(broker_proto_pulsar, advertised_host, <<"127.0.0.1">>),
    ok = application:set_env(broker_proto_pulsar, handshake_timeout_ms, 5000),
    ok = application:set_env(broker_proto_pulsar, idle_timeout_ms, 30000),
    ok = application:set_env(broker_proto_pulsar, ack_timeout_ms, 30000),
    ok = application:set_env(broker_proto_pulsar, max_producers_per_connection, 1024),
    ok = application:set_env(broker_proto_pulsar, max_producer_identity_bytes, 1048576),
    ok = application:set_env(broker_proto_pulsar, max_consumers_per_connection, 1024),
    ok = application:set_env(broker_proto_pulsar, max_consumer_identity_bytes, 1048576),
    ok = application:set_env(broker_proto_pulsar, max_subscriptions, 10000),
    ok = application:set_env(broker_proto_pulsar, max_subscription_identity_bytes, 16777216),
    ok = application:set_env(broker_proto_pulsar, max_batch_messages, 10000),
    ok = application:set_env(broker_proto_pulsar, max_flow_permits, 10000),
    ok = application:set_env(broker_proto_pulsar, delivery_budget, 256),
    SweepInterval = case Case of
                        sweep_delivery_budget_is_fair -> infinity;
                        sweep_scan_budget_is_enforced -> infinity;
                        sweep_expiration_budget_is_enforced -> infinity;
                        ack_timeout_redelivers_an_unacknowledged_message -> infinity;
                        _ -> 20
                    end,
    ok = application:set_env(broker_proto_pulsar, sweep_interval_ms, SweepInterval),
    ok = application:set_env(broker_proto_pulsar, max_deliveries_per_sweep, 1024),
    ok = application:set_env(broker_proto_pulsar, max_scanned_per_sweep, 1024),
    ok = application:set_env(broker_proto_pulsar, max_expirations_per_sweep, 1024),
    ok = application:set_env(broker_proto_pulsar, listeners,
                             [#{port => 0, ref => ?REF,
                                num_acceptors => 4, max_connections => 128}]),
    {ok, _} = application:ensure_all_started(broker_storage),
    ok = create_partitions(),
    {ok, _} = application:ensure_all_started(broker_proto_pulsar),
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
    _ = application:stop(broker_proto_pulsar),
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

connect_returns_connected(Config) ->
    C = connect(Config),
    send_simple(C, connect_fields()),
    #{type := connected, server_version := Version,
      protocol_version := Proto, max_message_size := Max} = recv(C),
    ?assertEqual(15, Proto),
    ?assert(Max > 0),
    ?assertNotEqual(<<>>, Version),
    ok.

connect_rejects_trailing_frame_bytes(Config) ->
    C = connect(Config),
    Frame = command(2, 2, connect_fields()),
    send_simple(C, <<Frame/binary, 0>>),
    ?assertEqual({error, closed}, gen_tcp:recv(C#c.s, 0, 1000)),
    ok.

partitioned_metadata_zero(Config) ->
    C = connect(Config),
    connect_ok(C),
    send_simple(C, command(21, 21, [str(1, <<"persistent://t0/ns/t">>),
                                    str(3, <<"reader">>),
                                    varint(2, 5)])),
    #{type := partitioned_metadata_response, partitions := Partitions,
      request_id := Req, error := 0} = recv(C),
    ?assertEqual(0, Partitions),
    ?assertEqual(5, Req),
    ok.

lookup_returns_broker_url(Config) ->
    C = connect(Config),
    connect_ok(C),
    send_simple(C, command(23, 23, [str(1, <<"persistent://t0/ns/t">>),
                                    varint(2, 6), varint(3, 0)])),
    #{type := lookup_response, broker_url := Url, request_id := 6,
      authoritative := true, proxy_through_service_url := false} = recv(C),
    Expected = iolist_to_binary([<<"pulsar://127.0.0.1:">>,
                                 integer_to_binary(?config(port, Config))]),
    ?assertEqual(Expected, Url),
    ok.

producer_success(Config) ->
    C = connect(Config),
    connect_ok(C),
    #{type := producer_success, request_id := 1, producer_name := Name} =
        producer(C, <<"persistent://t0/ns/t">>, 1, 1, <<"my-producer">>),
    ?assertEqual(<<"my-producer">>, Name),
    ok.

send_single_then_receipt(Config) ->
    C = connect(Config),
    connect_ok(C),
    producer(C, <<"t">>, 1, 1, <<"p">>),
    #{type := send_receipt, producer_id := 1, sequence_id := 0,
      message_id := EntryId} = send_one(C, 1, 0, <<"hello">>),
    ?assertEqual(0, EntryId),
    [Msg] = read_topic(<<"t">>),
    ?assertEqual(<<"hello">>, Msg#broker_message.payload),
    ok.

send_batch_appends_all(Config) ->
    C = connect(Config),
    connect_ok(C),
    producer(C, <<"t">>, 1, 1, <<"p">>),
    Batch = [single(<<"a">>, 0), single(<<"b">>, 1), single(<<"c">>, 2)],
    #{type := send_receipt, message_id := EntryId} =
        send_batch(C, 1, 0, 3, Batch),
    ?assertEqual(2, EntryId),
    Payloads = [M#broker_message.payload || M <- read_topic(<<"t">>)],
    ?assertEqual([<<"a">>, <<"b">>, <<"c">>], Payloads),
    ok.

subscribe_flow_delivers_in_order(Config) ->
    C = connect(Config),
    connect_ok(C),
    producer(C, <<"t">>, 1, 1, <<"p">>),
    send_one(C, 1, 0, <<"m0">>),
    send_one(C, 1, 1, <<"m1">>),
    subscribe(C, <<"t">>, <<"s">>, 10, 1, earliest),
    flow(C, 10, 10),
    {Id0, P0} = recv_message(C),
    {Id1, P1} = recv_message(C),
    ?assertEqual({0, <<"m0">>}, {Id0, P0}),
    ?assertEqual({1, <<"m1">>}, {Id1, P1}),
    ok.

consume_then_ack(Config) ->
    C = connect(Config),
    connect_ok(C),
    producer(C, <<"t">>, 1, 1, <<"p">>),
    send_one(C, 1, 0, <<"only">>),
    subscribe(C, <<"t">>, <<"s">>, 10, 1, earliest),
    flow(C, 10, 10),
    {EntryId, _} = recv_message(C),
    send_simple(C, command(10, 10, [varint(1, 10), varint(2, 0),
                                    msg(3, message_id(EntryId))])),
    %% The ACK had request_id 0 so there is no reply; poll the registry until
    %% the entry is gone from the unacked set.
    ?assertEqual(ok, wait_unacked(<<"t">>, <<"s">>)),
    ok.

ack_response_echoes_request_id(Config) ->
    C = connect(Config),
    connect_ok(C),
    producer(C, <<"t">>, 1, 1, <<"p">>),
    send_one(C, 1, 0, <<"x">>),
    subscribe(C, <<"t">>, <<"s">>, 10, 1, earliest),
    flow(C, 10, 10),
    {EntryId, _} = recv_message(C),
    send_simple(C, command(10, 10, [varint(1, 10), varint(2, 0),
                                    msg(3, message_id(EntryId)),
                                    varint(8, 77)])),
    #{type := ack_response, consumer_id := 10, request_id := 77} = recv(C),
    ok.

unknown_ack_consumer_returns_error(Config) ->
    C = connect(Config),
    connect_ok(C),
    send_simple(C, command(10, 10, [varint(1, 99), varint(8, 78)])),
    #{type := ack_response, consumer_id := 99, request_id := 78,
      error := 13} = recv(C),
    ok.

redelivery_after_consumer_close(Config) ->
    C = connect(Config),
    connect_ok(C),
    producer(C, <<"t">>, 1, 1, <<"p">>),
    send_one(C, 1, 0, <<"redeliver-me">>),
    %% Durable (field 8 defaults to 1) so the subscription survives the close.
    subscribe(C, <<"t">>, <<"s">>, 10, 1, earliest),
    flow(C, 10, 10),
    {_EntryId, Payload} = recv_message(C),
    ?assertEqual(<<"redeliver-me">>, Payload),
    %% Close without acking; the entry moves to the redelivery queue.
    send_simple(C, command(16, 16, [varint(1, 10), varint(2, 20)])),
    #{type := success, request_id := 20} = recv(C),
    subscribe(C, <<"t">>, <<"s">>, 11, 2, earliest),
    flow(C, 11, 10),
    {EntryId2, Payload2} = recv_message(C),
    ?assertEqual(<<"redeliver-me">>, Payload2),
    ?assertEqual(0, EntryId2),
    ok.

connection_close_removes_registry_consumer(Config) ->
    C = connect(Config),
    connect_ok(C),
    Topic = <<"connection.close.cleanup">>,
    subscribe(C, Topic, <<"s">>, 10, 1, earliest),
    {st, Subs, _, _, _} = sys:get_state(pulsar_subscriptions),
    Consumers = maps:get(consumers, maps:get({<<"t0">>, Topic, <<"s">>}, Subs)),
    Conn = maps:get(pid, maps:get(10, Consumers)),
    Ref = monitor(process, Conn),
    ok = gen_tcp:close(C#c.s),
    receive
        {'DOWN', Ref, process, Conn, Reason} -> ?assertEqual(normal, Reason)
    after 2000 ->
        error(connection_close_timeout)
    end,
    {st, Subs1, _, _, _} = sys:get_state(pulsar_subscriptions),
    ?assertEqual(#{}, maps:get(consumers,
                 maps:get({<<"t0">>, Topic, <<"s">>}, Subs1))),
    ?assertEqual([{<<"t0">>, Topic, <<"s">>, 0, 0, 0, 0, 0}],
                 pulsar_subscriptions:stats()),
    ok.

seek_replays_from_entry(Config) ->
    C = connect(Config),
    connect_ok(C),
    producer(C, <<"t">>, 1, 1, <<"p">>),
    [send_one(C, 1, I, <<"m", (integer_to_binary(I))/binary>>)
     || I <- [0, 1, 2]],
    subscribe(C, <<"t">>, <<"s">>, 10, 1, earliest),
    flow(C, 10, 10),
    First = [recv_message(C) || _ <- [1, 2, 3]],
    ?assertEqual([0, 1, 2], [Id || {Id, _} <- First]),
    [send_simple(C, command(10, 10, [varint(1, 10), varint(2, 0),
                                     msg(3, message_id(Id))]))
     || {Id, _} <- First],
    send_simple(C, command(28, 28, [varint(1, 10), varint(2, 30),
                                    msg(3, message_id(0))])),
    #{type := success, request_id := 30} = recv(C),
    #{type := close_consumer, consumer_id := 10} = recv(C),
    resubscribe(C, <<"t">>, <<"s">>, 10, 31),
    flow(C, 10, 10),
    Again = [recv_message(C) || _ <- [1, 2, 3]],
    ?assertEqual([0, 1, 2], [Id || {Id, _} <- Again]),
    ok.

ping_returns_pong(Config) ->
    C = connect(Config),
    connect_ok(C),
    send_simple(C, command(18, 18, [])),
    #{type := pong} = recv(C),
    ok.

get_last_message_id(Config) ->
    C = connect(Config),
    connect_ok(C),
    producer(C, <<"t">>, 1, 1, <<"p">>),
    send_one(C, 1, 0, <<"a">>),
    send_one(C, 1, 1, <<"b">>),
    subscribe(C, <<"t">>, <<"s">>, 10, 1, earliest),
    send_simple(C, command(29, 29, [varint(1, 10), varint(2, 40)])),
    #{type := last_message_id_response, request_id := 40,
      message_id := EntryId} = recv(C),
    ?assertEqual(1, EntryId),
    ok.

close_producer_success(Config) ->
    C = connect(Config),
    connect_ok(C),
    producer(C, <<"t">>, 1, 1, <<"p">>),
    send_simple(C, command(15, 15, [varint(1, 1), varint(2, 50)])),
    #{type := success, request_id := 50} = recv(C),
    ok.

unsubscribe_success(Config) ->
    C = connect(Config),
    connect_ok(C),
    subscribe(C, <<"t">>, <<"s">>, 10, 1, earliest),
    send_simple(C, command(12, 12, [varint(1, 10), varint(2, 60)])),
    #{type := success, request_id := 60} = recv(C),
    ok.

send_without_producer_errors(Config) ->
    C = connect(Config),
    connect_ok(C),
    Meta = pulsar_codec:encode_message_metadata(#{publish_time => 1,
                                                  uncompressed_size => 1}),
    Frame = pulsar_codec:encode_payload_frame(
              base_command(6, 6, [varint(1, 99), varint(2, 0), varint(3, 1)]),
              Meta, <<"z">>),
    ok = gen_tcp:send(C#c.s, Frame),
    #{type := error, error := Code} = recv(C),
    ?assertEqual(0, Code),
    ok.

%%%_* S7: the shared identity table -----------------------------------------

sasl_token_authenticates_against_the_shared_table(Config) ->
    %% Requiring a credential makes this a real assertion: without the valid
    %% token the connection would be refused rather than falling through to
    %% the anonymous path.
    application:set_env(broker_security, require_auth, [<<"pulsar">>]),
    C = connect(Config),
    send_simple(C, connect_fields(<<"token">>, <<"tok">>)),
    #{type := connected} = recv(C),
    ok.

sasl_token_with_a_wrong_secret_is_refused(Config) ->
    application:set_env(broker_security, require_auth, [<<"pulsar">>]),
    C = connect(Config),
    send_simple(C, connect_fields(<<"token">>, <<"wrong">>)),
    %% The connection is dropped, so the read fails rather than returning a
    %% CONNECTED.
    ?assertError(_, recv(C)),
    ok.

sasl_plain_authenticates_against_the_shared_table(Config) ->
    application:set_env(broker_security, require_auth, [<<"pulsar">>]),
    C = connect(Config),
    send_simple(C, connect_fields(<<"plain">>, <<0, "alice", 0, "pw">>)),
    #{type := connected} = recv(C),
    ok.

required_connect_blocks_commands_before_authentication(Config) ->
    ok = application:set_env(broker_security, require_auth, [<<"pulsar">>]),
    C = connect(Config),
    #{type := error, request_id := 51, error := 3} =
        metadata_request(C, <<"secret">>, 51),
    #{type := error, request_id := 52, error := 3} =
        subscribe_request(C, <<"secret">>, 10, 52),
    ?assertEqual([], pulsar_subscriptions:stats()),
    ok.

%%%_* docs/security.md §4: the ACL gate on the send path ---------------------
%% Before this a SASL-authenticated producer could publish to any topic: the
%% send path ran the event policy but never broker_security:authorize/2. Under
%% a rule list with no matching allow rule a send must now be refused with
%% Pulsar's own authorization-failure code 4 (AuthorizationError) for that
%% message's sequence id, and nothing appended. The positive control (a topic
%% the rule allows) proves the gate is not refusing everybody.

%% An SASL-authenticated connection (alice, tenant t1). require_auth is left at
%% its default [] so the anonymous CONNECT path stays available to other cases;
%% presenting credentials is what makes this connection authenticated.
authed_connect(Config) ->
    authed_connect(Config, <<"alice">>).

authed_connect(Config, User) ->
    C = connect(Config),
    send_simple(C, connect_fields(<<"plain">>, <<0, User/binary, 0, "pw">>)),
    #{type := connected} = recv(C),
    C.

%% MQ-17 #10: a revocation must act on the sessions that are live *now*, not
%% only refuse the next CONNECT. Pulsar registers each authenticated session
%% under its principal and evicts it on revoke (stop, socket closed).
a_revoked_principal_live_pulsar_session_is_evicted(Config) ->
    ok = broker_security:clear_revocation(<<"alice">>),
    C = authed_connect(Config, <<"alice">>),
    ok = broker_security:revoke(<<"alice">>, undefined),
    case gen_tcp:recv(C#c.s, 0, 5000) of
        {error, closed} -> ok;
        {error, econnreset} -> ok;
        Other -> ct:fail({expected_close, Other})
    end,
    ok = broker_security:clear_revocation(<<"alice">>).

%% The negative control: an anonymous session carries no principal, is never
%% indexed, and therefore must survive a revocation of some other identity.
a_revoked_principal_anonymous_pulsar_session_survives(Config) ->
    ok = broker_security:clear_revocation(<<"alice">>),
    C = connect(Config),
    ok = connect_ok(C),
    ok = broker_security:revoke(<<"alice">>, undefined),
    send_simple(C, command(18, 18, [])),
    #{type := pong} = recv(C),
    gen_tcp:close(C#c.s),
    ok = broker_security:clear_revocation(<<"alice">>).

acl_denies_a_send_outside_the_rule(Config) ->
    ok = application:set_env(broker_security, acl,
                             [#{effect => allow,
                                principal => <<"alice">>,
                                action => publish,
                                %% The destination a Pulsar message is stored
                                %% and fetched under is `pulsar/<topic>' (see
                                %% `pulsar_conn:destination/1'); an ACL pattern
                                %% matches that same form exactly.
                                pattern => <<"pulsar/persistent://t0/ns/ok">>},
                              #{effect => allow,
                                principal => <<"alice">>,
                                action => publish,
                                pattern => <<"pulsar/persistent://t0/ns/deny">>}]),
    C = authed_connect(Config),
    #{type := producer_success} =
        producer(C, <<"persistent://t0/ns/deny">>, 1, 1, <<"p-deny">>),
    ok = application:set_env(broker_security, acl, deny),
    #{type := error, request_id := 7, error := 4} = send_one(C, 1, 7, <<"x">>),
    ok.

acl_allows_a_send_inside_the_rule(Config) ->
    ok = application:set_env(broker_security, acl,
                             [#{effect => allow,
                                principal => <<"alice">>,
                                action => publish,
                                pattern => <<"pulsar/persistent://t0/ns/ok">>}]),
    C = authed_connect(Config),
    #{type := producer_success} =
        producer(C, <<"persistent://t0/ns/ok">>, 1, 1, <<"p-ok">>),
    %% Exact destination match; a send receipt proves the message was appended,
    %% not silently dropped.
    #{type := send_receipt, producer_id := 1, sequence_id := 0} =
        send_one(C, 1, 0, <<"x">>),
    ok.

%%%_* ADR-036: read-side tenant isolation ------------------------------------

interleaved_tenants_keep_shared_entry_ids_and_subscription_state(Config) ->
    A = authed_connect(Config, <<"alice">>),
    B = authed_connect(Config, <<"bob">>),
    Topic = <<"shared.offsets">>,
    Other = <<"other.offsets">>,
    setup_producer(A, Topic, 1),
    setup_producer(B, Topic, 1),
    setup_producer(B, Other, 2),
    [begin #{type := send_receipt, message_id := Expected} =
               send_one(C, Producer, Seq, Payload),
           ?assertEqual(Expected, Seq)
     end || {C, Producer, Seq, Payload} <-
                [{A, 1, 0, <<"a0">>}, {B, 1, 1, <<"b1">>},
                 {B, 2, 0, <<"other0">>}, {A, 1, 2, <<"a2">>},
                 {B, 1, 3, <<"b3">>}]],
    %% Same subscription and consumer id in both tenants are distinct registry
    %% entities, with independent flow permits and delivery cursors.
    subscribe(A, Topic, <<"same-sub">>, 10, 1, earliest),
    subscribe(B, Topic, <<"same-sub">>, 10, 1, earliest),
    flow(A, 10, 10),
    flow(B, 10, 10),
    ?assertEqual([{0, <<"a0">>}, {2, <<"a2">>}],
                 [recv_message(A) || _ <- [1, 2]]),
    ?assertEqual([{1, <<"b1">>}, {3, <<"b3">>}],
                 [recv_message(B) || _ <- [1, 2]]),
    subscribe(A, Other, <<"other-sub">>, 11, 2, earliest),
    flow(A, 11, 1),
    assert_no_message(A),
    ?assertEqual([{3, 6, 1, 2}, {4, 6, 1, 2}],
                 lists:sort([{Next, Scan, Consumers, Unacked}
                             || {_Tenant, T, <<"same-sub">>, Consumers,
                                 Next, Scan, Unacked, _} <- pulsar_subscriptions:stats(),
                                T =:= Topic])),
    %% Physical Abs includes Other's record; logical B does not.
    {ok, Page, _} = broker_queue:read_from(?PARTITION, 0, 16),
    {Abs, #broker_message{tenant_id = <<"t2">>, destination = OtherDest}} =
        hd([{O, M} || {O, #broker_message{destination = D} = M} <- Page,
                       D =:= <<"pulsar/", Other/binary>>]),
    ?assertEqual(<<"pulsar/", Other/binary>>, OtherDest),
    ?assert(Abs >= 1),
    ok.

offset_holes_empty_visible_tail_and_tenant_filtered_last_id(Config) ->
    A = authed_connect(Config, <<"alice">>),
    B = authed_connect(Config, <<"bob">>),
    Topic = <<"holes.tail">>,
    setup_producer(A, Topic, 1),
    setup_producer(B, Topic, 1),
    [begin #{type := send_receipt} = send_one(C, 1, Seq, Payload)
     end || {C, Seq, Payload} <- [{A, 0, <<"a">>}, {B, 1, <<"b">>},
                                  {B, 2, <<"b2">>}]],
    subscribe(A, Topic, <<"s">>, 10, 1, earliest),
    flow(A, 10, 10),
    ?assertEqual({0, <<"a">>}, recv_message(A)),
    assert_no_message(A),
    ?assertEqual(0, last_message_id(A, 10, 40)),
    subscribe(B, Topic, <<"s">>, 10, 1, earliest),
    flow(B, 10, 10),
    ?assertEqual([{1, <<"b">>}, {2, <<"b2">>}],
                 [recv_message(B) || _ <- [1, 2]]),
    ?assertEqual(2, last_message_id(B, 10, 41)),
    %% A new Alice record receives shared B=3, not tenant-relative B=1.
    #{type := send_receipt, message_id := 3} = send_one(A, 1, 3, <<"a3">>),
    ok.

cross_tenant_ack_and_seek_cannot_touch_the_other_subscription(Config) ->
    A = authed_connect(Config, <<"alice">>),
    B = authed_connect(Config, <<"bob">>),
    Topic = <<"cross.state">>,
    setup_producer(A, Topic, 1),
    setup_producer(B, Topic, 1),
    send_one(A, 1, 0, <<"a0">>),
    send_one(B, 1, 1, <<"b1">>),
    subscribe(A, Topic, <<"same-sub">>, 10, 1, earliest),
    subscribe(B, Topic, <<"same-sub">>, 10, 1, earliest),
    flow(A, 10, 1),
    flow(B, 10, 1),
    ?assertEqual({0, <<"a0">>}, recv_message(A)),
    ?assertEqual({1, <<"b1">>}, recv_message(B)),
    ack(A, 10, 0),
    %% Forging Alice's entry id on Bob's consumer cannot clear Bob's unacked
    %% state, even though the subscription and consumer ids are identical.
    ack(B, 10, 0),
    ?assertEqual(ok, test_ack(
                       <<"t1">>, Topic, <<"same-sub">>, 10, cumulative, [1])),
    ?assertEqual(1, wait_unacked(<<"t2">>, Topic, <<"same-sub">>, 1)),
    %% Bob's seek replays only Bob's B=1 and leaves Alice's B=0 cursor alone.
    seek(B, 10, 0, 30),
    resubscribe(B, Topic, <<"same-sub">>, 10, 31),
    flow(B, 10, 1),
    ?assertEqual({1, <<"b1">>}, recv_message(B)),
    flow(A, 10, 1),
    assert_no_message(A),
    ?assertEqual(0, wait_unacked(<<"t1">>, Topic, <<"same-sub">>, 0)),
    ok.

mqtt_produced_records_are_visible_only_to_their_tenant(Config) ->
    {ok, _} = application:ensure_all_started(broker_proto_mqtt),
    {MA, #connack{return_code = 0}} = mqtt_open(#{client_id => <<"mqtt-a">>,
                                                 username => <<"alice">>, password => <<"pw">>}),
    {MB, #connack{return_code = 0}} = mqtt_open(#{client_id => <<"mqtt-b">>,
                                                 username => <<"bob">>, password => <<"pw">>}),
    Topic = <<"pulsar/mqtt.bridge">>,
    mqtt_publish(MA, 1, Topic, <<"from-mqtt-a">>, 1),
    mqtt_publish(MB, 2, Topic, <<"from-mqtt-b">>, 1),
    #puback{packet_id = 1} = mqtt_recv(maps:get(sock, MA)),
    #puback{packet_id = 2} = mqtt_recv(maps:get(sock, MB)),
    A = authed_connect(Config, <<"alice">>),
    B = authed_connect(Config, <<"bob">>),
    subscribe(A, <<"mqtt.bridge">>, <<"s">>, 10, 1, earliest),
    subscribe(B, <<"mqtt.bridge">>, <<"s">>, 10, 1, earliest),
    flow(A, 10, 1),
    flow(B, 10, 1),
    {AOffset, APayload} = recv_message(A),
    {BOffset, BPayload} = recv_message(B),
    ?assertEqual([0, 1], lists:sort([AOffset, BOffset])),
    ?assertEqual(<<"from-mqtt-a">>, APayload),
    ?assertEqual(<<"from-mqtt-b">>, BPayload),
    assert_no_message(A),
    assert_no_message(B),
    ?assertEqual({ok, normal}, mqtt_close(MA)),
    ?assertEqual({ok, normal}, mqtt_close(MB)),
    ok.

forged_tenant_properties_cannot_change_record_ownership(Config) ->
    A = authed_connect(Config, <<"alice">>),
    B = authed_connect(Config, <<"bob">>),
    Topic = <<"forged.properties">>,
    setup_producer(A, Topic, 1),
    setup_producer(B, Topic, 1),
    Meta = pulsar_codec:encode_message_metadata(
             #{producer_name => <<"p">>, publish_time => 1,
               uncompressed_size => 10,
               properties => [{<<"tenant_id">>, <<"t2">>},
                              {<<"principal">>, <<"bob">>}]}),
    Frame = pulsar_codec:encode_payload_frame(
              base_command(6, 6, [varint(1, 1), varint(2, 0), varint(3, 1)]),
              Meta, <<"owned-by-a">>),
    send_simple(A, Frame),
    #{type := send_receipt, message_id := 0} = recv(A),
    subscribe(A, Topic, <<"s">>, 10, 1, earliest),
    subscribe(B, Topic, <<"s">>, 10, 1, earliest),
    flow(A, 10, 1),
    flow(B, 10, 1),
    ?assertEqual({0, <<"owned-by-a">>}, recv_message(A)),
    assert_no_message(B),
    ?assertEqual(-1, last_message_id(B, 10, 40)),
    ok.

consume_acl_denial_has_no_data_last_id_or_metadata_side_channel(Config) ->
    Writer = authed_connect(Config, <<"alice">>),
    Topic = <<"acl.secret">>,
    setup_producer(Writer, Topic, 1),
    #{type := send_receipt} = send_one(Writer, 1, 0, <<"secret">>),
    ok = application:set_env(broker_security, acl,
                             [#{effect => allow, principal => <<"alice">>,
                                action => publish, pattern => <<"pulsar/acl.secret">>},
                              #{effect => allow, principal => <<"carol">>,
                                action => subscribe, pattern => <<"pulsar/acl.secret">>}]),
    Denied = authed_connect(Config, <<"bob">>),
    #{type := error, request_id := 51, error := 4} =
        metadata_request(Denied, Topic, 51),
    #{type := error, request_id := 52, error := 4} =
        lookup_request(Denied, Topic, 52),
    #{type := error, request_id := 53, error := 4} =
        subscribe_request(Denied, Topic, 10, 53),
    %% No consumer was registered, so even a forged last-id request reveals only
    %% the constant "unknown consumer" answer and never a count.
    send_simple(Denied, command(29, 29, [varint(1, 10), varint(2, 54)])),
    #{type := last_message_id_response, request_id := 54, message_id := -1} = recv(Denied),
    ?assertEqual([], [Sub || {T, _Topic, Sub, _C, _N, _Scan, _U, _R} <-
                          pulsar_subscriptions:stats(),
                         T =:= <<"t2">>, Sub =:= <<"s">>]),
    %% Positive control: another principal in the owner tenant can consume it.
    Owner = authed_connect(Config, <<"carol">>),
    subscribe(Owner, Topic, <<"s">>, 10, 1, earliest),
    flow(Owner, 10, 1),
    ?assertEqual({0, <<"secret">>}, recv_message(Owner)),
    ok = application:set_env(broker_security, acl,
                             [#{effect => allow, principal => <<"alice">>,
                                action => publish, pattern => <<"pulsar/acl.secret">>}]),
    flow(Owner, 10, 1),
    assert_no_message(Owner),
    ?assertEqual(-1, last_message_id(Owner, 10, 55)),
    ok.

empty_scan_pages_advance_past_foreign_destinations(Config) ->
    A = authed_connect(Config, <<"alice">>),
    Topic = <<"scan.pages">>,
    Other = <<"pulsar/other.scan.pages">>,
    lists:foreach(fun(_) -> seed_message(Other, <<"t2">>, <<"foreign">>) end,
                  lists:seq(1, 70)),
    setup_producer(A, Topic, 1),
    #{type := send_receipt, message_id := 0} = send_one(A, 1, 0, <<"alice">>),
    subscribe(A, Topic, <<"s">>, 10, 1, earliest),
    flow(A, 10, 1),
    ?assertEqual({0, <<"alice">>}, recv_message(A)),
    ok.

latest_initial_position_uses_the_shared_watermark(Config) ->
    A = authed_connect(Config, <<"alice">>),
    B = authed_connect(Config, <<"bob">>),
    Topic = <<"latest.shared">>,
    setup_producer(A, Topic, 1),
    setup_producer(B, Topic, 1),
    [begin #{type := send_receipt, message_id := Expected} =
               send_one(C, 1, Seq, Payload),
           ?assertEqual(Expected, Seq)
     end || {C, Seq, Payload} <- [{A, 0, <<"a0">>}, {B, 1, <<"b1">>},
                                  {A, 2, <<"a2">>}, {B, 3, <<"b3">>}]],
    subscribe(A, Topic, <<"s">>, 10, 1, latest),
    subscribe(B, Topic, <<"s">>, 10, 1, latest),
    flow(A, 10, 10),
    flow(B, 10, 10),
    assert_no_message(A),
    assert_no_message(B),
    #{type := send_receipt, message_id := 4} = send_one(A, 1, 4, <<"a4">>),
    ?assertEqual({4, <<"a4">>}, recv_message(A)),
    assert_no_message(B),
    ok.

a_consumer_id_cannot_alias_another_topic(Config) ->
    C = authed_connect(Config),
    #{type := success} = subscribe_request(C, <<"first">>, 10, 1),
    #{type := error, request_id := 2, error := 5} =
        subscribe_request(C, <<"second">>, 10, 2),
    ?assertMatch([{<<"t1">>, <<"first">>, <<"s">>, 1, 0, _, 0, 0}],
                 lists:sort(pulsar_subscriptions:stats())),
    ok.

a_consumer_id_cannot_collide_across_connections(Config) ->
    A = authed_connect(Config),
    B = authed_connect(Config),
    Topic = <<"consumer.collision">>,
    Shared = command(4, 4, [str(1, Topic), str(2, <<"s">>),
                            varint(3, 1), varint(4, 10), varint(5, 1)]),
    send_simple(A, Shared),
    #{type := success} = recv(A),
    send_simple(B, Shared),
    #{type := error, request_id := 1, error := 5} = recv(B),
    ?assertMatch([{<<"t1">>, Topic, <<"s">>, 1, 0, _, 0, 0}],
                 lists:sort(pulsar_subscriptions:stats())),
    ok.

a_second_connect_cannot_change_the_authenticated_identity(Config) ->
    A = authed_connect(Config),
    Topic = <<"identity.stable">>,
    subscribe(A, Topic, <<"s">>, 10, 1, earliest),
    send_simple(A, connect_fields(<<"plain">>, <<0, "bob", 0, "pw">>)),
    #{type := error, error := 3} = recv(A),
    ?assertMatch([{<<"t1">>, Topic, <<"s">>, 1, 0, _, 0, 0}],
                 lists:sort(pulsar_subscriptions:stats())),
    ok.

revoked_while_queued_subscribe_has_no_registry_state(Config) ->
    Topic = <<"subscribe.revoke.queued">>,
    allow_consume(Topic),
    Reader = authed_connect(Config),
    Registry = whereis(pulsar_subscriptions),
    Subscribe = command(4, 4, [str(1, Topic), str(2, <<"s">>),
                               varint(3, 0), varint(4, 10), varint(5, 71)]),
    Predicate = fun({'$gen_call', _, Request}) ->
                        case tuple_to_list(Request) of
                            [subscribe, Tenant, QueuedTopic, Sub | _] ->
                                Tenant =:= <<"t1">> andalso
                                QueuedTopic =:= Topic andalso Sub =:= <<"s">>;
                            _ -> false
                        end;
                   (_) -> false
                end,
    ok = queue_revoked_operation(Reader, Registry, Subscribe, Predicate),
    #{type := error, request_id := 71, error := 4} = recv(Reader),
    ?assertEqual([], pulsar_subscriptions:stats()),
    ok.

revoked_while_queued_seek_preserves_subscription_state(Config) ->
    Topic = <<"seek.revoke.queued">>,
    ok = seed_message(<<"pulsar/", Topic/binary>>, <<"t1">>, <<"pending">>),
    allow_consume(Topic),
    Reader = authed_connect(Config),
    subscribe(Reader, Topic, <<"s">>, 10, 1, earliest),
    flow(Reader, 10, 1),
    ?assertEqual({0, <<"pending">>}, recv_message(Reader)),
    Before = lists:sort(pulsar_subscriptions:stats()),
    Registry = whereis(pulsar_subscriptions),
    Seek = command(28, 28, [varint(1, 10), varint(2, 72),
                            msg(3, message_id(0))]),
    Predicate = fun({'$gen_call', _, Request}) ->
                        case tuple_to_list(Request) of
                            [seek, Tenant, QueuedTopic, Sub | _] ->
                                Tenant =:= <<"t1">> andalso
                                QueuedTopic =:= Topic andalso Sub =:= <<"s">>;
                            _ -> false
                        end;
                   (_) -> false
                end,
    ok = queue_revoked_operation(Reader, Registry, Seek, Predicate),
    #{type := error, request_id := 72, error := 4} = recv(Reader),
    ?assertEqual(Before, lists:sort(pulsar_subscriptions:stats())),
    ok.

revoked_while_queued_flow_preserves_permits_and_cursor(Config) ->
    Topic = <<"flow.revoke.queued">>,
    ok = seed_message(<<"pulsar/", Topic/binary>>, <<"t1">>, <<"pending">>),
    allow_consume(Topic),
    Reader = authed_connect(Config),
    subscribe(Reader, Topic, <<"s">>, 10, 1, earliest),
    Registry = whereis(pulsar_subscriptions),
    Before = sys:get_state(Registry),
    Flow = command(11, 11, [varint(1, 10), varint(2, 1)]),
    Predicate = fun({'$gen_call', _, Request}) ->
                        case tuple_to_list(Request) of
                            [flow, Tenant, QueuedTopic, Sub | _] ->
                                Tenant =:= <<"t1">> andalso
                                QueuedTopic =:= Topic andalso Sub =:= <<"s">>;
                            _ -> false
                        end;
                   (_) -> false
                end,
    ok = queue_revoked_operation(Reader, Registry, Flow, Predicate),
    %% FLOW has no response. Ping proves the queued registry call completed;
    %% comparing the full registry state then proves no permit or cursor moved.
    send_simple(Reader, command(18, 18, [])),
    #{type := pong} = recv(Reader),
    {st, BeforeSubs, _, _, _} = Before,
    {st, AfterSubs, _, _, _} = sys:get_state(Registry),
    ?assertEqual(BeforeSubs, AfterSubs),
    allow_consume(Topic),
    flow(Reader, 10, 1),
    ?assertEqual({0, <<"pending">>}, recv_message(Reader)),
    ok.

revoked_delivery_acl_does_not_consume_cursor_or_permits(Config) ->
    Writer = authed_connect(Config),
    Topic = <<"delivery.revoke">>,
    setup_producer(Writer, Topic, 1),
    ok = application:set_env(broker_security, acl,
                             [#{effect => allow, principal => <<"alice">>,
                                action => subscribe, pattern => <<"pulsar/delivery.revoke">>},
                              #{effect => allow, principal => <<"alice">>,
                                action => publish, pattern => <<"pulsar/delivery.revoke">>}]),
    Reader = authed_connect(Config),
    subscribe(Reader, Topic, <<"s">>, 10, 1, earliest),
    flow(Reader, 10, 1),
    send_simple(Reader, command(18, 18, [])),
    #{type := pong} = recv(Reader),
    ok = application:set_env(broker_security, acl,
                             [#{effect => allow, principal => <<"alice">>,
                                action => publish, pattern => <<"pulsar/delivery.revoke">>}]),
    #{type := send_receipt} = send_one(Writer, 1, 0, <<"pending">>),
    assert_no_message(Reader),
    ?assertEqual([{<<"t1">>, Topic, <<"s">>, 1, 0, 0, 0, 0}],
                 lists:sort(pulsar_subscriptions:stats())),
    ok = application:set_env(broker_security, acl,
                             [#{effect => allow, principal => <<"alice">>,
                                action => subscribe, pattern => <<"pulsar/delivery.revoke">>}]),
    flow(Reader, 10, 0),
    ?assertEqual({0, <<"pending">>}, recv_message(Reader)),
    ok.

reused_consumer_id_rejects_a_stale_delivery(Config) ->
    C = authed_connect(Config),
    TopicA = <<"consumer.reuse.a">>,
    TopicB = <<"consumer.reuse.b">>,
    allow_consume(TopicA),
    subscribe(C, TopicA, <<"s">>, 10, 1, earliest),
    Registry = whereis(pulsar_subscriptions),
    {st, Subs, _, _, _} = sys:get_state(Registry),
    S = maps:get({<<"t1">>, TopicA, <<"s">>}, Subs),
    #{ref := OldRegistration} = maps:get(10, maps:get(consumers, S)),
    send_simple(C, command(16, 16, [varint(1, 10), varint(2, 70)])),
    #{type := success, request_id := 70} = recv(C),
    allow_consume(TopicB),
    subscribe(C, TopicB, <<"s">>, 10, 2, earliest),
    ConnPid = connection_pid(pulsar_conn),
    Msg = #broker_message{message_id = <<"stale">>, tenant_id = <<"t1">>,
                         destination = <<"pulsar/", TopicA/binary>>,
                         partition_id = 0, payload = <<"stale">>,
                         payload_encoding = raw, headers = #{}, proto_meta = #{},
                         persistence = durable, reliability = sync,
                         created_at = 1},
    ConnPid ! {pulsar_deliver, 10, 0, Msg},
    ConnPid ! {pulsar_deliver, 10, TopicA, <<"s">>, OldRegistration, 0, Msg, 0},
    assert_no_message(C),
    ok.

queued_authorized_delivery_survives_later_acl_revocation(Config) ->
    Topic = <<"delivery.queued-revocation">>,
    ok = seed_message(<<"pulsar/", Topic/binary>>, <<"t1">>, <<"reserved">>),
    allow_consume(Topic),
    Reader = authed_connect(Config),
    subscribe(Reader, Topic, <<"s">>, 10, 1, earliest),
    ConnPid = connection_pid(pulsar_conn),
    ok = sys:suspend(ConnPid),
    ok = test_flow(<<"t1">>, Topic, <<"s">>, 10, 1),
    ok = application:set_env(broker_security, acl, deny),
    ok = sys:resume(ConnPid),
    ?assertEqual({0, <<"reserved">>}, recv_message(Reader)),
    ok.

revoked_ack_preserves_unacked_state(Config) ->
    Topic = <<"ack.revoke">>,
    ok = seed_message(<<"pulsar/", Topic/binary>>, <<"t1">>, <<"pending">>),
    allow_consume(Topic),
    Reader = authed_connect(Config),
    subscribe(Reader, Topic, <<"s">>, 10, 1, earliest),
    flow(Reader, 10, 1),
    ?assertEqual({0, <<"pending">>}, recv_message(Reader)),
    Before = lists:sort(pulsar_subscriptions:stats()),
    ok = application:set_env(broker_security, acl, deny),
    send_simple(Reader, command(10, 10, [varint(1, 10), varint(2, 0),
                                        msg(3, message_id(0)), varint(8, 73)])),
    #{type := ack_response, consumer_id := 10, request_id := 73,
      error := 4, message := <<"ack rejected">>} = recv(Reader),
    ?assertEqual(Before, lists:sort(pulsar_subscriptions:stats())),
    ok.

delivery_recheck_rolls_back_scan_progress(_Config) ->
    Topic = <<"delivery.recheck">>,
    Destination = <<"pulsar/", Topic/binary>>,
    ok = seed_message(Destination, <<"t1">>, <<"pending">>),
    Checks = ets:new(delivery_checks, [public]),
    true = ets:insert(Checks, [{checks, 0}, {allowed, false}]),
    Authorize = fun() ->
                       N = ets:update_counter(Checks, checks, 1),
                       %% Boundary and pump preflight allow; the delivery
                       %% recheck denies so scan/index advancement must roll back.
                       N =< 2 orelse ets:lookup(Checks, allowed) =:= [{allowed, true}]
               end,
    {ok, _} = pulsar_subscriptions:subscribe(<<"t1">>, Topic, <<"s">>, shared,
                                        10, self(), true, earliest, Authorize),
    ok = test_flow(<<"t1">>, Topic, <<"s">>, 10, 1),
    %% The preflight allows, the delivery recheck denies, and there is no other
    %% candidate: the record's scan/index advancement must be rolled back.
    ?assertEqual([{<<"t1">>, Topic, <<"s">>, 1, 0, 0, 0, 0}],
                 lists:sort(pulsar_subscriptions:stats())),
    true = ets:insert(Checks, {allowed, true}),
    ok = test_flow(<<"t1">>, Topic, <<"s">>, 10, 0),
    receive
        {pulsar_deliver, 10, _, _, _, 0, #broker_message{payload = <<"pending">>}, 0} -> ok
    after 1000 ->
        exit(delivery_not_recovered)
    end,
    ok = test_close_consumer(<<"t1">>, Topic, <<"s">>, 10),
    ok.

denied_consumer_does_not_starve_a_later_permitted_consumer(_Config) ->
    Topic = <<"delivery.fallback">>,
    Destination = <<"pulsar/", Topic/binary>>,
    Flags = ets:new(delivery_flags, [public]),
    true = ets:insert(Flags, [{allow_10, false}, {checks_10, 0}]),
    %% Allow subscribe, the mutation boundary and pump preflight; deny the
    %% delivery recheck, then deny later preflights. This exercises
    %% candidate-tail fallback without retrying consumer 10 in a loop, and
    %% leaves its permit untouched.
    Denied = fun() ->
                     case ets:lookup(Flags, allow_10) of
                         [{allow_10, true}] -> true;
                         _ ->
                             N = ets:update_counter(Flags, checks_10, 1),
                             N =< 3 orelse N =:= 7
                     end
             end,
    Allowed = fun() -> true end,
    ok = seed_message(Destination, <<"t1">>, <<"first">>),
    {ok, _} = pulsar_subscriptions:subscribe(<<"t1">>, Topic, <<"s">>, shared,
                                        10, self(), true, earliest, Denied),
    {ok, _} = pulsar_subscriptions:subscribe(<<"t1">>, Topic, <<"s">>, shared,
                                        20, self(), true, earliest, Allowed),
    ok = test_flow(<<"t1">>, Topic, <<"s">>, 10, 1),
    ok = test_flow(<<"t1">>, Topic, <<"s">>, 20, 1),
    receive
        {pulsar_deliver, 20, _, _, _, 0, #broker_message{payload = <<"first">>}, 0} -> ok
    after 1000 ->
        exit(later_consumer_starved)
    end,
    ?assertEqual([{<<"t1">>, Topic, <<"s">>, 2, 1, 2, 1, 0}],
                 lists:sort(pulsar_subscriptions:stats())),
    %% Consumer 10 was denied, not consumed: its original permit is still
    %% available without another FLOW once its authorization is restored.
    true = ets:insert(Flags, {allow_10, true}),
    ok = seed_message(Destination, <<"t1">>, <<"second">>),
    ok = test_flow(<<"t1">>, Topic, <<"s">>, 10, 0),
    receive
        {pulsar_deliver, 10, _, _, _, 1, #broker_message{payload = <<"second">>}, 0} -> ok
    after 1000 ->
        exit(denied_consumer_permit_was_consumed)
    end,
    ?assertEqual([{<<"t1">>, Topic, <<"s">>, 2, 2, 3, 2, 0}],
                 lists:sort(pulsar_subscriptions:stats())),
    ok = test_close_consumer(<<"t1">>, Topic, <<"s">>, 10),
    ok = test_close_consumer(<<"t1">>, Topic, <<"s">>, 20),
    ok.

denied_consumer_does_not_starve_redelivery_for_a_later_consumer(_Config) ->
    Topic = <<"redelivery.fallback">>,
    Destination = <<"pulsar/", Topic/binary>>,
    Flags = ets:new(redelivery_flags, [public]),
    true = ets:insert(Flags, [{allow_10, false}, {checks_10, 0}]),
    %% Subscribe and the initial flow use the boundary/preflight checks. The
    %% zero-permit redelivery flow allows its boundary and preflight but rejects
    %% the delivery recheck, so the lowest-id consumer falls through to 30.
    Denied = fun() ->
                     case ets:lookup(Flags, allow_10) of
                         [{allow_10, true}] -> true;
                         _ ->
                             N = ets:update_counter(Flags, checks_10, 1),
                             N =< 6
                     end
             end,
    Allowed = fun() -> true end,
    ok = seed_message(Destination, <<"t1">>, <<"redeliver">>),
    {ok, _} = pulsar_subscriptions:subscribe(<<"t1">>, Topic, <<"s">>, shared,
                                        20, self(), true, earliest, Allowed),
    ok = test_flow(<<"t1">>, Topic, <<"s">>, 20, 1),
    receive
        {pulsar_deliver, 20, _, _, _, 0, #broker_message{payload = <<"redeliver">>}, 0} -> ok
    after 1000 ->
        exit(initial_delivery_failed)
    end,
    {ok, _} = pulsar_subscriptions:subscribe(<<"t1">>, Topic, <<"s">>, shared,
                                        10, self(), true, earliest, Denied),
    {ok, _} = pulsar_subscriptions:subscribe(<<"t1">>, Topic, <<"s">>, shared,
                                        30, self(), true, earliest, Allowed),
    ok = test_flow(<<"t1">>, Topic, <<"s">>, 10, 1),
    ok = test_flow(<<"t1">>, Topic, <<"s">>, 30, 1),
    ok = test_close_consumer(<<"t1">>, Topic, <<"s">>, 20),
    %% The denied lowest id must not pin the pending redelivery ahead of 30.
    ok = test_flow(<<"t1">>, Topic, <<"s">>, 10, 0),
    receive
        {pulsar_deliver, 30, _, _, _, 0, #broker_message{payload = <<"redeliver">>}, 1} -> ok
    after 1000 ->
        exit(later_redelivery_starved)
    end,
    ?assertEqual([{<<"t1">>, Topic, <<"s">>, 2, 1, 2, 1, 0}],
                 lists:sort(pulsar_subscriptions:stats())),
    %% Redelivery authorization denial also leaves consumer 10's permit intact.
    true = ets:insert(Flags, {allow_10, true}),
    ok = seed_message(Destination, <<"t1">>, <<"after-redelivery">>),
    ok = test_flow(<<"t1">>, Topic, <<"s">>, 10, 0),
    receive
        {pulsar_deliver, 10, _, _, _, 1, #broker_message{payload = <<"after-redelivery">>}, 0} -> ok
    after 1000 ->
        exit(redelivery_denial_consumed_permit)
    end,
    ok = test_close_consumer(<<"t1">>, Topic, <<"s">>, 10),
    ok = test_close_consumer(<<"t1">>, Topic, <<"s">>, 30),
    ok.

restart_preserves_compound_filtering_and_offset_holes(Config) ->
    A = authed_connect(Config, <<"alice">>),
    B = authed_connect(Config, <<"bob">>),
    Topic = <<"restart.holes">>,
    setup_producer(A, Topic, 1),
    setup_producer(B, Topic, 1),
    [begin #{type := send_receipt, message_id := Expected} =
               send_one(C, 1, Seq, Payload),
           ?assertEqual(Expected, Seq)
     end || {C, Seq, Payload} <- [{A, 0, <<"a0">>}, {B, 1, <<"b1">>},
                                  {B, 2, <<"b2">>}]],
    Config1 = restart_storage(Config),
    A2 = authed_connect(Config1, <<"alice">>),
    B2 = authed_connect(Config1, <<"bob">>),
    subscribe(A2, Topic, <<"s">>, 10, 1, earliest),
    subscribe(B2, Topic, <<"s">>, 10, 1, earliest),
    flow(A2, 10, 10),
    flow(B2, 10, 10),
    ?assertEqual([{0, <<"a0">>}], [recv_message(A2)]),
    ?assertEqual([{1, <<"b1">>}, {2, <<"b2">>}], [recv_message(B2) || _ <- [1, 2]]),
    ok.

duplicate_producer_sequence_replays_the_original_receipt(Config) ->
    C = connect(Config),
    connect_ok(C),
    producer(C, <<"dedup">>, 1, 1, <<"p">>),
    First = send_one(C, 1, 7, <<"original">>),
    Duplicate = send_one(C, 1, 7, <<"duplicate">>),
    ?assertEqual(First, Duplicate),
    ?assertEqual([<<"original">>],
                 [M#broker_message.payload || M <- read_topic(<<"dedup">>)]),
    ok.

older_duplicate_sequence_keeps_its_original_entry_id(Config) ->
    C = connect(Config),
    connect_ok(C),
    Topic = <<"dedup.older">>,
    producer(C, Topic, 1, 1, <<"p">>),
    First = send_one(C, 1, 0, <<"zero">>),
    Second = send_one(C, 1, 1, <<"one">>),
    ?assertEqual(0, maps:get(message_id, First)),
    ?assertEqual(1, maps:get(message_id, Second)),
    ?assertEqual(First#{producer_id := 1, sequence_id := 0},
                 send_one(C, 1, 0, <<"duplicate-zero">>)),
    ?assertEqual([<<"zero">>, <<"one">>],
                 [M#broker_message.payload || M <- read_topic(Topic)]),
    ok.

evicted_duplicate_sequence_does_not_fabricate_a_receipt(Config) ->
    C = connect(Config),
    connect_ok(C),
    Topic = <<"dedup.evicted">>,
    producer(C, Topic, 1, 1, <<"p">>),
    [send_one(C, 1, Seq, <<"m">>) || Seq <- lists:seq(0, 1024)],
    #{type := error, request_id := 0, error := 0} =
        send_one(C, 1, 0, <<"duplicate-evicted">>),
    ?assertEqual(1025, length(read_topic(Topic))),
    ok.

unpublished_sequence_gap_does_not_fabricate_a_receipt(Config) ->
    C = connect(Config),
    connect_ok(C),
    Topic = <<"dedup.gap">>,
    producer(C, Topic, 1, 1, <<"p">>),
    #{type := send_receipt} =
        send_batch_payload(C, 1, 5, 1, <<"five">>, 8),
    #{type := error, request_id := 7, error := 0} =
        send_one(C, 1, 7, <<"unpublished">>),
    ?assertEqual([<<"five">>], [M#broker_message.payload || M <- read_topic(Topic)]),
    ok.

producer_recreation_reports_the_last_sequence_id(Config) ->
    C = connect(Config),
    connect_ok(C),
    producer(C, <<"dedup.reconnect">>, 1, 1, <<"p">>),
    First = send_one(C, 1, 9, <<"stored">>),
    send_simple(C, command(15, 15, [varint(1, 1), varint(2, 2)])),
    #{type := success, request_id := 2} = recv(C),
    #{type := producer_success, last_sequence_id := 9} =
        producer(C, <<"dedup.reconnect">>, 2, 2, <<"p">>),
    ?assertEqual(First#{producer_id := 2},
                 send_one(C, 2, 9, <<"duplicate-after-close">>)),
    ?assertEqual(1, length(read_topic(<<"dedup.reconnect">>))),
    ok.

batch_highest_sequence_is_used_for_deduplication(Config) ->
    C = connect(Config),
    connect_ok(C),
    producer(C, <<"dedup.batch.highest">>, 1, 1, <<"p">>),
    Batch = [single(<<"a">>, 5), single(<<"b">>, 6)],
    First = send_batch_highest(C, 1, 5, 2, 8, Batch),
    send_simple(C, command(15, 15, [varint(1, 1), varint(2, 2)])),
    #{type := success, request_id := 2} = recv(C),
    #{type := producer_success, last_sequence_id := 8} =
        producer(C, <<"dedup.batch.highest">>, 2, 3, <<"p">>),
    ?assertEqual(First#{producer_id := 2, sequence_id := 6},
                 send_batch_highest(C, 2, 6, 2, 8, Batch)),
    ?assertEqual(2, length(read_topic(<<"dedup.batch.highest">>))),
    ok.

batch_noncontiguous_sequence_ids_deduplicate_exactly(Config) ->
    C = connect(Config),
    connect_ok(C),
    Topic = <<"dedup.batch.sparse">>,
    producer(C, Topic, 1, 1, <<"p">>),
    Batch = [single(<<"five">>, 5), single(<<"nine">>, 9)],
    #{type := send_receipt, message_id := 1, highest_sequence_id := 9} =
        send_batch_highest(C, 1, 5, 2, 9, Batch),
    ?assertEqual(#{type => send_receipt, producer_id => 1, sequence_id => 5,
                   message_id => 0, highest_sequence_id => 9},
                 send_batch_highest(C, 1, 5, 2, 9, Batch)),
    ?assertEqual(#{type => send_receipt, producer_id => 1, sequence_id => 9,
                   message_id => 1, highest_sequence_id => 9},
                 send_batch_highest(C, 1, 9, 2, 9, Batch)),
    ?assertMatch(#{type := error, request_id := 6, error := 0},
                 send_batch_highest(C, 1, 6, 2, 9, Batch)),
    ?assertEqual([<<"five">>, <<"nine">>],
                 [M#broker_message.payload || M <- read_topic(Topic)]),
    ok.

batch_metadata_fallback_and_split_delivery(Config) ->
    C = connect(Config),
    connect_ok(C),
    Topic = <<"batch.metadata.fallback">>,
    producer(C, Topic, 1, 1, <<"p">>),
    Outer = #{producer_name => <<"p">>, sequence_id => 40,
              publish_time => 1234, event_time => 5678,
              partition_key => <<"outer-key">>, ordering_key => <<"outer-order">>,
              num_messages_in_batch => 2},
    Records = [single_ordering(<<"a">>, 10, <<"message-a-order">>),
               single(<<"b">>, 11)],
    #{type := send_receipt} =
        send_with_metadata(C, 1, 40, 2, Outer, iolist_to_binary(Records)),
    [StoredA, StoredB] = read_topic(Topic),
    ProtoA = maps:get(<<"pulsar">>, StoredA#broker_message.proto_meta),
    ProtoB = maps:get(<<"pulsar">>, StoredB#broker_message.proto_meta),
    ?assertEqual(10, maps:get(sequence_id, ProtoA)),
    ?assertEqual(11, maps:get(sequence_id, ProtoB)),
    ?assertEqual(5678, maps:get(event_time, ProtoA)),
    ?assertEqual(<<"outer-key">>, maps:get(partition_key, ProtoA)),
    ?assertEqual(<<"message-a-order">>, maps:get(ordering_key, ProtoA)),
    ?assertEqual(<<"outer-order">>, maps:get(ordering_key, ProtoB)),
    ?assertEqual(1, maps:get(num_messages_in_batch, ProtoA)),
    ?assertEqual(1, maps:get(num_messages_in_batch, ProtoB)),
    subscribe(C, Topic, <<"s">>, 10, 1, earliest),
    flow(C, 10, 2),
    FirstFrame = recv_raw(C),
    {ok, #{type := message}, FirstTail} = pulsar_codec:decode_frame(FirstFrame),
    {ok, Delivered, <<"a">>} = pulsar_codec:decode_payload(FirstTail),
    ?assertEqual(undefined, maps:get(num_messages_in_batch, Delivered, undefined)),
    ?assertEqual(5678, maps:get(event_time, Delivered)),
    ?assertEqual(<<"message-a-order">>, maps:get(ordering_key, Delivered)),
    ?assertEqual({1, <<"b">>}, recv_message(C)),
    ok.

batch_item_base64_partition_key_overrides_outer(Config) ->
    C = connect(Config),
    connect_ok(C),
    Topic = <<"batch.base64.override">>,
    producer(C, Topic, 1, 1, <<"p">>),
    Outer = #{producer_name => <<"p">>, sequence_id => 20,
              publish_time => 1234, partition_key => <<"key">>,
              partition_key_b64_encoded => true, num_messages_in_batch => 3},
    Records = [single_partition_flag(<<"a">>, 20, false),
               single_partition_flag(<<"b">>, 21, true),
               single(<<"c">>, 22)],
    #{type := send_receipt} =
        send_with_metadata(C, 1, 20, 3, Outer, iolist_to_binary(Records)),
    Stored = read_topic(Topic),
    ?assertEqual([false, true, true],
                 [maps:get(partition_key_b64_encoded,
                           maps:get(<<"pulsar">>, M#broker_message.proto_meta))
                  || M <- Stored]),
    subscribe(C, Topic, <<"s">>, 10, 1, earliest),
    flow(C, 10, 3),
    lists:foreach(
      fun(Expected) ->
              Frame = recv_raw(C),
              {ok, #{type := message}, Tail} = pulsar_codec:decode_frame(Frame),
              {ok, Meta, _Payload} = pulsar_codec:decode_payload(Tail),
              ?assertEqual(Expected, maps:get(partition_key_b64_encoded, Meta))
      end, [false, true, true]),
    ok.

batch_message_limit_is_enforced(Config) ->
    ok = application:set_env(broker_proto_pulsar, max_batch_messages, 1),
    C = connect(Config),
    connect_ok(C),
    Topic = <<"batch.limit">>,
    producer(C, Topic, 1, 1, <<"p">>),
    #{type := error, error := 10} =
        send_batch(C, 1, 0, 2, [single(<<"a">>, 0), single(<<"b">>, 1)]),
    ?assertEqual([], read_topic(Topic)),
    ok.

active_producer_names_are_unique(Config) ->
    C = connect(Config),
    connect_ok(C),
    Topic = <<"producer.name.collision">>,
    producer(C, Topic, 1, 1, <<"same">>),
    #{type := error, error := 16} = producer(C, Topic, 2, 2, <<"same">>),
    ok.

consumer_connection_limit_is_enforced(Config) ->
    ok = application:set_env(broker_proto_pulsar, max_consumers_per_connection, 1),
    C = connect(Config),
    connect_ok(C),
    subscribe(C, <<"consumer.limit.a">>, <<"s">>, 10, 1, earliest),
    send_simple(C, command(4, 4, [str(1, <<"consumer.limit.b">>), str(2, <<"s">>),
                                  varint(3, 0), varint(4, 11), varint(5, 2)])),
    #{type := error, request_id := 2, error := 5} = recv(C),
    ok.

subscription_registry_limit_is_enforced(Config) ->
    ok = application:set_env(broker_proto_pulsar, max_subscriptions, 1),
    C = connect(Config),
    connect_ok(C),
    subscribe(C, <<"subscription.limit.a">>, <<"s">>, 10, 1, earliest),
    send_simple(C, command(4, 4, [str(1, <<"subscription.limit.b">>), str(2, <<"s">>),
                                  varint(3, 0), varint(4, 11), varint(5, 2)])),
    #{type := error, request_id := 2, error := 5} = recv(C),
    ok.

concurrent_batches_receive_distinct_logical_ids(Config) ->
    A = connect(Config),
    B = connect(Config),
    connect_ok(A),
    connect_ok(B),
    producer(A, <<"concurrent.batches">>, 1, 1, <<"a">>),
    producer(B, <<"concurrent.batches">>, 1, 1, <<"b">>),
    Parent = self(),
    Batch = [single(<<"a0">>, 0), single(<<"a1">>, 1), single(<<"a2">>, 2)],
    [spawn(fun() -> Parent ! {batch_receipt, N,
                              send_batch(C, 1, 0, 3, Batch)} end)
     || {N, C} <- [{1, A}, {2, B}]],
    Receipts = [receive {batch_receipt, N, R} -> R after 10000 -> timeout end
                || N <- [1, 2]],
    ?assertEqual([2, 5], lists:sort([maps:get(message_id, R) || R <- Receipts])),
    ?assertEqual(6, length(read_topic(<<"concurrent.batches">>))),
    ok.

malformed_batches_are_rejected_without_appending(Config) ->
    C = connect(Config),
    connect_ok(C),
    Topic = <<"malformed.batches">>,
    producer(C, Topic, 1, 1, <<"p">>),
    Good = single(<<"payload">>, 0),
    Payloads = [Good,
                iolist_to_binary([Good, Good, Good]),
                binary:part(Good, 0, byte_size(Good) - 1),
                <<16#FFFFFFFF:32, Good/binary>>],
    lists:foreach(
      fun({Seq, Payload}) ->
              #{type := error, request_id := Seq} =
                  send_batch_payload(C, 1, Seq, 2, Payload)
      end, lists:zip(lists:seq(0, length(Payloads) - 1), Payloads)),
    ?assertEqual([], read_topic(Topic)),
    ok.

producer_creation_requires_publish_acl(Config) ->
    allow_consume(<<"producer.acl">>),
    C = authed_connect(Config),
    #{type := error, request_id := 81, error := 4} =
        producer(C, <<"producer.acl">>, 1, 81, <<"p">>),
    ok.

lookup_allows_publish_only_principals(Config) ->
    Topic = <<"lookup.publish.only">>,
    ok = application:set_env(
           broker_security, acl,
           [#{effect => allow, principal => <<"alice">>, action => publish,
              pattern => <<"pulsar/", Topic/binary>>}]),
    C = authed_connect(Config),
    #{type := lookup_response, proxy_through_service_url := false} =
        lookup_request(C, Topic, 82),
    ok.

partitioned_metadata_allows_publish_only_principals(Config) ->
    Topic = <<"metadata.publish.only">>,
    ok = application:set_env(
           broker_security, acl,
           [#{effect => allow, principal => <<"alice">>, action => publish,
              pattern => <<"pulsar/", Topic/binary>>}]),
    C = authed_connect(Config),
    send_simple(C, command(21, 21, [str(1, Topic), varint(2, 83)])),
    #{type := partitioned_metadata_response, request_id := 83,
      partitions := 0, error := 0} = recv(C),
    ok.

unsubscribe_removes_durable_subscription_state(Config) ->
    C = connect(Config),
    connect_ok(C),
    subscribe(C, <<"unsubscribe.durable">>, <<"s">>, 10, 1, earliest),
    send_simple(C, command(12, 12, [varint(1, 10), varint(2, 60)])),
    #{type := success, request_id := 60} = recv(C),
    assert_no_message(C),
    ?assertEqual([], pulsar_subscriptions:stats()),
    ok.

non_durable_subscription_is_removed_on_disconnect(Config) ->
    C = connect(Config),
    connect_ok(C),
    Topic = <<"nondurable.disconnect">>,
    send_simple(C, command(4, 4, [str(1, Topic), str(2, <<"s">>),
                                  varint(3, 0), varint(4, 10), varint(5, 61),
                                  varint(8, 0), varint(13, 1)])),
    #{type := success, request_id := 61} = recv(C),
    ?assertEqual(1, length(pulsar_subscriptions:stats())),
    ok = gen_tcp:close(C#c.s),
    wait_for_no_subscriptions(100),
    ok.

revoked_while_queued_unsubscribe_preserves_subscription_state(Config) ->
    Topic = <<"unsubscribe.revoke.queued">>,
    allow_consume(Topic),
    Reader = authed_connect(Config),
    subscribe(Reader, Topic, <<"s">>, 10, 1, earliest),
    Before = lists:sort(pulsar_subscriptions:stats()),
    Registry = whereis(pulsar_subscriptions),
    Unsubscribe = command(12, 12, [varint(1, 10), varint(2, 74)]),
    Predicate = fun({'$gen_call', _, Request}) ->
                        case tuple_to_list(Request) of
                            [unsubscribe, Tenant, QueuedTopic, Sub | _] ->
                                Tenant =:= <<"t1">> andalso
                                QueuedTopic =:= Topic andalso Sub =:= <<"s">>;
                            _ -> false
                        end;
                   (_) -> false
                end,
    ok = queue_revoked_operation(Reader, Registry, Unsubscribe, Predicate),
    #{type := error, request_id := 74, error := 4} = recv(Reader),
    ?assertEqual(Before, lists:sort(pulsar_subscriptions:stats())),
    ok.

unsubscribe_notifies_every_attached_connection(Config) ->
    Topic = <<"unsubscribe.notify">>,
    A = connect(Config),
    B = connect(Config),
    connect_ok(A),
    connect_ok(B),
    #{type := success} = subscribe_type(A, Topic, 10, 1, shared),
    #{type := success} = subscribe_type(B, Topic, 11, 2, shared),
    send_simple(A, command(12, 12, [varint(1, 10), varint(2, 75)])),
    #{type := success, request_id := 75} = recv(A),
    send_simple(B, command(16, 16, [varint(1, 11), varint(2, 76)])),
    #{type := error, request_id := 76, error := 13} = recv(B),
    ?assertEqual([], pulsar_subscriptions:stats()),
    ok.

delayed_unsubscribe_notification_preserves_a_recreated_consumer(Config) ->
    Topic = <<"unsubscribe.recreate">>,
    A = connect(Config),
    B = connect(Config),
    connect_ok(A),
    connect_ok(B),
    #{type := success} = subscribe_type(A, Topic, 10, 1, shared),
    #{type := success} = subscribe_type(B, Topic, 11, 2, shared),
    {st, Subs, _, _, _} = sys:get_state(pulsar_subscriptions),
    Old = maps:get(consumers, maps:get({<<"t0">>, Topic, <<"s">>}, Subs)),
    OldRegistrations = maps:from_list([{Id, maps:get(registration, Info)}
                                       || {Id, Info} <- maps:to_list(Old)]),
    send_simple(A, command(12, 12, [varint(1, 10), varint(2, 75)])),
    #{type := success, request_id := 75} = recv(A),
    #{type := success} = subscribe_type(A, Topic, 12, 3, shared),
    Conn = maps:get(pid, maps:get(11, Old)),
    Conn ! {pulsar_unsubscribe, Topic, <<"s">>, OldRegistrations},
    send_simple(B, command(18, 18, [])),
    #{type := pong} = recv(B),
    send_simple(A, command(16, 16, [varint(1, 12), varint(2, 76)])),
    #{type := success, request_id := 76} = recv(A),
    #{type := success} = subscribe_type(B, Topic, 13, 4, shared),
    producer(B, Topic, 1, 1, <<"p">>),
    send_one(B, 1, 0, <<"new-incarnation">>),
    flow(B, 13, 1),
    ?assertEqual({0, <<"new-incarnation">>}, recv_message(B)),
    ok.

subscription_types_cannot_change_while_attached(Config) ->
    A = connect(Config),
    B = connect(Config),
    connect_ok(A),
    connect_ok(B),
    Topic = <<"subscription.types">>,
    #{type := success} = subscribe_type(A, Topic, 10, 1, shared),
    #{type := success} = subscribe_type(B, Topic, 11, 2, shared),
    #{type := error, error := 5} = subscribe_type(A, Topic, 12, 3, exclusive),
    send_simple(A, command(16, 16, [varint(1, 10), varint(2, 4)])),
    #{type := success} = recv(A),
    send_simple(B, command(16, 16, [varint(1, 11), varint(2, 5)])),
    #{type := success} = recv(B),
    Result = subscribe_type(A, Topic, 13, 6, exclusive),
    ?assertEqual(5, maps:get(error, Result)),
    ?assertMatch(#{type := success}, subscribe_type(B, Topic, 14, 7, shared)),
    ?assertEqual(5, maps:get(error, subscribe_type(B, Topic, 15, 8, failover))),
    ok.

failover_delivers_only_to_the_active_consumer(Config) ->
    A = connect(Config),
    B = connect(Config),
    connect_ok(A),
    connect_ok(B),
    Topic = <<"subscription.failover">>,
    producer(A, Topic, 1, 1, <<"p">>),
    #{type := success} = subscribe_type(A, Topic, 20, 1, failover),
    #{type := success} = subscribe_type(B, Topic, 10, 2, failover),
    flow(A, 20, 1),
    flow(B, 10, 1),
    send_one(A, 1, 0, <<"active">>),
    ?assertEqual({0, <<"active">>}, recv_message(B)),
    assert_no_message(A),
    send_simple(B, command(16, 16, [varint(1, 10), varint(2, 3)])),
    #{type := success} = recv(B),
    flow(A, 20, 1),
    ?assertEqual({0, <<"active">>}, recv_message(A)),
    #{type := send_receipt} = send_one(A, 1, 1, <<"failover">>),
    ?assertEqual({1, <<"failover">>}, recv_message(A)),
    ok.

seek_fences_deliveries_queued_before_it(Config) ->
    C = connect(Config),
    connect_ok(C),
    Topic = <<"seek.fencing">>,
    producer(C, Topic, 1, 1, <<"p">>),
    send_one(C, 1, 0, <<"m0">>),
    subscribe(C, Topic, <<"s">>, 10, 1, earliest),
    [Msg] = read_topic(Topic),
    {st, Subs, _, _, _} = sys:get_state(pulsar_subscriptions),
    Consumer = maps:get(10, maps:get(consumers,
                        maps:get({<<"t0">>, Topic, <<"s">>}, Subs))),
    Conn = maps:get(pid, Consumer),
    OldRegistration = maps:get(registration, Consumer),
    ok = sys:suspend(Conn),
    send_simple(C, command(28, 28, [varint(1, 10), varint(2, 91),
                                    msg(3, message_id(0))])),
    timer:sleep(100),
    Conn ! {pulsar_deliver, 10, Topic, <<"s">>, OldRegistration, 0, Msg, 0},
    sys:resume(Conn),
    #{type := success, request_id := 91} = recv(C),
    #{type := close_consumer, consumer_id := 10} = recv(C),
    assert_no_message(C),
    resubscribe(C, Topic, <<"s">>, 10, 92),
    flow(C, 10, 1),
    ?assertEqual({0, <<"m0">>}, recv_message(C)),
    ok.

shared_seek_rotates_every_consumer_registration(Config) ->
    A = connect(Config),
    B = connect(Config),
    connect_ok(A),
    connect_ok(B),
    Topic = <<"seek.shared.rotate">>,
    producer(A, Topic, 1, 1, <<"p">>),
    send_one(A, 1, 0, <<"m0">>),
    send_one(A, 1, 1, <<"m1">>),
    #{type := success} = subscribe_type(A, Topic, 10, 1, shared, earliest),
    #{type := success} = subscribe_type(B, Topic, 11, 2, shared, earliest),
    flow(A, 10, 1),
    flow(B, 11, 1),
    ?assertEqual(2, wait_unacked(<<"t0">>, Topic, <<"s">>, 2)),
    ?assertEqual([{0, <<"m0">>}, {1, <<"m1">>}],
                 lists:sort([recv_message(A), recv_message(B)])),
    {st, Subs, _, _, _} = sys:get_state(pulsar_subscriptions),
    S = maps:get({<<"t0">>, Topic, <<"s">>}, Subs),
    Before = maps:get(consumers, S),
    send_simple(A, command(28, 28, [varint(1, 10), varint(2, 91),
                                    msg(3, message_id(0))])),
    #{type := success, request_id := 91} = recv(A),
    #{type := close_consumer, consumer_id := 10} = recv(A),
    assert_no_message(A),
    assert_no_message(B),
    {st, Subs1, _, _, _} = sys:get_state(pulsar_subscriptions),
    After = maps:get(consumers, maps:get({<<"t0">>, Topic, <<"s">>}, Subs1)),
    %% The seeking consumer is detached (it is about to resubscribe); every
    %% other consumer keeps its place with a fresh registration so deliveries
    %% queued before the seek are fenced out.
    ?assertNot(maps:is_key(10, After)),
    ?assertNotEqual(maps:get(registration, maps:get(11, Before)),
                    maps:get(registration, maps:get(11, After))),
    resubscribe(A, Topic, <<"s">>, 10, 92, shared),
    flow(A, 10, 1),
    flow(B, 11, 1),
    ?assertEqual(2, wait_unacked(<<"t0">>, Topic, <<"s">>, 2)),
    ?assertEqual([{0, <<"m0">>}, {1, <<"m1">>}],
                 lists:sort([recv_message(A), recv_message(B)])),
    {st, Subs2, _, _, _} = sys:get_state(pulsar_subscriptions),
    AfterSubscribe = maps:get(consumers, maps:get({<<"t0">>, Topic, <<"s">>}, Subs2)),
    ?assertNotEqual(maps:get(registration, maps:get(10, Before)),
                    maps:get(registration, maps:get(10, AfterSubscribe))),
    ok.

shared_seek_waits_for_every_connection_registration(Config) ->
    A = connect(Config),
    B = connect(Config),
    connect_ok(A),
    connect_ok(B),
    Topic = <<"seek.shared.barrier">>,
    producer(A, Topic, 1, 1, <<"p">>),
    send_one(A, 1, 0, <<"m0">>),
    #{type := success} = subscribe_type(A, Topic, 10, 1, shared, earliest),
    #{type := success} = subscribe_type(B, Topic, 11, 2, shared, earliest),
    {st, Subs, _, _, _} = sys:get_state(pulsar_subscriptions),
    Consumers = maps:get(consumers, maps:get({<<"t0">>, Topic, <<"s">>}, Subs)),
    BConn = maps:get(pid, maps:get(11, Consumers)),
    ok = sys:suspend(BConn),
    try
        send_simple(A, command(28, 28, [varint(1, 10), varint(2, 91),
                                        msg(3, message_id(0))])),
        ?assertEqual({error, timeout}, gen_tcp:recv(A#c.s, 0, 100))
    after
        ok = sys:resume(BConn)
    end,
    #{type := success, request_id := 91} = recv(A),
    #{type := close_consumer, consumer_id := 10} = recv(A),
    resubscribe(A, Topic, <<"s">>, 10, 92, shared),
    flow(A, 10, 1),
    ?assertEqual({0, <<"m0">>}, recv_message(A)),
    ok.

concurrent_shared_seeks_do_not_circular_wait(Config) ->
    A = connect(Config),
    B = connect(Config),
    connect_ok(A),
    connect_ok(B),
    Topic = <<"seek.shared.concurrent">>,
    producer(A, Topic, 1, 1, <<"p">>),
    send_one(A, 1, 0, <<"m0">>),
    #{type := success} = subscribe_type(A, Topic, 10, 1, shared, earliest),
    #{type := success} = subscribe_type(B, Topic, 11, 2, shared, earliest),
    {st, Subs, _, _, _} = sys:get_state(pulsar_subscriptions),
    Consumers = maps:get(consumers, maps:get({<<"t0">>, Topic, <<"s">>}, Subs)),
    AConn = maps:get(pid, maps:get(10, Consumers)),
    BConn = maps:get(pid, maps:get(11, Consumers)),
    ok = sys:suspend(AConn),
    ok = sys:suspend(BConn),
    send_simple(A, command(28, 28, [varint(1, 10), varint(2, 94),
                                    msg(3, message_id(0))])),
    ok = sys:resume(AConn),
    ok = wait_seek_participant(BConn, 100),
    send_simple(B, command(28, 28, [varint(1, 11), varint(2, 95),
                                    msg(3, message_id(0))])),
    ok = sys:resume(BConn),
    #{type := success, request_id := 94} = recv(A),
    #{type := close_consumer, consumer_id := 10} = recv(A),
    case recv(B) of
        #{type := success, request_id := 95} ->
            #{type := close_consumer, consumer_id := 11} = recv(B);
        #{type := error, request_id := 95, error := 13} ->
            %% The other seek may observe the rotated generation as stale.
            ok
    end,
    ok.

seek_timeout_reports_the_committed_seek(Config) ->
    A = connect(Config),
    B = connect(Config),
    connect_ok(A),
    connect_ok(B),
    Topic = <<"seek.timeout">>,
    producer(A, Topic, 1, 1, <<"p">>),
    send_one(A, 1, 0, <<"m0">>),
    #{type := success} = subscribe_type(A, Topic, 10, 1, shared, earliest),
    #{type := success} = subscribe_type(B, Topic, 11, 2, shared, earliest),
    {st, Subs, _, _, _} = sys:get_state(pulsar_subscriptions),
    Consumers = maps:get(consumers, maps:get({<<"t0">>, Topic, <<"s">>}, Subs)),
    BConn = maps:get(pid, maps:get(11, Consumers)),
    ok = sys:suspend(BConn),
    try
        send_simple(A, command(28, 28, [varint(1, 10), varint(2, 92),
                                        msg(3, message_id(0))])),
        #{type := success, request_id := 92} = recv(A)
    after
        ok = sys:resume(BConn)
    end,
    #{type := close_consumer, consumer_id := 10} = recv(A),
    send_simple(B, command(16, 16, [varint(1, 11), varint(2, 93)])),
    #{type := success, request_id := 93} = recv(B),
    resubscribe(A, Topic, <<"s">>, 10, 94, shared),
    flow(A, 10, 1),
    ?assertEqual({0, <<"m0">>}, recv_message(A)),
    ok.

seek_barrier_prunes_a_departed_connection(Config) ->
    A = connect(Config),
    B = connect(Config),
    connect_ok(A),
    connect_ok(B),
    Topic = <<"seek.departed">>,
    producer(A, Topic, 1, 1, <<"p">>),
    send_one(A, 1, 0, <<"m0">>),
    #{type := success} = subscribe_type(A, Topic, 10, 1, shared, earliest),
    #{type := success} = subscribe_type(B, Topic, 11, 2, shared, earliest),
    {st, Subs, _, _, _} = sys:get_state(pulsar_subscriptions),
    Consumers = maps:get(consumers, maps:get({<<"t0">>, Topic, <<"s">>}, Subs)),
    BConn = maps:get(pid, maps:get(11, Consumers)),
    ok = sys:suspend(BConn),
    send_simple(A, command(28, 28, [varint(1, 10), varint(2, 96),
                                    msg(3, message_id(0))])),
    ok = wait_seek_participant(BConn, 100),
    exit(BConn, kill),
    #{type := success, request_id := 96} = recv(A),
    #{type := close_consumer, consumer_id := 10} = recv(A),
    resubscribe(A, Topic, <<"s">>, 10, 97, shared),
    flow(A, 10, 1),
    ?assertEqual({0, <<"m0">>}, recv_message(A)),
    ok.

seek_barrier_prunes_a_closed_consumer(Config) ->
    A = connect(Config),
    B = connect(Config),
    connect_ok(A),
    connect_ok(B),
    Topic = <<"seek.closed">>,
    producer(A, Topic, 1, 1, <<"p">>),
    send_one(A, 1, 0, <<"m0">>),
    #{type := success} = subscribe_type(A, Topic, 10, 1, shared, earliest),
    #{type := success} = subscribe_type(B, Topic, 11, 2, shared, earliest),
    {st, Subs, _, _, _} = sys:get_state(pulsar_subscriptions),
    Consumers = maps:get(consumers, maps:get({<<"t0">>, Topic, <<"s">>}, Subs)),
    BConn = maps:get(pid, maps:get(11, Consumers)),
    ok = sys:suspend(BConn),
    send_simple(A, command(28, 28, [varint(1, 10), varint(2, 97),
                                    msg(3, message_id(0))])),
    ok = wait_seek_participant(BConn, 100),
    {st, Subs1, _, _, _} = sys:get_state(pulsar_subscriptions),
    Consumers1 = maps:get(consumers, maps:get({<<"t0">>, Topic, <<"s">>}, Subs1)),
    #{registration := Registration} = maps:get(11, Consumers1),
    ok = pulsar_subscriptions:close_consumer(<<"t0">>, Topic, <<"s">>, 11,
                                             Registration, BConn),
    #{type := success, request_id := 97} = recv(A),
    #{type := close_consumer, consumer_id := 10} = recv(A),
    resubscribe(A, Topic, <<"s">>, 10, 98, shared),
    flow(A, 10, 1),
    ?assertEqual({0, <<"m0">>}, recv_message(A)),
    ok.

seek_orphan_monitors_are_pruned_per_consumer(_Config) ->
    Topic = <<"seek.orphans">>, Sub = <<"s">>,
    Authorize = fun() -> true end,
    {ok, R10} = pulsar_subscriptions:subscribe(
                  <<"t0">>, Topic, Sub, shared, 10, self(), false, earliest,
                  Authorize),
    {ok, _} = pulsar_subscriptions:subscribe(
                <<"t0">>, Topic, Sub, shared, 11, self(), false, earliest,
                Authorize),
    {ok, _Gen1, #{11 := R11}} =
        pulsar_subscriptions:seek(<<"t0">>, Topic, Sub, 10, 0, R10, self()),
    {ok, _Gen2, _} =
        pulsar_subscriptions:seek(<<"t0">>, Topic, Sub, 11, 0, R11, self()),
    %% Both consumers were seek-detached from the same connection, so the
    %% subscription keeps one orphan monitor per detached consumer id.
    ?assertEqual(#{}, maps:get(consumers, sub_state(Topic, Sub))),
    [{_Ref11, Owner, 11}, {_Ref10, Owner, 10}] = orphans(Topic, Sub),
    ?assertEqual(self(), Owner),
    %% Pruning is keyed by consumer id: resubscribing 10 must release only its
    %% own detach monitor, leaving 11's alive so a connection that never comes
    %% back still drops the non-durable subscription.
    {ok, _} = pulsar_subscriptions:subscribe(
                <<"t0">>, Topic, Sub, shared, 10, self(), false, earliest,
                Authorize),
    ?assertEqual([11], [Id || {_Ref, _Pid, Id} <- orphans(Topic, Sub)]),
    {ok, _} = pulsar_subscriptions:subscribe(
                <<"t0">>, Topic, Sub, shared, 11, self(), false, earliest,
                Authorize),
    ?assertEqual([], orphans(Topic, Sub)),
    ?assertEqual([10, 11],
                 lists:sort(maps:keys(maps:get(consumers, sub_state(Topic, Sub))))),
    ok.

seek_detach_monitors_are_released_with_the_subscription(_Config) ->
    Topic = <<"seek.orphan.release">>, Sub = <<"s">>,
    Authorize = fun() -> true end,
    {ok, R10} = pulsar_subscriptions:subscribe(
                  <<"t0">>, Topic, Sub, shared, 10, self(), false, earliest,
                  Authorize),
    {ok, _} = pulsar_subscriptions:subscribe(
                <<"t0">>, Topic, Sub, shared, 11, self(), false, earliest,
                Authorize),
    {ok, _Gen, #{11 := R11}} =
        pulsar_subscriptions:seek(<<"t0">>, Topic, Sub, 10, 0, R10, self()),
    %% Two monitors remain: consumer 11's attach monitor and consumer 10's
    %% detach (orphan) monitor.
    ?assertEqual(2, length(registry_monitors(self()))),
    ok = pulsar_subscriptions:unsubscribe(<<"t0">>, Topic, Sub, 11, R11),
    %% The subscription is gone, so the orphan monitor is released rather than
    %% held against a connection that may outlive it.
    ?assertEqual([], registry_monitors(self())),
    ok.

registry_monitors(Pid) ->
    {monitors, Monitors} = process_info(whereis(pulsar_subscriptions), monitors),
    [M || {process, P} = M <- Monitors, P =:= Pid].

sub_state(Topic, Sub) ->
    {st, Subs, _, _, _} = sys:get_state(pulsar_subscriptions),
    maps:get({<<"t0">>, Topic, Sub}, Subs).

orphans(Topic, Sub) ->
    maps:get(orphans, sub_state(Topic, Sub)).

negative_ack_without_ids_redelivers_all_pending(Config) ->
    C = connect(Config),
    connect_ok(C),
    Topic = <<"nack.all">>,
    producer(C, Topic, 1, 1, <<"p">>),
    send_one(C, 1, 0, <<"m0">>),
    send_one(C, 1, 1, <<"m1">>),
    subscribe(C, Topic, <<"s">>, 10, 1, earliest),
    flow(C, 10, 2),
    ?assertEqual([{0, <<"m0">>}, {1, <<"m1">>}],
                 [recv_message(C) || _ <- [1, 2]]),
    send_simple(C, command(20, 20, [varint(1, 10)])),
    ?assertEqual(0, wait_unacked(<<"t0">>, Topic, <<"s">>, 0)),
    flow(C, 10, 2),
    ?assertEqual([{0, <<"m0">>}, {1, <<"m1">>}],
                 [recv_message(C) || _ <- [1, 2]]),
    ok.

stale_ack_deadline_does_not_block_newer_expiration(Config) ->
    C = connect(Config),
    connect_ok(C),
    Topic = <<"ack.deadline.stale">>,
    producer(C, Topic, 1, 1, <<"p">>),
    send_one(C, 1, 0, <<"m0">>),
    subscribe(C, Topic, <<"s">>, 10, 1, earliest),
    flow(C, 10, 1),
    ?assertEqual({0, <<"m0">>}, recv_message(C)),
    send_simple(C, command(20, 20, [varint(1, 10)])),
    ?assertEqual(0, wait_unacked(<<"t0">>, Topic, <<"s">>, 0)),
    flow(C, 10, 1),
    ?assertEqual({0, <<"m0">>}, recv_message(C)),
    Key = {<<"t0">>, Topic, <<"s">>},
    Past = erlang:monotonic_time(millisecond) - 1000,
    _ = sys:replace_state(
           pulsar_subscriptions,
           fun({st, Subs, _After, _Waits, _IdentityBytes} = State) ->
                   S = maps:get(Key, Subs),
                   Cs = maps:get(consumers, S),
                   Cs1 = maps:map(fun(_Id, Info) -> Info#{permits := 0} end, Cs),
                   Unacked = maps:map(fun(_Id, {Owner, Msg, _, Count}) -> {Owner, Msg, Past, Count} end,
                                      maps:get(unacked, S)),
                   Stale = [{Id, Owner, Past - 1} ||
                            {Id, {Owner, _, _, _Count}} <- maps:to_list(Unacked)],
                   Current = [{Id, Owner, Past} ||
                              {Id, {Owner, _, _, _Count}} <- maps:to_list(Unacked)],
                   Deadlines = queue:from_list(Stale ++ Current),
                   setelement(2, State,
                              Subs#{Key := S#{consumers := Cs1, unacked := Unacked,
                                              deadlines := Deadlines}})
           end),
    pulsar_subscriptions ! sweep,
    wait_redeliver(Key, 1),
    {st, Subs1, _, _, _} = sys:get_state(pulsar_subscriptions),
    S1 = maps:get(Key, Subs1),
    ?assertEqual(#{}, maps:get(unacked, S1)),
    ?assertEqual(1, length(maps:get(redeliver, S1))),
    ok.

ack_prunes_deadline_tombstones(Config) ->
    C = connect(Config),
    connect_ok(C),
    Topic = <<"ack.deadline.pruned">>,
    producer(C, Topic, 1, 1, <<"p">>),
    send_one(C, 1, 0, <<"m0">>),
    subscribe(C, Topic, <<"s">>, 10, 1, earliest),
    flow(C, 10, 1),
    ?assertEqual({0, <<"m0">>}, recv_message(C)),
    send_simple(C, command(10, 10, [varint(1, 10), varint(2, 0),
                                    msg(3, message_id(0)), varint(8, 1)])),
    #{type := ack_response} = recv(C),
    {st, Subs, _, _, _} = sys:get_state(pulsar_subscriptions),
    S = maps:get({<<"t0">>, Topic, <<"s">>}, Subs),
    ?assertEqual(0, queue:len(maps:get(deadlines, S))),
    ok.

infinite_ack_timeout_does_not_queue_deadlines(Config) ->
    ok = application:set_env(broker_proto_pulsar, ack_timeout_ms, infinity),
    C = connect(Config),
    connect_ok(C),
    Topic = <<"ack.deadline.infinity">>,
    producer(C, Topic, 1, 1, <<"p">>),
    send_one(C, 1, 0, <<"m0">>),
    subscribe(C, Topic, <<"s">>, 10, 1, earliest),
    flow(C, 10, 1),
    ?assertEqual({0, <<"m0">>}, recv_message(C)),
    {st, Subs, _, _, _} = sys:get_state(pulsar_subscriptions),
    S = maps:get({<<"t0">>, Topic, <<"s">>}, Subs),
    ?assertEqual(0, queue:len(maps:get(deadlines, S))),
    ok.

registry_restart_closes_existing_connections(Config) ->
    C = connect(Config),
    connect_ok(C),
    Old = whereis(pulsar_subscriptions),
    ok = gen_server:stop(Old),
    New = wait_for_registry_restart(Old),
    ?assert(is_pid(New)),
    ?assertEqual({error, closed}, gen_tcp:recv(C#c.s, 0, 2000)),
    ok.

registry_restart_does_not_unregister_a_replacement_consumer(Config) ->
    C = connect(Config),
    connect_ok(C),
    Topic = <<"registry.replacement">>,
    OldOwner = connection_pid(pulsar_conn),
    subscribe(C, Topic, <<"s">>, 10, 1, earliest),
    Old = whereis(pulsar_subscriptions),
    ok = gen_server:stop(Old),
    _ = wait_for_registry_restart(Old),
    Replacement = connect(Config),
    connect_ok(Replacement),
    subscribe(Replacement, Topic, <<"s">>, 10, 2, earliest),
    ?assertEqual({error, 13},
                 test_close_consumer(<<"t0">>, Topic, <<"s">>, 10, OldOwner)),
    ?assertEqual([{<<"t0">>, Topic, <<"s">>, 1, 0, 0, 0, 0}],
                 pulsar_subscriptions:stats()),
    ok.

close_stops_the_registry_and_the_supervisor_restarts_it(_Config) ->
    %% `pulsar_subscriptions:close/0' is the exported, name-based shutdown
    %% helper (`gen_server:stop(?MODULE)').  It has no caller anywhere, and the
    %% existing restart tests stop the process by pid (`gen_server:stop(Old)'),
    %% so the wrapper itself was never exercised.  Its contract: when it
    %% returns, the current registry process is dead (stop/1 is synchronous),
    %% and the permanent supervisor brings a fresh one back.
    Old = whereis(pulsar_subscriptions),
    ?assert(is_pid(Old)),
    ok = pulsar_subscriptions:close(),
    ?assertNot(is_process_alive(Old)),
    New = wait_for_registry_restart(Old),
    ?assert(is_pid(New)),
    ?assertNotEqual(Old, New),
    ok.

sweep_delivery_budget_is_fair(Config) ->
    ok = application:set_env(broker_proto_pulsar, sweep_interval_ms, infinity),
    ok = application:set_env(broker_proto_pulsar, max_deliveries_per_sweep, 1),
    C = connect(Config),
    connect_ok(C),
    Topics = [{<<"sweep.fair.a">>, 10}, {<<"sweep.fair.b">>, 11},
              {<<"sweep.fair.c">>, 12}],
    lists:foreach(fun({Topic, Id}) ->
                          ok = seed_message(<<"pulsar/", Topic/binary>>, <<"t0">>, <<"m">>),
                          subscribe(C, Topic, <<"s">>, Id, 1, earliest)
                  end, Topics),
    ok = wait_watermark(3),
    _ = sys:replace_state(pulsar_subscriptions,
                           fun({st, Subs, _After, _Waits, _IdentityBytes} = State) ->
                                   setelement(2, State,
                                              maps:map(fun(_Key, S) ->
                                                         Cs = maps:get(consumers, S),
                                                         S#{consumers := maps:map(
                                                              fun(_Id, Info) ->
                                                                      Info#{permits := 1}
                                                                      end, Cs)}
                                                 end, Subs))
                           end),
    Keys = [{<<"t0">>, Topic, <<"s">>} || {Topic, _} <- Topics],
    {Subs1, After1} = pulsar_subscriptions:sweep_now(),
    ?assertEqual([1, 0, 0], [map_size(maps:get(unacked, maps:get(Key, Subs1))) || Key <- Keys]),
    ?assertEqual(hd(Keys), After1),
    {Subs2, After2} = pulsar_subscriptions:sweep_now(),
    ?assertEqual([1, 1, 0], [map_size(maps:get(unacked, maps:get(Key, Subs2))) || Key <- Keys]),
    ?assertEqual(lists:nth(2, Keys), After2),
    ok.

sweep_scan_budget_is_enforced(Config) ->
    ok = application:set_env(broker_proto_pulsar, sweep_interval_ms, infinity),
    ok = application:set_env(broker_proto_pulsar, max_scanned_per_sweep, 2),
    C = connect(Config),
    connect_ok(C),
    lists:foreach(fun(_) ->
                          ok = seed_message(<<"pulsar/foreign">>, <<"t0">>, <<"x">>)
                  end, lists:seq(1, 10)),
    ok = wait_watermark(11),
    Topic = <<"sweep.scan.budget">>,
    subscribe(C, Topic, <<"s">>, 10, 1, earliest),
    _ = sys:replace_state(pulsar_subscriptions,
                           fun({st, Subs, _After, _Waits, _IdentityBytes} = State) ->
                                   setelement(2, State,
                                              maps:map(fun(_Key, S) ->
                                                         Cs = maps:get(consumers, S),
                                                         S#{consumers := maps:map(
                                                              fun(_Id, Info) ->
                                                                      Info#{permits := 1}
                                                                      end, Cs)}
                                                 end, Subs))
                           end),
    Key = {<<"t0">>, Topic, <<"s">>},
    {ok, [{FirstOffset, _} | _], _} = broker_queue:read_from(?PARTITION, 0, 1),
    _ = sys:replace_state(pulsar_subscriptions,
                           fun({st, Subs, _After, _Waits, _IdentityBytes} = State) ->
                                   S = maps:get(Key, Subs),
                                   setelement(2, State,
                                              Subs#{Key := S#{scan := FirstOffset,
                                                             index := 0, next := 0}})
                           end),
    {Subs1, _After} = pulsar_subscriptions:sweep_now(),
    S = maps:get(Key, Subs1),
    ?assertEqual(FirstOffset + 2, maps:get(scan, S)),
    ?assertEqual(0, map_size(maps:get(unacked, S))),
    ok.

sweep_expiration_budget_is_enforced(Config) ->
    ok = application:set_env(broker_proto_pulsar, sweep_interval_ms, infinity),
    ok = application:set_env(broker_proto_pulsar, max_expirations_per_sweep, 1),
    C = connect(Config),
    connect_ok(C),
    Topic = <<"sweep.expiration.budget">>,
    producer(C, Topic, 1, 1, <<"p">>),
    send_one(C, 1, 0, <<"m0">>),
    send_one(C, 1, 1, <<"m1">>),
    send_one(C, 1, 2, <<"m2">>),
    subscribe(C, Topic, <<"s">>, 10, 1, earliest),
    flow(C, 10, 3),
    ?assertEqual(3, wait_unacked(<<"t0">>, Topic, <<"s">>, 3)),
    Key = {<<"t0">>, Topic, <<"s">>},
    Past = erlang:monotonic_time(millisecond) - 1000,
    _ = sys:replace_state(pulsar_subscriptions,
                           fun({st, Subs, _After, _Waits, _IdentityBytes} = State) ->
                                   S = maps:get(Key, Subs),
                                   Cs = maps:get(consumers, S),
                                   Cs1 = maps:map(fun(_Id, Info) -> Info#{permits := 0} end, Cs),
                                   Unacked = maps:map(fun(_Id, {Owner, Msg, _, Count}) ->
                                                              {Owner, Msg, Past, Count}
                                                      end, maps:get(unacked, S)),
                                   Deadlines = queue:from_list(
                                                 [{Id, Owner, Past} ||
                                                  {Id, {Owner, _, _, _Count}} <- maps:to_list(Unacked)]),
                                   setelement(2, State,
                                              Subs#{Key := S#{consumers := Cs1,
                                                             unacked := Unacked,
                                                             deadlines := Deadlines}})
                           end),
    {Subs1, _After} = pulsar_subscriptions:sweep_now(),
    S1 = maps:get(Key, Subs1),
    ?assertEqual(map_size(maps:get(unacked, S1)), 2),
    ?assertEqual(1, length(maps:get(redeliver, S1))),
    ?assertEqual(2, queue:len(maps:get(deadlines, S1))),
    ok.

producer_history_is_bounded(Config) ->
    ok = application:set_env(broker_proto_pulsar, max_producers_per_connection, 2),
    C = connect(Config),
    connect_ok(C),
    producer(C, <<"producer.limit">>, 1, 1, <<"p1">>),
    producer(C, <<"producer.limit">>, 2, 2, <<"p2">>),
    #{type := error, error := 16} = producer(C, <<"producer.limit">>, 3, 3, <<"p3">>),
    send_simple(C, command(15, 15, [varint(1, 1), varint(2, 4)])),
    #{type := success} = recv(C),
    #{type := error, error := 16} = producer(C, <<"producer.limit">>, 3, 5, <<"p3">>),
    #{type := producer_success, request_id := 6} =
        producer(C, <<"producer.limit">>, 3, 6, <<"p1">>),
    #{type := error, error := 16} = producer(C, <<"producer.limit">>, 4, 7, <<"p3">>),
    ok.

producer_identity_bytes_are_bounded(Config) ->
    ok = application:set_env(broker_proto_pulsar, max_producer_identity_bytes, 20),
    C = connect(Config),
    connect_ok(C),
    Topic1 = <<"identity.a">>,
    Topic2 = <<"identity.b">>,
    #{type := producer_success} = producer(C, Topic1, 1, 1, <<"p1">>),
    #{type := error, error := 16} = producer(C, Topic2, 2, 2, <<"p2">>),
    send_simple(C, command(15, 15, [varint(1, 1), varint(2, 3)])),
    #{type := success, request_id := 3} = recv(C),
    #{type := producer_success} = producer(C, Topic2, 2, 4, <<"p2">>),
    ok.

truncated_command_frame_closes_the_connection(Config) ->
    C = connect(Config),
    connect_ok(C),
    ok = gen_tcp:send(C#c.s, <<4:32, 10:32>>),
    ?assertEqual({error, closed}, gen_tcp:recv(C#c.s, 0, 2000)),
    ok.

base64_partition_key_round_trips(Config) ->
    C = connect(Config),
    connect_ok(C),
    Topic = <<"partition.key.base64">>,
    producer(C, Topic, 1, 1, <<"p">>),
    Meta = pulsar_codec:encode_message_metadata(
             #{producer_name => <<"p">>, sequence_id => 0,
               partition_key => <<"a2V5">>, partition_key_b64_encoded => true}),
    Frame = pulsar_codec:encode_payload_frame(
              base_command(6, 6, [varint(1, 1), varint(2, 0), varint(3, 1)]),
              Meta, <<"m">>),
    ok = gen_tcp:send(C#c.s, Frame),
    #{type := send_receipt} = recv(C),
    subscribe(C, Topic, <<"s">>, 10, 1, earliest),
    flow(C, 10, 1),
    {ok, #{type := message}, Tail} = pulsar_codec:decode_frame(recv_raw(C)),
    {ok, Delivered, <<"m">>} = pulsar_codec:decode_payload(Tail),
    ?assertEqual(<<"a2V5">>, maps:get(partition_key, Delivered)),
    ?assertEqual(true, maps:get(partition_key_b64_encoded, Delivered)),
    ok.

flow_permits_are_capped(Config) ->
    ok = application:set_env(broker_proto_pulsar, max_flow_permits, 2),
    C = connect(Config),
    connect_ok(C),
    Topic = <<"flow.limit">>,
    producer(C, Topic, 1, 1, <<"p">>),
    send_one(C, 1, 0, <<"m0">>),
    send_one(C, 1, 1, <<"m1">>),
    send_one(C, 1, 2, <<"m2">>),
    subscribe(C, Topic, <<"s">>, 10, 1, earliest),
    flow(C, 10, 100),
    ?assertEqual(2, wait_unacked(<<"t0">>, Topic, <<"s">>, 2)),
    ?assertEqual([{0, <<"m0">>}, {1, <<"m1">>}],
                 [recv_message(C), recv_message(C)]),
    {st, Subs, _, _, _} = sys:get_state(pulsar_subscriptions),
    S = maps:get({<<"t0">>, Topic, <<"s">>}, Subs),
    Consumer = maps:get(10, maps:get(consumers, S)),
    ?assertEqual(0, maps:get(permits, Consumer)),
    assert_no_message(C),
    ok.

pulsar_metadata_round_trips(Config) ->
    C = connect(Config),
    connect_ok(C),
    Topic = <<"metadata.roundtrip">>,
    producer(C, Topic, 1, 1, <<"p">>),
    Meta = #{producer_name => <<"p">>, sequence_id => 0,
             publish_time => 1234, event_time => 5678,
             ordering_key => <<"ordering-key">>, null_value => true,
             num_messages_in_batch => 1, uncompressed_size => 1},
    send_with_metadata(C, 1, 0, 1, Meta, <<"x">>),
    [Stored] = read_topic(Topic),
    Proto = maps:get(<<"pulsar">>, Stored#broker_message.proto_meta),
    ?assertEqual(5678, maps:get(event_time, Proto)),
    ?assertEqual(<<"ordering-key">>, maps:get(ordering_key, Proto)),
    ?assertEqual(true, maps:get(null_value, Proto)),
    ?assertEqual(1, maps:get(num_messages_in_batch, Proto)),
    subscribe(C, Topic, <<"s">>, 10, 1, earliest),
    flow(C, 10, 1),
    Frame = recv_raw(C),
    {ok, #{type := message}, Tail} = pulsar_codec:decode_frame(Frame),
    {ok, DeliveredMeta, <<"x">>} = pulsar_codec:decode_payload(Tail),
    ?assertEqual(5678, maps:get(event_time, DeliveredMeta)),
    ?assertEqual(<<"ordering-key">>, maps:get(ordering_key, DeliveredMeta)),
    ?assertEqual(true, maps:get(null_value, DeliveredMeta)),
    ?assertEqual(undefined, maps:get(num_messages_in_batch, DeliveredMeta, undefined)),
    ok.

%% A client that batches even a single message -- pulsar-client-go does that by
%% default -- sends `num_messages_in_batch = 1' together with the single-message
%% framing `[size][SingleMessageMetadata][payload]'. The store must unwrap that
%% framing: otherwise the metadata bytes become the message value for every
%% consumer. The bare-payload case (`num_messages_in_batch' set without the
%% framing) is pinned by `pulsar_metadata_round_trips' above and must keep its
%% payload untouched.
single_message_batch_payload_is_unwrapped(Config) ->
    C = connect(Config),
    connect_ok(C),
    Topic = <<"single.batch.payload">>,
    producer(C, Topic, 1, 1, <<"p">>),
    Outer = #{producer_name => <<"p">>, sequence_id => 0,
              publish_time => 1234, num_messages_in_batch => 1,
              uncompressed_size => 5},
    #{type := send_receipt} =
        send_with_metadata(C, 1, 0, 1, Outer,
                           single_ordering(<<"inner">>, 3, <<"inner-order">>)),
    [Stored] = read_topic(Topic),
    ?assertEqual(<<"inner">>, Stored#broker_message.payload),
    Proto = maps:get(<<"pulsar">>, Stored#broker_message.proto_meta),
    %% The inner single-message metadata wins over the outer one.
    ?assertEqual(3, maps:get(sequence_id, Proto)),
    ?assertEqual(<<"inner-order">>, maps:get(ordering_key, Proto)),
    subscribe(C, Topic, <<"s">>, 10, 1, earliest),
    flow(C, 10, 1),
    Frame = recv_raw(C),
    {ok, #{type := message}, Tail} = pulsar_codec:decode_frame(Frame),
    {ok, DeliveredMeta, <<"inner">>} = pulsar_codec:decode_payload(Tail),
    ?assertEqual(undefined,
                 maps:get(num_messages_in_batch, DeliveredMeta, undefined)),
    ?assertEqual(<<"inner-order">>, maps:get(ordering_key, DeliveredMeta)),
    ok.

handshake_timeout_closes_a_silent_connection(Config) ->
    application:set_env(broker_proto_pulsar, handshake_timeout_ms, 50),
    C = connect(Config),
    ?assertEqual({error, closed}, gen_tcp:recv(C#c.s, 0, 2000)),
    ok.

preconnect_traffic_does_not_extend_the_handshake_deadline(Config) ->
    ok = application:set_env(broker_proto_pulsar, handshake_timeout_ms, 250),
    C = connect(Config),
    ?assertEqual({error, closed}, traffic_until_handshake_closes(C#c.s, 20)),
    ok.

traffic_until_handshake_closes(S, 0) ->
    gen_tcp:recv(S, 0, 2000);
traffic_until_handshake_closes(S, Left) ->
    case gen_tcp:send(S, command(18, 18, [])) of
        ok ->
            case gen_tcp:recv(S, 0, 200) of
                {error, closed} -> {error, closed};
                {error, timeout} -> traffic_until_handshake_closes(S, Left - 1);
                {ok, _} -> traffic_until_handshake_closes(S, Left - 1)
            end;
        {error, closed} -> {error, closed};
        {error, _} -> gen_tcp:recv(S, 0, 2000)
    end.

idle_timeout_closes_an_unresponsive_connection(Config) ->
    application:set_env(broker_proto_pulsar, idle_timeout_ms, 50),
    C = connect(Config),
    connect_ok(C),
    ?assertEqual({error, closed}, gen_tcp:recv(C#c.s, 0, 2000)),
    ok.

ping_resets_the_idle_deadline(Config) ->
    application:set_env(broker_proto_pulsar, idle_timeout_ms, 300),
    C = connect(Config),
    connect_ok(C),
    timer:sleep(180),
    send_simple(C, command(18, 18, [])),
    ?assertEqual(#{type => pong}, recv(C)),
    timer:sleep(180),
    send_simple(C, command(18, 18, [])),
    ?assertEqual(#{type => pong}, recv(C)),
    ok.

ack_timeout_redelivers_an_unacknowledged_message(Config) ->
    ok = application:set_env(broker_proto_pulsar, sweep_interval_ms, infinity),
    application:set_env(broker_proto_pulsar, ack_timeout_ms, 50),
    C = connect(Config),
    connect_ok(C),
    producer(C, <<"ack.timeout">>, 1, 1, <<"p">>),
    send_one(C, 1, 0, <<"retry">>),
    subscribe(C, <<"ack.timeout">>, <<"s">>, 10, 1, earliest),
    flow(C, 10, 1),
    ?assertEqual({0, <<"retry">>}, recv_message(C)),
    flow(C, 10, 1),
    timer:sleep(100),
    {_Subs, _After} = pulsar_subscriptions:sweep_now(),
    {ok, #{type := message, redelivery_count := 1}, _} =
        pulsar_codec:decode_frame(recv_raw(C)),
    ok.

negative_ack_redelivers_the_requested_message(Config) ->
    C = connect(Config),
    connect_ok(C),
    producer(C, <<"nack">>, 1, 1, <<"p">>),
    send_one(C, 1, 0, <<"retry">>),
    subscribe(C, <<"nack">>, <<"s">>, 10, 1, earliest),
    flow(C, 10, 1),
    ?assertEqual({0, <<"retry">>}, recv_message(C)),
    send_simple(C, command(20, 20, [varint(1, 10),
                                   msg(2, message_id(0))])),
    ?assertEqual(0, wait_unacked(<<"t0">>, <<"nack">>, <<"s">>, 0)),
    flow(C, 10, 1),
    ?assertEqual({0, <<"retry">>}, recv_message(C)),
    ok.

ack_response_error_is_structured(Config) ->
    Topic = <<"ack.response.error">>,
    ok = seed_message(<<"pulsar/", Topic/binary>>, <<"t1">>, <<"pending">>),
    allow_consume(Topic),
    C = authed_connect(Config),
    subscribe(C, Topic, <<"s">>, 10, 1, earliest),
    flow(C, 10, 1),
    ?assertEqual({0, <<"pending">>}, recv_message(C)),
    application:set_env(broker_security, acl, deny),
    send_simple(C, command(10, 10, [varint(1, 10), varint(2, 0),
                                   msg(3, message_id(0)), varint(8, 74)])),
    #{type := ack_response, consumer_id := 10, request_id := 74,
      error := 4, message := <<"ack rejected">>} = recv(C),
    ok.

compressed_send_is_rejected_without_appending(Config) ->
    C = connect(Config),
    connect_ok(C),
    producer(C, <<"compressed">>, 1, 1, <<"p">>),
    Meta = pulsar_codec:encode_message_metadata(
             #{producer_name => <<"p">>, sequence_id => 0, publish_time => 1,
               compression => 1, uncompressed_size => 1}),
    Frame = pulsar_codec:encode_payload_frame(
              base_command(6, 6, [varint(1, 1), varint(2, 0), varint(3, 1)]),
              Meta, <<"x">>),
    send_simple(C, Frame),
    #{type := error, request_id := 0, error := 10} = recv(C),
    ?assertEqual([], read_topic(<<"compressed">>)),
    ok.

key_shared_subscribe_is_rejected(Config) ->
    C = connect(Config),
    connect_ok(C),
    send_simple(C, command(4, 4, [str(1, <<"keyshared">>), str(2, <<"s">>),
                                 varint(3, 3), varint(4, 10), varint(5, 75)])),
    #{type := error, request_id := 75, error := 10} = recv(C),
    ?assertEqual([], pulsar_subscriptions:stats()),
    ok.

restart_storage(Config) ->
    stop_all(),
    {ok, _} = application:ensure_all_started(broker_storage),
    ok = create_partitions(),
    {ok, _} = application:ensure_all_started(broker_proto_pulsar),
    [{port, listener_port()} | Config].

allow_consume(Topic) ->
    ok = application:set_env(
           broker_security, acl,
           [#{effect => allow, principal => <<"alice">>, action => subscribe,
              pattern => <<"pulsar/", Topic/binary>>}]).

queue_revoked_operation(C, Registry, Frame, Predicate) ->
    ok = sys:suspend(Registry),
    try
        ok = send_simple(C, Frame),
        ok = wait_for_registry_call(Registry, Predicate),
        ok = application:set_env(broker_security, acl, deny)
    after
        ok = sys:resume(Registry)
    end,
    ok.

wait_for_registry_restart(Old) ->
    wait_for_registry_restart(Old, 100).

wait_for_registry_restart(_Old, 0) ->
    exit({registry_not_restarted, whereis(pulsar_subscriptions)});
wait_for_registry_restart(Old, N) ->
    case whereis(pulsar_subscriptions) of
        New when is_pid(New), New =/= Old -> New;
        _ -> timer:sleep(20), wait_for_registry_restart(Old, N - 1)
    end.

wait_for_registry_calls(Pid, Predicates) ->
    wait_for_registry_calls(Pid, Predicates,
                            erlang:monotonic_time(millisecond) + 5000).

wait_for_registry_calls(Pid, Predicates, Deadline) ->
    {messages, Messages} = process_info(Pid, messages),
    Now = erlang:monotonic_time(millisecond),
    case lists:all(fun(Predicate) -> lists:any(Predicate, Messages) end,
                   Predicates) of
        true -> ok;
        false when Now >= Deadline ->
            exit({registry_calls_not_queued, Messages});
        false ->
            erlang:yield(),
            wait_for_registry_calls(Pid, Predicates, Deadline)
    end.

wait_for_registry_call(Pid, Predicate) ->
    wait_for_registry_call(Pid, Predicate,
                           erlang:monotonic_time(millisecond) + 5000).

wait_for_registry_call(Pid, Predicate, Deadline) ->
    {messages, Messages} = process_info(Pid, messages),
    Now = erlang:monotonic_time(millisecond),
    case lists:any(Predicate, Messages) of
        true -> ok;
        false when Now >= Deadline ->
            exit({registry_call_not_queued, Messages});
        false ->
            erlang:yield(),
            wait_for_registry_call(Pid, Predicate, Deadline)
    end.

setup_producer(C, Topic, ProducerId) ->
    #{type := producer_success} = producer(C, Topic, ProducerId, ProducerId, <<"p">>),
    ok.

assert_no_message(_C = #c{s = S}) ->
    ?assertEqual({error, timeout}, gen_tcp:recv(S, 0, 150)).

last_message_id(C, ConsumerId, RequestId) ->
    send_simple(C, command(29, 29, [varint(1, ConsumerId), varint(2, RequestId)])),
    #{type := last_message_id_response, request_id := RequestId,
      message_id := EntryId} = recv(C),
    EntryId.

ack(C, ConsumerId, EntryId) ->
    send_simple(C, command(10, 10, [varint(1, ConsumerId), varint(2, 0),
                                    msg(3, message_id(EntryId))])),
    ok.

seek(C, ConsumerId, EntryId, RequestId) ->
    send_simple(C, command(28, 28, [varint(1, ConsumerId), varint(2, RequestId),
                                    msg(3, message_id(EntryId))])),
    #{type := success, request_id := RequestId} = recv(C),
    %% A committed SEEK closes the consumer (the Pulsar handshake real clients
    %% rely on): SUCCESS, then CommandCloseConsumer for the same consumer. The
    %% subscription stays with its cursor at the seeked position.
    #{type := close_consumer, consumer_id := ConsumerId} = recv(C),
    ok.

%% Resubscribe the consumer a SEEK just closed, keeping its id, topic and
%% subscription. Like the real clients, no initial position matters here: the
%% durable subscription already exists, so the broker resumes its cursor.
resubscribe(C, Topic, Sub, ConsumerId, RequestId) ->
    resubscribe(C, Topic, Sub, ConsumerId, RequestId, exclusive).

resubscribe(C, Topic, Sub, ConsumerId, RequestId, Type) ->
    TypeId = case Type of shared -> 1; failover -> 2; exclusive -> 0 end,
    send_simple(C, command(4, 4, [str(1, Topic), str(2, Sub),
                                  varint(3, TypeId),
                                  varint(4, ConsumerId),
                                  varint(5, RequestId),
                                  str(6, <<"consumer">>),
                                  varint(13, 1)])),
    #{type := success, request_id := RequestId} = recv(C),
    ok.

metadata_request(C, Topic, RequestId) ->
    send_simple(C, command(21, 21, [str(1, Topic), varint(2, RequestId)])),
    recv(C).

lookup_request(C, Topic, RequestId) ->
    send_simple(C, command(23, 23, [str(1, Topic), varint(2, RequestId),
                                    varint(3, 0)])),
    recv(C).

subscribe_request(C, Topic, ConsumerId, RequestId) ->
    send_simple(C, command(4, 4, [str(1, Topic), str(2, <<"s">>),
                                  varint(3, 0), varint(4, ConsumerId),
                                  varint(5, RequestId)])),
    recv(C).

wait_unacked(Tenant, Topic, Sub, Expected) ->
    wait_unacked(Tenant, Topic, Sub, Expected, 100).

wait_for_no_subscriptions(0) ->
    ?assertEqual([], pulsar_subscriptions:stats());
wait_for_no_subscriptions(N) ->
    case pulsar_subscriptions:stats() of
        [] -> ok;
        _ ->
            timer:sleep(20),
            wait_for_no_subscriptions(N - 1)
    end.

wait_unacked(_Tenant, _Topic, _Sub, _Expected, 0) ->
    {still_unacked, pulsar_subscriptions:stats()};
wait_unacked(Tenant, Topic, Sub, Expected, N) ->
    case [Unacked || {T, Tp, S, _C, _Next, _Scan, Unacked, _R} <-
                         pulsar_subscriptions:stats(),
                     T =:= Tenant, Tp =:= Topic, S =:= Sub] of
        [Expected] -> Expected;
        _ -> timer:sleep(20), wait_unacked(Tenant, Topic, Sub, Expected, N - 1)
    end.

wait_watermark(Expected) ->
    wait_watermark(Expected, 100).

wait_watermark(_Expected, 0) ->
    {watermark_unavailable, broker_queue:watermarks(?PARTITION)};
wait_watermark(Expected, N) ->
    case broker_queue:watermarks(?PARTITION) of
        {ok, _Committed, High} when High >= Expected -> ok;
        _ -> timer:sleep(10), wait_watermark(Expected, N - 1)
    end.

%%%_* Byte-level client -----------------------------------------------------

connect(Config) ->
    Port = ?config(port, Config),
    {ok, S} = gen_tcp:connect({127, 0, 0, 1}, Port,
                              [binary, {active, false}, {packet, 4}], 5000),
    #c{s = S, port = Port}.

csock(#{s := S}) -> S.

connect_ok(C) ->
    send_simple(C, connect_fields()),
    #{type := connected} = recv(C),
    ok.

%%%_* S12-B: the node-level admission gate (ADR-032 D7) -----------------------

%% CONNECT is Pulsar's first frame, so it is the first point a refusal can be an
%% ERROR command rather than a bare close. Pulsar's server error table has no
%% capacity code, so the frame carries ERROR_UNKNOWN (0) and a message that says
%% what happened -- inventing a code the official client cannot map would be
%% worse than an honest 0.
over_capacity_is_refused_with_an_error_command(Config) ->
    ok = application:set_env(broker_security, limits, #{max_connections => 1}),
    Holder = connect(Config),
    ok = connect_ok(Holder),
    Refused = connect(Config),
    send_simple(Refused, connect_fields()),
    #{type := error, request_id := 0, error := 0, message := Msg} = recv(Refused),
    ?assertEqual(<<"broker is at connection capacity">>, Msg),
    %% The holder is still served.
    send_simple(Holder, command(18, 18, [])),
    #{type := pong} = recv(Holder),
    ok.

a_released_slot_is_usable_again(Config) ->
    ok = application:set_env(broker_security, limits, #{max_connections => 1}),
    Holder = connect(Config),
    ok = connect_ok(Holder),
    Refused = connect(Config),
    send_simple(Refused, connect_fields()),
    #{type := error} = recv(Refused),
    gen_tcp:close(Holder#c.s),
    ok = wait_admission_released(),
    Again = connect(Config),
    ok = connect_ok(Again),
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

recv(#c{s = S}) ->
    {ok, Frame} = gen_tcp:recv(S, 0, 10000),
    {ok, Decoded, _Tail} = pulsar_codec:decode_frame(Frame),
    Decoded.

recv_message(C) ->
    Frame = recv_raw(C),
    {ok, #{type := message} = Decoded, Tail} = pulsar_codec:decode_frame(Frame),
    {ok, _Meta, Payload} = pulsar_codec:decode_payload(Tail),
    {maps:get(message_id, Decoded), Payload}.

recv_raw(#c{s = S}) ->
    {ok, Frame} = gen_tcp:recv(S, 0, 10000),
    Frame.

send_simple(C, Frame) ->
    ok = gen_tcp:send(C#c.s, Frame).

producer(C, Topic, ProducerId, RequestId, Name) ->
    send_simple(C, command(5, 5, [str(1, Topic), varint(2, ProducerId),
                                  varint(3, RequestId), str(4, Name)])),
    recv(C).

subscribe(C, Topic, Sub, ConsumerId, RequestId, InitialPosition) ->
    Pos = case InitialPosition of earliest -> 1; latest -> 0 end,
    send_simple(C, command(4, 4, [str(1, Topic), str(2, Sub),
                                  varint(3, 0),            % Exclusive
                                  varint(4, ConsumerId),
                                  varint(5, RequestId),
                                  str(6, <<"consumer">>),
                                  varint(13, Pos)])),
    #{type := success, request_id := RequestId} = recv(C),
    ok.

subscribe_type(C, Topic, ConsumerId, RequestId, Type) ->
    subscribe_type(C, Topic, ConsumerId, RequestId, Type, latest).

subscribe_type(C, Topic, ConsumerId, RequestId, Type, InitialPosition) ->
    TypeId = case Type of shared -> 1; failover -> 2; exclusive -> 0 end,
    Pos = case InitialPosition of earliest -> 1; latest -> 0 end,
    send_simple(C, command(4, 4, [str(1, Topic), str(2, <<"s">>),
                                  varint(3, TypeId), varint(4, ConsumerId),
                                  varint(5, RequestId), varint(13, Pos)])),
    recv(C).

flow(C, ConsumerId, Permits) ->
    send_simple(C, command(11, 11, [varint(1, ConsumerId), varint(2, Permits)])),
    ok.

send_one(C, ProducerId, Seq, Payload) ->
    ok = send_one_no_recv(C, ProducerId, Seq, Payload),
    recv(C).

send_one_no_recv(C, ProducerId, Seq, Payload) ->
    Meta = pulsar_codec:encode_message_metadata(
             #{producer_name => <<"p">>, sequence_id => Seq,
               publish_time => 1700000000000 + Seq,
               uncompressed_size => byte_size(Payload)}),
    Frame = pulsar_codec:encode_payload_frame(
              base_command(6, 6, [varint(1, ProducerId), varint(2, Seq),
                                  varint(3, 1)]),
              Meta, Payload),
    gen_tcp:send(C#c.s, Frame).

send_batch(C, ProducerId, Seq, Count, Records) ->
    send_batch_highest(C, ProducerId, Seq, Count, 0, Records).

send_batch_highest(C, ProducerId, Seq, Count, Highest, Records) ->
    send_batch_payload(C, ProducerId, Seq, Count, iolist_to_binary(Records), Highest).

send_batch_payload(C, ProducerId, Seq, Count, Payload) ->
    send_batch_payload(C, ProducerId, Seq, Count, Payload, 0).

send_batch_payload(C, ProducerId, Seq, Count, Payload, Highest) ->
    Meta = pulsar_codec:encode_message_metadata(
             #{producer_name => <<"p">>, sequence_id => Seq,
               publish_time => 1700000000000,
               num_messages_in_batch => Count,
               uncompressed_size => byte_size(Payload)}),
    Frame = pulsar_codec:encode_payload_frame(
              base_command(6, 6, [varint(1, ProducerId), varint(2, Seq),
                                  varint(3, Count), varint(6, Highest)]),
              Meta, Payload),
    ok = gen_tcp:send(C#c.s, Frame),
    recv(C).

send_with_metadata(C, ProducerId, Seq, Count, Meta, Payload) ->
    Encoded = pulsar_codec:encode_message_metadata(Meta),
    Frame = pulsar_codec:encode_payload_frame(
              base_command(6, 6, [varint(1, ProducerId), varint(2, Seq),
                                  varint(3, Count)]), Encoded, Payload),
    ok = gen_tcp:send(C#c.s, Frame),
    recv(C).

connect_fields() ->
    command(2, 2, [str(1, <<"Pulsar-CT">>), varint(4, 15)]).

%% @doc The CONNECT frame with an auth method and its payload.  The payload
%% goes in field 3 (`auth_data'), the method name in field 5
%% (`auth_method_name').
connect_fields(Method, AuthData) ->
    command(2, 2, [str(1, <<"Pulsar-CT">>), varint(4, 15),
                    bin(3, AuthData), str(5, Method)]).

%%%_* Topic helpers ---------------------------------------------------------

read_topic(Topic) ->
    Destination = <<"pulsar/", Topic/binary>>,
    read_topic_page(0, Destination, []).

read_topic_page(Offset, Destination, Acc) ->
    case broker_queue:read_from(?PARTITION, Offset, 256) of
        {ok, [], _Next} -> lists:reverse(Acc);
        {ok, Page, Next} when Next > Offset ->
            Matches = [M || {_Off, #broker_message{destination = D} = M} <- Page,
                            D =:= Destination],
            read_topic_page(Next, Destination, lists:reverse(Matches, Acc));
        {ok, _Page, _Next} -> lists:reverse(Acc)
    end.

wait_unacked(Topic, Sub) ->
    wait_unacked(Topic, Sub, 100).

wait_unacked(Topic, Sub, N) ->
    case [Unacked || {_Tenant, T, S, _C, _Next, _Scan, Unacked, _R} <-
                         pulsar_subscriptions:stats(),
                     T =:= Topic, S =:= Sub] of
        [0] ->
            ok;
        _ when N =:= 0 ->
            {still_unacked, pulsar_subscriptions:stats()};
        _ ->
            timer:sleep(20),
            wait_unacked(Topic, Sub, N - 1)
    end.

%%%_* Frame builders -------------------------------------------------------

%% A BaseCommand with no size prefix (used inside encode_payload_frame/3).
base_command(Type, FieldNo, Fields) ->
    iolist_to_binary([varint(1, Type), msg(FieldNo, Fields)]).

%% A complete simple command frame: [command_size][BaseCommand].
command(Type, FieldNo, Fields) ->
    Base = base_command(Type, FieldNo, Fields),
    <<(byte_size(Base)):32/signed, Base/binary>>.

varint(Field, V) ->
    [key(Field, 0), uvarint(V band 16#FFFFFFFFFFFFFFFF)].

str(Field, Bin) ->
    [key(Field, 2), uvarint(byte_size(Bin)), Bin].

bin(Field, Bin) ->
    [key(Field, 2), uvarint(byte_size(Bin)), Bin].

msg(Field, Fields) ->
    Bin = iolist_to_binary(Fields),
    [key(Field, 2), uvarint(byte_size(Bin)), Bin].

key(Field, Wire) ->
    uvarint((Field bsl 3) bor Wire).

uvarint(V) when V < 128 -> [V];
uvarint(V) -> [(V band 127) bor 128 | uvarint(V bsr 7)].

message_id(EntryId) ->
    iolist_to_binary([varint(1, 1), varint(2, EntryId), varint(3, -1)]).

seed_message(Destination, Tenant, Payload) ->
    Msg = #broker_message{
             message_id = integer_to_binary(
                            erlang:unique_integer([positive, monotonic])),
             tenant_id = Tenant, destination = Destination, partition_id = 0,
             payload = Payload, payload_encoding = raw, headers = #{},
             proto_meta = #{}, persistence = durable, reliability = fsync,
             created_at = 1, expires_at = undefined, event = undefined},
    {ok, _} = broker_queue:append(0, Msg, fsync),
    ok.

%% One batched record: [meta_size][SingleMessageMetadata][payload].
single(Payload, Seq) ->
    single_meta(Payload, Seq, undefined).

single_ordering(Payload, Seq, OrderingKey) ->
    single_meta(Payload, Seq, OrderingKey).

single_meta(Payload, Seq, OrderingKey) ->
    Meta = iolist_to_binary([key(3, 0), uvarint(byte_size(Payload)),
                             key(8, 0), uvarint(Seq),
                             case OrderingKey of
                                 undefined -> [];
                                 _ -> str(7, OrderingKey)
                             end]),
    <<(byte_size(Meta)):32/signed, Meta/binary, Payload/binary>>.


single_partition_flag(Payload, Seq, Flag) ->
    Meta = iolist_to_binary([key(3, 0), uvarint(byte_size(Payload)),
                             key(6, 0), uvarint(case Flag of true -> 1; false -> 0 end),
                             key(8, 0), uvarint(Seq)]),
    <<(byte_size(Meta)):32/signed, Meta/binary, Payload/binary>>.

topic_connection_pid(Topic) ->
    [Pid || Pid <- erlang:processes(),
             {dictionary, Dict} <- [process_info(Pid, dictionary)],
             proplists:get_value('$initial_call', Dict) =:=
                 {pulsar_conn, init, 1},
             Consumers <- [element(11, sys:get_state(Pid))],
             lists:any(fun({_, {T, _, _}}) -> T =:= Topic end,
                       maps:to_list(Consumers))].

consumer_registration(Conn, ConsumerId, Topic, Sub) ->
    Consumers = element(11, sys:get_state(Conn)),
    [Registration || {{Id, _Req}, {T, S, Registration}} <- maps:to_list(Consumers),
                      Id =:= ConsumerId, T =:= Topic, S =:= Sub].

wait_scan(Topic, Expected) -> wait_scan(Topic, Expected, 100).
wait_scan(_Topic, _Expected, 0) -> error(scan_timeout);
wait_scan(Topic, Expected, N) ->
    {st, Subs, _, _, _} = sys:get_state(pulsar_subscriptions),
    case maps:get(scan, maps:get({<<"t0">>, Topic, <<"s">>}, Subs)) of
        Expected -> ok;
        _ -> timer:sleep(20), wait_scan(Topic, Expected, N - 1)
    end.

wait_redeliver(Key, Expected) -> wait_redeliver(Key, Expected, 100).
wait_redeliver(_Key, _Expected, 0) -> error(redelivery_timeout);
wait_redeliver(Key, Expected, N) ->
    {st, Subs, _, _, _} = sys:get_state(pulsar_subscriptions),
    case length(maps:get(redeliver, maps:get(Key, Subs))) of
        Expected -> ok;
        _ -> timer:sleep(20), wait_redeliver(Key, Expected, N - 1)
    end.

registry_registration(Tenant, Topic, Sub, ConsumerId) ->
    {st, Subs, _, _, _} = sys:get_state(pulsar_subscriptions),
    S = maps:get({Tenant, Topic, Sub}, Subs),
    maps:get(registration, maps:get(ConsumerId, maps:get(consumers, S))).

test_flow(Tenant, Topic, Sub, ConsumerId, Permits) ->
    pulsar_subscriptions:flow(Tenant, Topic, Sub, ConsumerId, Permits,
                              registry_registration(Tenant, Topic, Sub, ConsumerId)).

test_ack(Tenant, Topic, Sub, ConsumerId, Type, Offsets) ->
    pulsar_subscriptions:ack(Tenant, Topic, Sub, ConsumerId, Type, Offsets,
                             registry_registration(Tenant, Topic, Sub, ConsumerId)).

test_ack(Tenant, Topic, Sub, ConsumerId, Type, Offsets, Registration) ->
    pulsar_subscriptions:ack(Tenant, Topic, Sub, ConsumerId, Type, Offsets,
                             Registration).

test_close_consumer(Tenant, Topic, Sub, ConsumerId) ->
    pulsar_subscriptions:close_consumer(
      Tenant, Topic, Sub, ConsumerId,
      registry_registration(Tenant, Topic, Sub, ConsumerId), self()).

test_close_consumer(Tenant, Topic, Sub, ConsumerId, Owner) ->
    pulsar_subscriptions:close_consumer(
      Tenant, Topic, Sub, ConsumerId,
      registry_registration(Tenant, Topic, Sub, ConsumerId), Owner).

wait_seek_worker(Conn, N) when N > 0 ->
    case element(12, sys:get_state(Conn)) of
        {_Worker, _, _, _, _, _, _, _} = Pending -> Pending;
        _ -> timer:sleep(20), wait_seek_worker(Conn, N - 1)
    end;
wait_seek_worker(_Conn, 0) -> error(seek_worker_timeout).

wait_seek_participant(Pid, N) when N > 0 ->
    {st, _Subs, _IdentityBytes, _After, Waits} = sys:get_state(pulsar_subscriptions),
    case lists:any(fun(#{pids := Pids}) -> maps:is_key(Pid, Pids) end,
                   maps:values(Waits)) of
        true -> ok;
        false -> timer:sleep(20), wait_seek_participant(Pid, N - 1)
    end;
wait_seek_participant(_Pid, 0) -> error(seek_participant_timeout).

stale_seek_registration_cannot_overwrite_reused_consumer_id(Config) ->
    C = connect(Config),
    connect_ok(C),
    Topic = <<"seek.stale.registration">>,
    subscribe(C, Topic, <<"s">>, 10, 1, earliest),
    [Conn] = topic_connection_pid(Topic),
    OldRegistration = consumer_registration(Conn, 10, Topic, <<"s">>),
    send_simple(C, command(12, 12, [varint(1, 10), varint(2, 2)])),
    #{type := success, request_id := 2} = recv(C),
    subscribe(C, Topic, <<"s">>, 10, 3, earliest),
    CurrentRegistration = consumer_registration(Conn, 10, Topic, <<"s">>),
    ?assertNotEqual(OldRegistration, CurrentRegistration),
    NewRegistration = make_ref(),
    Conn ! {pulsar_registration, 10, Topic, <<"s">>, OldRegistration,
            NewRegistration, make_ref()},
    send_simple(C, command(18, 18, [])),
    #{type := pong} = recv(C),
    ?assertEqual(CurrentRegistration,
                 consumer_registration(Conn, 10, Topic, <<"s">>)),
    ok.

stale_seek_result_cannot_overwrite_a_newer_generation(Config) ->
    A = connect(Config),
    B = connect(Config),
    connect_ok(A),
    connect_ok(B),
    Topic = <<"seek.stale.result">>,
    #{type := success} = subscribe_type(A, Topic, 10, 1, shared, earliest),
    #{type := success} = subscribe_type(B, Topic, 11, 2, shared, earliest),
    {st, Subs, _, _, _} = sys:get_state(pulsar_subscriptions),
    Consumers = maps:get(consumers, maps:get({<<"t0">>, Topic, <<"s">>}, Subs)),
    AConn = maps:get(pid, maps:get(10, Consumers)),
    BConn = maps:get(pid, maps:get(11, Consumers)),
    OldRegistration = maps:get(registration, maps:get(10, Consumers)),
    ok = sys:suspend(BConn),
    try
        send_simple(A, command(28, 28, [varint(1, 10), varint(2, 91),
                                        msg(3, message_id(0))])),
        {Worker, _Monitor, 10, Topic, <<"s">>, _Previous, Pending, _Request} =
            wait_seek_worker(AConn, 100),
        NewRegistration = make_ref(),
        ?assertMatch({seek_pending, _, _}, Pending),
        [Current] = consumer_registration(AConn, 10, Topic, <<"s">>),
        AConn ! {pulsar_registration, 10, Topic, <<"s">>, Current,
                 NewRegistration, make_ref()},
        send_simple(A, command(18, 18, [])),
        #{type := pong} = recv(A),
        AConn ! {seek_result, Worker, {ok, 1, #{10 => OldRegistration}}},
        send_simple(A, command(18, 18, [])),
        #{type := success, request_id := 91} = recv(A),
        #{type := pong} = recv(A),
        ?assertEqual([NewRegistration], consumer_registration(AConn, 10, Topic, <<"s">>))
    after
        ok = sys:resume(BConn)
    end,
    ok.

recreated_consumer_rejects_stale_cumulative_ack(Config) ->
    C = connect(Config),
    connect_ok(C),
    Topic = <<"ack.incarnation">>,
    producer(C, Topic, 1, 1, <<"p">>),
    send_one(C, 1, 0, <<"m0">>),
    subscribe(C, Topic, <<"s">>, 10, 1, earliest),
    {st, Subs, _, _, _} = sys:get_state(pulsar_subscriptions),
    OldConsumer = maps:get(10, maps:get(consumers,
                          maps:get({<<"t0">>, Topic, <<"s">>}, Subs))),
    OldRegistration = maps:get(registration, OldConsumer),
    send_simple(C, command(16, 16, [varint(1, 10), varint(2, 2)])),
    #{type := success, request_id := 2} = recv(C),
    subscribe(C, Topic, <<"s">>, 10, 3, earliest),
    flow(C, 10, 1),
    ?assertEqual({0, <<"m0">>}, recv_message(C)),
    ?assertEqual(1, wait_unacked(<<"t0">>, Topic, <<"s">>, 1)),
    ?assertEqual({error, 13},
                 test_ack(<<"t0">>, Topic, <<"s">>, 10,
                          cumulative, [0], OldRegistration)),
    ?assertEqual({error, 13},
                 pulsar_subscriptions:flow(<<"t0">>, Topic, <<"s">>, 10, 1,
                                           OldRegistration)),
    ?assertEqual({error, 13},
                 pulsar_subscriptions:negative_ack(<<"t0">>, Topic, <<"s">>, 10,
                                                    [0], OldRegistration)),
    ?assertEqual({error, 13},
                 pulsar_subscriptions:seek(<<"t0">>, Topic, <<"s">>, 10, -1,
                                           OldRegistration, self())),
    ?assertEqual({error, 13},
                 pulsar_subscriptions:unsubscribe(<<"t0">>, Topic, <<"s">>, 10,
                                                  OldRegistration)),
    ?assertEqual({error, 13},
                 pulsar_subscriptions:close_consumer(<<"t0">>, Topic, <<"s">>, 10,
                                                     OldRegistration,
                                                     maps:get(pid, OldConsumer))),
    ?assertEqual(1, wait_unacked(<<"t0">>, Topic, <<"s">>, 1)),
    ?assertNotEqual(OldRegistration, consumer_registration(
                                    maps:get(pid, OldConsumer), 10, Topic, <<"s">>)),
    ok.

truncated_history_is_not_assigned_reused_logical_ids(Config) ->
    A = connect(Config),
    B = connect(Config),
    connect_ok(A),
    connect_ok(B),
    Topic = <<"retention.logical.id">>,
    producer(A, Topic, 1, 1, <<"p">>),
    producer(A, <<"retention.foreign">>, 2, 2, <<"p">>),
    #{message_id := 0} = send_one(A, 1, 0, <<"removed">>),
    send_one(A, 2, 0, <<"foreign">>),
    #{message_id := 1} = send_one(A, 1, 1, <<"retained">>),
    {ok, #{backend := broker_storage_wal, handle := Handle}} =
        broker_queue_store:lookup(0),
    ok = broker_storage_wal:advance_committed(Handle, 3),
    ok = broker_storage_wal:truncate(Handle, 3),
    producer(B, Topic, 1, 1, <<"p">>),
    send_one_no_recv(B, 1, 0, <<"after-truncation">>),
    ?assertEqual({error, closed}, gen_tcp:recv(B#c.s, 0, 2000)),
    ok.

subscription_rejects_missing_logical_history(Config) ->
    C = connect(Config),
    connect_ok(C),
    Topic = <<"retention.subscription">>,
    producer(C, Topic, 1, 1, <<"p">>),
    producer(C, <<"retention.subscription.foreign">>, 2, 2, <<"p">>),
    send_one(C, 1, 0, <<"removed">>),
    send_one(C, 2, 0, <<"foreign">>),
    send_one(C, 1, 1, <<"retained">>),
    {ok, #{backend := broker_storage_wal, handle := Handle}} =
        broker_queue_store:lookup(0),
    ok = broker_storage_wal:advance_committed(Handle, 3),
    ok = broker_storage_wal:truncate(Handle, 3),
    send_simple(C, command(4, 4, [str(1, Topic), str(2, <<"latest">>),
                                  varint(3, 0), varint(4, 10), varint(5, 1),
                                  varint(13, 0)])),
    #{type := error, error := 0} = recv(C),
    send_simple(C, command(4, 4, [str(1, Topic), str(2, <<"earliest">>),
                                  varint(3, 0), varint(4, 11), varint(5, 2),
                                  varint(13, 1)])),
    #{type := error, error := 0} = recv(C),
    ?assertEqual([], pulsar_subscriptions:stats()),
    ok.

consumer_identity_bytes_are_bounded(Config) ->
    ok = application:set_env(broker_proto_pulsar, max_consumer_identity_bytes, 1),
    C = connect(Config),
    connect_ok(C),
    send_simple(C, command(4, 4, [str(1, <<"c">>), str(2, <<"s">>),
                                  varint(3, 0), varint(4, 10), varint(5, 1),
                                  varint(13, 1)])),
    #{type := error, error := 5} = recv(C),
    ok.

subscription_identity_bytes_are_bounded(Config) ->
    ok = application:set_env(broker_proto_pulsar, max_subscription_identity_bytes, 1),
    C = connect(Config),
    connect_ok(C),
    send_simple(C, command(4, 4, [str(1, <<"c">>), str(2, <<"s">>),
                                  varint(3, 0), varint(4, 10), varint(5, 1),
                                  varint(13, 1)])),
    #{type := error, error := 5} = recv(C),
    ok.

subscription_identity_bytes_are_released(_Config) ->
    Topic = <<"released">>, Sub = <<"s">>,
    Quota = byte_size(Topic) + byte_size(Sub),
    ok = application:set_env(broker_proto_pulsar, max_subscription_identity_bytes, Quota),
    Subscribe = fun() -> pulsar_subscriptions:subscribe(
                        <<"t0">>, Topic, Sub, shared, 10, self(), false,
                        earliest, fun() -> true end) end,
    {ok, Registration} = Subscribe(),
    ok = pulsar_subscriptions:close_consumer(<<"t0">>, Topic, Sub, 10,
                                             Registration, self()),
    {st, #{}, 0, _After, _Waits} = sys:get_state(pulsar_subscriptions),
    {ok, _Registration} = Subscribe(),
    ok = test_close_consumer(<<"t0">>, Topic, Sub, 10),
    ok.

seek_latest_starts_after_existing_messages(Config) ->
    C = connect(Config), connect_ok(C),
    Topic = <<"seek.latest">>,
    producer(C, Topic, 1, 1, <<"p">>),
    send_one(C, 1, 0, <<"old">>),
    subscribe(C, Topic, <<"s">>, 10, 1, earliest),
    send_simple(C, command(28, 28, [varint(1, 10), varint(2, 91),
                                    msg(3, message_id(9223372036854775807))])),
    #{type := success} = recv(C),
    #{type := close_consumer, consumer_id := 10} = recv(C),
    resubscribe(C, Topic, <<"s">>, 10, 92),
    send_one(C, 1, 1, <<"new">>),
    flow(C, 10, 1),
    ?assertEqual({1, <<"new">>}, recv_message(C)).

pending_seek_rejects_close_and_unsubscribe(Config) ->
    C = connect(Config), connect_ok(C),
    Topic = <<"seek.pending.lifecycle">>,
    subscribe(C, Topic, <<"s">>, 10, 1, earliest),
    Registry = whereis(pulsar_subscriptions),
    sys:suspend(Registry),
    send_simple(C, command(28, 28, [varint(1, 10), varint(2, 91),
                                    msg(3, message_id(0))])),
    timer:sleep(50),
    send_simple(C, command(16, 16, [varint(1, 10), varint(2, 92)])),
    #{type := error, error := 5} = recv(C),
    send_simple(C, command(12, 12, [varint(1, 10), varint(2, 93)])),
    #{type := error, error := 5} = recv(C),
    sys:resume(Registry),
    #{type := success, request_id := 91} = recv(C),
    #{type := close_consumer, consumer_id := 10} = recv(C),
    resubscribe(C, Topic, <<"s">>, 10, 92),
    send_simple(C, command(28, 28, [varint(1, 10), varint(2, 94),
                                    msg(3, message_id(9223372036854775807))])),
    #{type := success, request_id := 94} = recv(C),
    #{type := close_consumer, consumer_id := 10} = recv(C),
    resubscribe(C, Topic, <<"s">>, 10, 93),
    send_simple(C, command(16, 16, [varint(1, 10), varint(2, 95)])),
    #{type := success, request_id := 95} = recv(C).

shared_unsubscribe_cancels_a_rotated_seek(Config) ->
    A = connect(Config), B = connect(Config),
    connect_ok(A), connect_ok(B),
    Topic = <<"seek.shared.cancel">>,
    #{type := success} = subscribe_type(A, Topic, 10, 1, shared, earliest),
    #{type := success} = subscribe_type(B, Topic, 11, 2, shared, earliest),
    {st, Subs, _, _, _} = sys:get_state(pulsar_subscriptions),
    Consumers = maps:get(consumers,
                         maps:get({<<"t0">>, Topic, <<"s">>}, Subs)),
    BConn = maps:get(pid, maps:get(11, Consumers)),
    ok = sys:suspend(BConn),
    try
        send_simple(A, command(28, 28, [varint(1, 10), varint(2, 91),
                                        msg(3, message_id(0))])),
        %% The barrier waits for B's connection, which cannot apply the rotated
        %% registration while suspended. That keeps the seek pending, so the
        %% unsubscribe below hits the cancellation path instead of racing a
        %% committed seek.
        ok = wait_seek_participant(BConn, 100),
        %% The seek already rotated B's registry-side registration; the
        %% unsubscribe must present that incarnation, not the stale local one.
        {st, Subs1, _, _, _} = sys:get_state(pulsar_subscriptions),
        Rotated = maps:get(registration,
                           maps:get(11, maps:get(consumers,
                                                 maps:get({<<"t0">>, Topic, <<"s">>},
                                                          Subs1)))),
        ok = pulsar_subscriptions:unsubscribe(<<"t0">>, Topic, <<"s">>, 11,
                                              Rotated),
        #{type := error, request_id := 91, error := 12} = recv(A)
    after
        ok = sys:resume(BConn)
    end,
    %% A cancelled seek never sends CommandCloseConsumer: the client keeps its
    %% consumer, which is why the reply is an error rather than a close.
    assert_no_message(A),
    ok.

wait_consumer_removed(Conn, ConsumerId, Topic) ->
    wait_consumer_removed(Conn, ConsumerId, Topic, 100).

wait_consumer_removed(_Conn, _ConsumerId, _Topic, 0) ->
    error(consumer_removal_timeout);
wait_consumer_removed(Conn, ConsumerId, Topic, N) ->
    Consumers = element(11, sys:get_state(Conn)),
    case lists:any(fun({{Id, _}, {T, _, _}}) -> Id =:= ConsumerId andalso T =:= Topic end,
                   maps:to_list(Consumers)) of
        true -> timer:sleep(20), wait_consumer_removed(Conn, ConsumerId, Topic, N - 1);
        false -> ok
    end.

wait_seek_registration(Conn, ConsumerId, Topic) -> wait_seek_registration(Conn, ConsumerId, Topic, 100).
wait_seek_registration(_Conn, _ConsumerId, _Topic, 0) -> error(seek_registration_timeout);
wait_seek_registration(Conn, ConsumerId, Topic, N) ->
    Consumers = element(11, sys:get_state(Conn)),
    case maps:get({ConsumerId, 1}, Consumers, undefined) of
        {Topic, _, {seek_pending, _, _}} -> timer:sleep(20), wait_seek_registration(Conn, ConsumerId, Topic, N - 1);
        {Topic, _, _Registration} -> ok;
        _ -> timer:sleep(20), wait_seek_registration(Conn, ConsumerId, Topic, N - 1)
    end.

wait_registration_changed(Conn, ConsumerId, Topic, Previous) ->
    wait_registration_changed(Conn, ConsumerId, Topic, Previous, 100).
wait_registration_changed(_Conn, _ConsumerId, _Topic, _Previous, 0) ->
    error(registration_change_timeout);
wait_registration_changed(Conn, ConsumerId, Topic, Previous, N) ->
    Consumers = element(11, sys:get_state(Conn)),
    case maps:get({ConsumerId, 2}, Consumers, undefined) of
        {Topic, _, Registration} when Registration =/= Previous -> ok;
        _ -> timer:sleep(20),
             wait_registration_changed(Conn, ConsumerId, Topic, Previous, N - 1)
    end.

redelivery_count_increases(Config) ->
    C = connect(Config), connect_ok(C),
    Topic = <<"redelivery.count">>,
    producer(C, Topic, 1, 1, <<"p">>),
    send_one(C, 1, 0, <<"m">>),
    subscribe(C, Topic, <<"s">>, 10, 1, earliest),
    flow(C, 10, 1),
    {ok, #{redelivery_count := 0}, _} = pulsar_codec:decode_frame(recv_raw(C)),
    send_simple(C, command(20, 20, [varint(1, 10), msg(2, message_id(0))])),
    ?assertEqual(0, wait_unacked(<<"t0">>, Topic, <<"s">>, 0)),
    flow(C, 10, 1),
    {ok, #{redelivery_count := 1}, _} = pulsar_codec:decode_frame(recv_raw(C)).



seek_worker_failure_closes_the_connection(Config) ->
    C = connect(Config), connect_ok(C),
    Topic = <<"seek.worker.failure">>,
    producer(C, Topic, 1, 1, <<"p">>),
    send_one(C, 1, 0, <<"m">>),
    subscribe(C, Topic, <<"s">>, 10, 1, earliest),
    flow(C, 10, 1),
    ?assertEqual({0, <<"m">>}, recv_message(C)),
    Registry = whereis(pulsar_subscriptions),
    {st, Subs, _, _, _} = sys:get_state(Registry),
    Key = {<<"t0">>, Topic, <<"s">>},
    Before = maps:get(Key, Subs),
    Consumer = maps:get(10, maps:get(consumers, Before)),
    Conn = maps:get(pid, Consumer),
    ok = sys:suspend(Registry),
    send_simple(C, command(28, 28, [varint(1, 10), varint(2, 91),
                                    msg(3, message_id(0))])),
    {Worker, _, _, _, _, _, _, _} = wait_seek_worker(Conn, 100),
    exit(Worker, kill),
    ?assertEqual({error, closed}, gen_tcp:recv(C#c.s, 0, 2000)),
    sys:resume(Registry),
    _ = sys:get_state(Registry),
    ok = wait_redeliver(Key, 1),
    {st, Subs1, _, _, _} = sys:get_state(Registry),
    After = maps:get(Key, Subs1),
    ?assertEqual(maps:get(scan, Before), maps:get(scan, After)),
    ?assertEqual(maps:get(index, Before), maps:get(index, After)),
    ?assertEqual(maps:get(next, Before), maps:get(next, After)).
