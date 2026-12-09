%% @doc S5 AMQP 0-9-1 adapter over real sockets: handshake, channels,
%% exchanges/queues/bindings, publish/deliver/ack/nack, prefetch, channel
%% errors and frame-level robustness.
%%
%% The suite's client is intentionally byte-level: it speaks the documented
%% AMQP 0-9-1 subset directly. The Gate S5 evidence for a third-party client
%% comes from `test/protocol-compatibility/amqp/' (rabbitmq/amqp091-go).
-module(amqp_conn_SUITE).

-compile([export_all, nowarn_export_all]).

-include_lib("common_test/include/ct.hrl").
-include_lib("stdlib/include/assert.hrl").
-include_lib("broker_core/include/broker_message.hrl").

-define(N, 2).
-define(REF, {amqp, 0}).

-record(c, {s :: gen_tcp:socket(), buf = <<>> :: binary()}).

all() ->
    [handshake_and_channel_open,
     direct_publish_consume_ack,
     direct_routing_key_isolation,
     fanout_delivers_to_all,
     topic_star_and_hash,
     headers_exchange_routes_message_headers,
     headers_exchange_rejects_invalid_x_match,
     queue_unbind_stops_routing,
     queue_delete_then_passive_fails,
     passive_missing_exchange_is_channel_error,
     nack_requeue_redelivers,
     prefetch_limits_unacked,
     multi_channel_isolation,
     vhosts_isolate_topology_and_messages,
     vhost_storage_names_do_not_collide,
     vhost_exclusive_queue_cleanup_uses_scoped_storage,
     unknown_vhost_is_refused,
     connection_close_gets_close_ok,
     heartbeat_frame_is_accepted,
     heartbeat_is_negotiated_and_enforced,
     heartbeat_zero_does_not_disable_a_nonzero_peer,
     bad_frame_end_stops_connection,
     a_valid_credential_is_accepted,
     a_wrong_credential_is_refused,
     require_auth_refuses_an_anonymous_connect,
     a_revoked_principal_live_amqp_session_is_evicted,
     a_revoked_principal_anonymous_amqp_session_survives,
     %% S12-B: node view + admission gate.
     connections_current_tracks_the_connection_lifecycle,
     over_capacity_is_refused_with_connection_close,
     a_released_slot_is_usable_again,
     %% Compatibility remediation (docs/compatibility RQ items).
     auth_close_carries_a_short_reply_code,
     mandatory_unroutable_gets_basic_return,
     publish_to_missing_exchange_is_404,
     immediate_publish_is_refused_540,
     confirm_select_acks_after_the_store,
     confirm_select_twice_keeps_the_sequence,
     tx_select_is_idempotent,
     tx_commit_makes_buffered_publish_visible,
     tx_rollback_discards_buffered_publish,
     tx_ack_is_deferred_until_commit,
     tx_rollback_preserves_unacked_delivery,
     tx_and_confirm_are_mutually_exclusive,
     tx_commit_without_select_is_540,
     recover_requeues_with_the_redelivered_flag,
     recover_without_requeue_keeps_unacked_messages,
     nack_requeue_sets_redelivered,
     basic_properties_roundtrip,
     unknown_method_is_refused_540,
     ack_unknown_delivery_tag_is_406,
     cancel_unknown_consumer_tag_is_404,
     cancel_keeps_inflight_deliveries_ackable,
     cancel_does_not_steal_another_channels_claims,
     cancel_releases_an_unused_backend_membership,
     channel_close_requeues_unacked_deliveries,
     channel_close_preserves_another_channels_membership,
     recover_without_quorum_keeps_the_delivery_tag,
     table_types_roundtrip,
     unknown_table_type_closes_with_503,
     basic_get_reads_the_backlog_and_then_answers_empty,
     queue_purge_counts_ready_and_preserves_unacked_tags,
     queue_purge_empty_missing_and_no_wait,
     queue_purge_isolated_in_a_shared_partition,
     queue_purge_survives_departure_and_broker_restart,
     queue_purge_handler_fences_a_recreated_queue,
     no_local_suppresses_same_connection_across_channels,
     no_local_suppresses_same_connection_but_not_other_connections,
     basic_get_is_not_subject_to_no_local,
     basic_get_handler_fences_a_recreated_queue,
     basic_get_acks_only_its_cross_destination_scan,
     backlog_published_before_consume_is_delivered,
     start_declares_implemented_capabilities,
     %% docs/security.md §4: the ACL gate on the publish and subscribe paths.
     acl_denies_a_publish_outside_the_rule,
     acl_allows_a_publish_inside_the_rule,
     acl_denies_a_subscribe_outside_the_rule,
     acl_allows_a_subscribe_inside_the_rule,
     acl_denies_a_purge_outside_the_rule,
     acl_denies_a_fanout_publish_without_a_partial_write,
     acl_gates_basic_get_before_claiming,
     acl_gates_queue_delete_before_removing_state,
     foreign_tenant_cannot_access_queue_topology_or_payload,
     basic_get_filters_foreign_tenant_records,
     consume_filters_foreign_tenant_records,
     queue_generation_fences_stale_ack,
     queue_generation_fences_stale_requeue,
     local_queue_generation_fences_stale_ack,
     stale_consumer_cannot_rejoin_recreated_queue,
     stale_consumer_retirement_sends_basic_cancel,
     queue_delete_cancels_consumers_before_recreation,
     exchange_redeclare_checks_durable_and_other_flags,
     exchange_delete_if_unused_checks_bindings,
     default_exchange_delete_is_refused,
     internal_exchange_refuses_direct_publish,
     exclusive_queue_refuses_another_connection,
     auto_delete_queue_is_removed_on_disconnect,
     channel_error_cleans_up_an_auto_delete_consumer,
     queue_declare_counts_consumers_across_connections,
     queue_delete_if_unused_checks_all_connections,
     queue_delete_if_empty_checks_ready_messages,
     exclusive_consume_refuses_an_existing_consumer,
     queue_delete_notifies_another_connection].

suite() -> [{timetrap, {seconds, 90}}].

init_per_suite(Config) ->
    _ = application:load(broker_storage),
    _ = application:load(broker_router),
    _ = application:load(broker_queue),
    _ = application:load(broker_subscription),
    _ = application:load(broker_event),
    _ = application:load(broker_security),
    _ = application:load(broker_retain),
    _ = application:load(broker_proto_amqp),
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
    ok = application:set_env(broker_subscription, cursor_max_regress, 64),
    ok = application:set_env(broker_subscription, cursor_flush_interval_ms, 20),
    ok = application:set_env(broker_subscription, inflight_flush_interval_ms, 20),
    ok = application:set_env(broker_subscription, shared_state_max, 4096),
    ok = application:set_env(broker_subscription, shared_per_consumer_max, 0),
    ok = application:set_env(broker_subscription, cluster_shared_rebalance, false),
    ok = application:set_env(broker_event, policy, pass_through),
    %% S7: the AMQP handshake's PLAIN credential resolves against the shared
    %% broker_security identity table, so the suite needs a user the test
    %% client's `guest/guest' can authenticate as.
    ok = application:set_env(broker_security, users,
                             [{<<"guest">>, #{password => <<"guest">>,
                                             tenant_id => <<"t0">>}},
                              {<<"bob">>, #{password => <<"bob">>,
                                            tenant_id => <<"t1">>}}]),
    ok = application:set_env(broker_security, acl, allow),
    %% S12-B: the admission gate's budget. Written in every case so a case that
    %% pushes it down to one cannot starve the next one.
    ok = application:set_env(broker_security, limits,
                             #{max_connections => infinity}),
    ok = application:set_env(broker_proto_amqp, listeners,
                             [#{port => 0, ref => ?REF,
                                num_acceptors => 4, max_connections => 128}]),
    ok = application:set_env(broker_proto_amqp, poll_ms, 25),
    ok = application:set_env(broker_proto_amqp, vhosts,
                             [<<"/">>, <<"a">>, <<"b">>, <<"a/b">>]),
    {ok, _} = application:ensure_all_started(broker_storage),
    ok = create_partitions(),
    {ok, _} = application:ensure_all_started(broker_proto_amqp),
    [{data_dir, DataDir}, {port, listener_port()} | Config].

end_per_testcase(_Case, _Config) ->
    stop_all(),
    ok = application:set_env(broker_subscription, cluster_shared_rebalance, false),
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
    _ = application:stop(broker_proto_amqp),
    _ = application:stop(broker_retain),
    _ = application:stop(broker_event),
    _ = application:stop(broker_security),
    _ = application:stop(broker_subscription),
    _ = application:stop(broker_queue),
    _ = application:stop(broker_router),
    _ = application:stop(broker_storage),
    _ = try gen_server:stop(broker_cluster_meta_ctl) catch _:_ -> ok end,
    _ = try ra:stop_server(default, {broker_cluster_meta, node()}) catch _:_ -> ok end,
    _ = try ra_system:stop_default() catch _:_ -> ok end,
    _ = try gen_server:stop(broker_cluster_cache) catch _:_ -> ok end,
    ok.

%% S12-B (ADR-032 D7): the negative control the ADR asks for. Before this, only
%% the MQTT front ends wrote `connections_current', so the gauge did not describe
%% the node. Measured as a delta against a baseline rather than an absolute
%% number: other suites on the shared CT node may hold connections of their own,
%% and an absolute assertion would make this case order-dependent.
%%%_* S12-B: the node-level admission gate (ADR-032 D7) -----------------------

%% One slot, held by the first connection. AMQP 0-9-1 has no capacity reply code,
%% so the refusal is a connection.close with 541 `internal-error` -- the code that
%% says "do not retry this connection" -- and a text that names the real reason.
%% The peer must get the frame, not a bare FIN: a client that sees a silent close
%% cannot tell a full broker from a broken one.
over_capacity_is_refused_with_connection_close(Config) ->
    ok = application:set_env(broker_security, limits, #{max_connections => 1}),
    First = connect(Config),
    Port = ?config(port, Config),
    {ok, S} = gen_tcp:connect({127, 0, 0, 1}, Port,
                              [binary, {active, false}, {nodelay, true}]),
    C0 = #c{s = S},
    ok = gen_tcp:send(S, <<"AMQP", 0, 0, 9, 1>>),
    {0, 10, 50, Args, _C1} = recv_method(C0),
    %% connection.close args: reply-code, reply-text, class-id, method-id.
    <<541:16, Rest/binary>> = Args,
    {Text, _Rest} = amqp_codec:get_shortstr(Rest),
    ?assertEqual(<<"server is at connection capacity">>, Text),
    %% The holder is still served -- a gate that refused everybody would pass a
    %% weaker version of this case. Opening a channel is something only a
    %% live, fully handshaken connection can do.
    _ = open_channel(First, 1),
    ok.

a_released_slot_is_usable_again(Config) ->
    ok = application:set_env(broker_security, limits, #{max_connections => 1}),
    First = connect(Config),
    Port = ?config(port, Config),
    {ok, S} = gen_tcp:connect({127, 0, 0, 1}, Port,
                              [binary, {active, false}, {nodelay, true}]),
    ok = gen_tcp:send(S, <<"AMQP", 0, 0, 9, 1>>),
    {0, 10, 50, _, _} = recv_method(#c{s = S}),
    close(First),
    ok = wait_admission_released(),
    Second = connect(Config),
    _ = open_channel(Second, 1),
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
    close(C),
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

handshake_and_channel_open(Config) ->
    C0 = connect(Config),
    C1 = open_channel(C0, 1),
    {Ch, C2} = declare_queue(C1, 1, <<"ct.queue">>),
    ?assertEqual(<<"ct.queue">>, Ch),
    close(C2),
    ok.

direct_publish_consume_ack(Config) ->
    C0 = open_channel(connect(Config), 1),
    C1 = declare_exchange(C0, 1, <<"ct.direct">>, <<"direct">>),
    {_, C2} = declare_queue(C1, 1, <<"ct.direct.q">>),
    C3 = bind(C2, 1, <<"ct.direct.q">>, <<"ct.direct">>, <<"rk">>),
    {<<"ctag">>, C4} = consume(C3, 1, <<"ct.direct.q">>, <<"ctag">>, false),
    C5 = publish(C4, 1, <<"ct.direct">>, <<"rk">>, <<"hello-ct">>),
    {D, C6} = recv_deliver(C5),
    ?assertEqual(<<"hello-ct">>, maps:get(body, D)),
    ?assertEqual(<<"rk">>, maps:get(routing_key, D)),
    ?assertEqual(<<"ct.direct">>, maps:get(exchange, D)),
    C7 = ack(C6, 1, maps:get(delivery_tag, D)),
    ?assertEqual(timeout, recv_frame(C7, 600)),
    close(C7),
    ok.

direct_routing_key_isolation(Config) ->
    C0 = open_channel(connect(Config), 1),
    C1 = declare_exchange(C0, 1, <<"ct.rr">>, <<"direct">>),
    {_, C2} = declare_queue(C1, 1, <<"ct.rr.hit">>),
    {_, C3} = declare_queue(C2, 1, <<"ct.rr.miss">>),
    C4 = bind(C3, 1, <<"ct.rr.hit">>, <<"ct.rr">>, <<"yes">>),
    C5 = bind(C4, 1, <<"ct.rr.miss">>, <<"ct.rr">>, <<"no">>),
    {<<"hit-tag">>, C6} = consume(C5, 1, <<"ct.rr.hit">>, <<"hit-tag">>, false),
    {<<"miss-tag">>, C7} = consume(C6, 1, <<"ct.rr.miss">>, <<"miss-tag">>, false),
    C8 = publish(C7, 1, <<"ct.rr">>, <<"yes">>, <<"to-hit">>),
    {D, C9} = recv_deliver(C8),
    ?assertEqual(<<"to-hit">>, maps:get(body, D)),
    %% The miss queue never sees it.
    ?assertEqual(timeout, recv_frame(C9, 600)),
    close(C9),
    ok.

fanout_delivers_to_all(Config) ->
    C0 = open_channel(connect(Config), 1),
    C1 = declare_exchange(C0, 1, <<"ct.fanout">>, <<"fanout">>),
    {_, C2} = declare_queue(C1, 1, <<"ct.fanout.a">>),
    {_, C3} = declare_queue(C2, 1, <<"ct.fanout.b">>),
    C4 = bind(C3, 1, <<"ct.fanout.a">>, <<"ct.fanout">>, <<>>),
    C5 = bind(C4, 1, <<"ct.fanout.b">>, <<"ct.fanout">>, <<>>),
    {_, C6} = consume(C5, 1, <<"ct.fanout.a">>, <<"fan-a">>, false),
    {_, C7} = consume(C6, 1, <<"ct.fanout.b">>, <<"fan-b">>, false),
    C8 = publish(C7, 1, <<"ct.fanout">>, <<"ignored">>, <<"fan">>),
    {Da, C9} = recv_deliver(C8),
    {Db, C10} = recv_deliver(C9),
    ?assertEqual(<<"fan">>, maps:get(body, Da)),
    ?assertEqual(<<"fan">>, maps:get(body, Db)),
    close(C10),
    ok.

topic_star_and_hash(Config) ->
    C0 = open_channel(connect(Config), 1),
    C1 = declare_exchange(C0, 1, <<"ct.topic">>, <<"topic">>),
    {_, C2} = declare_queue(C1, 1, <<"ct.topic.star">>),
    {_, C3} = declare_queue(C2, 1, <<"ct.topic.hash">>),
    C4 = bind(C3, 1, <<"ct.topic.star">>, <<"ct.topic">>, <<"stock.*">>),
    C5 = bind(C4, 1, <<"ct.topic.hash">>, <<"ct.topic">>, <<"stock.#">>),
    {_, C6} = consume(C5, 1, <<"ct.topic.star">>, <<"s">>, false),
    {_, C7} = consume(C6, 1, <<"ct.topic.hash">>, <<"h">>, false),
    C8 = publish(C7, 1, <<"ct.topic">>, <<"stock.usd">>, <<"one">>),
    {Ds, C9} = recv_deliver(C8),
    {Dh, C10} = recv_deliver(C9),
    ?assertEqual(<<"one">>, maps:get(body, Ds)),
    ?assertEqual(<<"one">>, maps:get(body, Dh)),
    C11 = publish(C10, 1, <<"ct.topic">>, <<"stock.usd.nyse">>, <<"two">>),
    %% star matches exactly one word, so only hash receives this one.
    {Dh2, C12} = recv_deliver(C11),
    ?assertEqual(<<"two">>, maps:get(body, Dh2)),
    ?assertEqual(timeout, recv_frame(C12, 600)),
    close(C12),
    ok.

headers_exchange_routes_message_headers(Config) ->
    C0 = open_channel(connect(Config), 1),
    C1 = declare_exchange(C0, 1, <<"ct.headers">>, <<"headers">>),
    {_, C2} = declare_queue(C1, 1, <<"ct.headers.q">>),
    Args = #{<<"x-match">> => <<"all">>,
             <<"color">> => <<"red">>, <<"count">> => 2},
    C3 = bind_with_args(C2, 1, <<"ct.headers.q">>, <<"ct.headers">>, <<>>, Args),
    {_, C4} = consume(C3, 1, <<"ct.headers.q">>, <<"headers">>, false),
    Props = #{headers => #{<<"color">> => <<"red">>, <<"count">> => 2}},
    C5 = publish_props(C4, 1, <<"ct.headers">>, <<"ignored">>, <<"matched">>, Props),
    {D1, C6} = recv_deliver(C5),
    ?assertEqual(<<"matched">>, maps:get(body, D1)),
    C7 = ack(C6, 1, maps:get(delivery_tag, D1)),
    Props1 = Props#{headers := maps:remove(<<"color">>, maps:get(headers, Props))},
    C8 = publish_props(C7, 1, <<"ct.headers">>, <<"ignored">>, <<"missed">>, Props1),
    ?assertEqual(timeout, recv_frame(C8, 600)),
    close(C8),
    ok.

headers_exchange_rejects_invalid_x_match(Config) ->
    C0 = open_channel(connect(Config), 1),
    C1 = declare_exchange(C0, 1, <<"ct.headers.invalid">>, <<"headers">>),
    {_, C2} = declare_queue(C1, 1, <<"ct.headers.invalid.q">>),
    Args = <<0:16,
             (amqp_codec:encode_shortstr(<<"ct.headers.invalid.q">>))/binary,
             (amqp_codec:encode_shortstr(<<"ct.headers.invalid">>))/binary,
             (amqp_codec:encode_shortstr(<<>>))/binary,
             (amqp_codec:encode_bits([false]))/binary,
             (amqp_codec:encode_table(#{<<"x-match">> => <<"neither">>}))/binary>>,
    C3 = method_expect_error(C2, 1, 50, 20, Args, 406),
    C4 = open_channel(C3, 2),
    close(C4),
    ok.

queue_unbind_stops_routing(Config) ->
    C0 = open_channel(connect(Config), 1),
    C1 = declare_exchange(C0, 1, <<"ct.unbind">>, <<"direct">>),
    {_, C2} = declare_queue(C1, 1, <<"ct.unbind.q">>),
    C3 = bind(C2, 1, <<"ct.unbind.q">>, <<"ct.unbind">>, <<"k">>),
    {_, C4} = consume(C3, 1, <<"ct.unbind.q">>, <<"u">>, false),
    C5 = publish(C4, 1, <<"ct.unbind">>, <<"k">>, <<"before">>),
    {D, C6} = recv_deliver(C5),
    ?assertEqual(<<"before">>, maps:get(body, D)),
    C7 = unbind(C6, 1, <<"ct.unbind.q">>, <<"ct.unbind">>, <<"k">>),
    C8 = publish(C7, 1, <<"ct.unbind">>, <<"k">>, <<"after">>),
    ?assertEqual(timeout, recv_frame(C8, 700)),
    close(C8),
    ok.

queue_delete_then_passive_fails(Config) ->
    C0 = open_channel(connect(Config), 1),
    {_, C1} = declare_queue(C0, 1, <<"ct.delete">>),
    C2 = queue_delete(C1, 1, <<"ct.delete">>),
    C3 = declare_queue_passive_expect_error(C2, 1, <<"ct.delete">>, 404),
    close(C3),
    ok.

passive_missing_exchange_is_channel_error(Config) ->
    C0 = open_channel(connect(Config), 1),
    Args = <<0:16, (amqp_codec:encode_shortstr(<<"ct.missing">>))/binary,
             (amqp_codec:encode_shortstr(<<"direct">>))/binary,
             (amqp_codec:encode_bits([true, false, false, false, false]))/binary,
             (amqp_codec:encode_table(#{}))/binary>>,
    C1 = send_method(C0, 1, 40, 10, Args),
    {1, 20, 40, CloseArgs, C2} = recv_method(C1),
    <<404:16, _/binary>> = CloseArgs,
    close(C2),
    ok.

nack_requeue_redelivers(Config) ->
    C0 = open_channel(connect(Config), 1),
    {_, C1} = declare_queue(C0, 1, <<"ct.nack">>),
    {_, C2} = consume(C1, 1, <<"ct.nack">>, <<"n">>, false),
    C3 = publish(C2, 1, <<>>, <<"ct.nack">>, <<"retry">>),
    {D1, C4} = recv_deliver(C3),
    ?assertEqual(<<"retry">>, maps:get(body, D1)),
    C5 = nack(C4, 1, maps:get(delivery_tag, D1), false, true),
    {D2, C6} = recv_deliver(C5),
    ?assertEqual(<<"retry">>, maps:get(body, D2)),
    C7 = ack(C6, 1, maps:get(delivery_tag, D2)),
    ?assertEqual(timeout, recv_frame(C7, 600)),
    close(C7),
    ok.

prefetch_limits_unacked(Config) ->
    C0 = open_channel(connect(Config), 1),
    {_, C1} = declare_queue(C0, 1, <<"ct.qos">>),
    C2 = qos(C1, 1, 1),
    {_, C3} = consume(C2, 1, <<"ct.qos">>, <<"q">>, false),
    C4 = publish(C3, 1, <<>>, <<"ct.qos">>, <<"q0">>),
    C5 = publish(C4, 1, <<>>, <<"ct.qos">>, <<"q1">>),
    {D1, C6} = recv_deliver(C5),
    %% prefetch=1: no second delivery until the first is acked.
    ?assertEqual(timeout, recv_frame(C6, 700)),
    C7 = ack(C6, 1, maps:get(delivery_tag, D1)),
    {D2, C8} = recv_deliver(C7),
    ?assertEqual(<<"q1">>, maps:get(body, D2)),
    close(C8),
    ok.

multi_channel_isolation(Config) ->
    C0 = open_channel(connect(Config), 1),
    C1 = open_channel(C0, 2),
    {_, C2} = declare_queue(C1, 1, <<"ct.mc.a">>),
    {_, C3} = declare_queue(C2, 2, <<"ct.mc.b">>),
    {_, C4} = consume(C3, 1, <<"ct.mc.a">>, <<"a">>, false),
    {_, C5} = consume(C4, 2, <<"ct.mc.b">>, <<"b">>, false),
    C6 = publish(C5, 1, <<>>, <<"ct.mc.a">>, <<"via-a">>),
    C7 = publish(C6, 2, <<>>, <<"ct.mc.b">>, <<"via-b">>),
    {Da, C8} = recv_deliver(C7),
    {Db, C9} = recv_deliver(C8),
    ?assertEqual(<<"via-a">>, maps:get(body, Da)),
    ?assertEqual(<<"via-b">>, maps:get(body, Db)),
    close(C9),
    ok.

vhosts_isolate_topology_and_messages(Config) ->
    A0 = open_channel(connect_as_vhost(Config, <<"guest">>, <<"guest">>, <<"a">>), 1),
    A1 = declare_exchange(A0, 1, <<"vhost.ex">>, <<"direct">>),
    {_, A2} = declare_queue(A1, 1, <<"vhost.q">>),
    {_, A3} = declare_queue(A2, 1, <<"only.in.a">>),
    A4 = bind(A3, 1, <<"vhost.q">>, <<"vhost.ex">>, <<"rk">>),
    {_, A5} = consume(A4, 1, <<"vhost.q">>, <<"a">>, true),
    A6 = publish(A5, 1, <<"vhost.ex">>, <<"rk">>, <<"from-a">>),
    {Da, A7} = recv_deliver(A6),
    ?assertEqual(<<"from-a">>, maps:get(body, Da)),
    B0 = open_channel(connect_as_vhost(Config, <<"guest">>, <<"guest">>, <<"b">>), 1),
    B1 = declare_exchange(B0, 1, <<"vhost.ex">>, <<"direct">>),
    {_, B2} = declare_queue(B1, 1, <<"vhost.q">>),
    B3 = bind(B2, 1, <<"vhost.q">>, <<"vhost.ex">>, <<"rk">>),
    {_, B4} = consume(B3, 1, <<"vhost.q">>, <<"b">>, true),
    B5 = publish(B4, 1, <<"vhost.ex">>, <<"rk">>, <<"from-b">>),
    {Db, B6} = recv_deliver(B5),
    ?assertEqual(<<"from-b">>, maps:get(body, Db)),
    B7 = open_channel(B6, 2),
    B8 = declare_queue_passive_expect_error(B7, 2, <<"only.in.a">>, 404),
    close(A7),
    close(B8),
    ok.

vhost_storage_names_do_not_collide(Config) ->
    D0 = open_channel(connect_as(Config, <<"guest">>, <<"guest">>), 1),
    D1 = declare_queue_expect_error(D0, 1, <<"vh/a/q">>, 406),
    close(D1),
    A0 = open_channel(connect_as_vhost(Config, <<"guest">>, <<"guest">>, <<"a">>), 1),
    {_, A1} = declare_queue_flags(A0, 1, <<"b/q">>, false, true, false),
    {_, A2} = consume(A1, 1, <<"b/q">>, <<"a">>, true),
    A3 = publish(A2, 1, <<>>, <<"b/q">>, <<"from-a">>),
    {Da, A4} = recv_deliver(A3),
    ?assertEqual(<<"from-a">>, maps:get(body, Da)),
    AB0 = open_channel(connect_as_vhost(Config, <<"guest">>, <<"guest">>, <<"a/b">>), 1),
    {_, AB1} = declare_queue(AB0, 1, <<"q">>),
    {_, AB2} = consume(AB1, 1, <<"q">>, <<"ab">>, true),
    AB3 = publish(AB2, 1, <<>>, <<"q">>, <<"from-ab">>),
    {Dab, AB4} = recv_deliver(AB3),
    ?assertEqual(<<"from-ab">>, maps:get(body, Dab)),
    RefA = broker_subscription:queue_ref(
             amqp_topo:storage_queue(<<"b/q">>, <<"a">>), <<"t0">>),
    RefAB = broker_subscription:queue_ref(
              amqp_topo:storage_queue(<<"q">>, <<"a/b">>), <<"t0">>),
    ?assertNotEqual(RefA, RefAB),
    close(A4),
    ok = wait_generation_undefined(RefA),
    ?assertNotEqual(undefined, broker_subscription:generation(RefAB)),
    close(AB4),
    ok.

vhost_exclusive_queue_cleanup_uses_scoped_storage(Config) ->
    Queue = <<"vhost.exclusive">>,
    C0 = open_channel(connect_as_vhost(Config, <<"guest">>, <<"guest">>, <<"a">>), 1),
    {Queue, C1} = declare_queue_flags(C0, 1, Queue, false, true, false),
    C2 = publish(C1, 1, <<>>, Queue, <<"stale">>),
    Ref = broker_subscription:queue_ref(
             amqp_topo:storage_queue(Queue, <<"a">>), <<"t0">>),
    ?assertNotEqual(undefined, broker_subscription:generation(Ref)),
    CloseArgs = <<200:16, (amqp_codec:encode_shortstr(<<"bye">>))/binary,
                  0:16, 0:16>>,
    C3 = send_method(C2, 0, 10, 50, CloseArgs),
    {0, 10, 51, _, C4} = recv_method(C3),
    close(C4),
    ok = wait_generation_undefined(Ref),
    ok.

wait_generation_undefined(Ref) ->
    wait_generation_undefined(Ref, 100).

wait_generation_undefined(Ref, 0) ->
    {error, generation_still_present, broker_subscription:generation(Ref)};
wait_generation_undefined(Ref, Budget) ->
    case broker_subscription:generation(Ref) of
        undefined -> ok;
        _ ->
            timer:sleep(10),
            wait_generation_undefined(Ref, Budget - 1)
    end.

unknown_vhost_is_refused(Config) ->
    C1 = connect_with(Config, <<"guest">>, <<"guest">>),
    {0, 10, 30, _Tune, C2} = recv_method(C1),
    C3 = send_method(C2, 0, 10, 31, <<2047:16, 131072:32, 0:16>>),
    Open = <<(amqp_codec:encode_shortstr(<<"missing">>))/binary,
             (amqp_codec:encode_shortstr(<<>>))/binary, 0:8>>,
    C4 = send_method(C3, 0, 10, 40, Open),
    {0, 10, 50, Args, C5} = recv_method(C4),
    <<530:16, _/binary>> = Args,
    close(C5),
    ok.

connection_close_gets_close_ok(Config) ->
    C0 = connect(Config),
    Args = <<200:16, (amqp_codec:encode_shortstr(<<"bye">>))/binary, 0:16, 0:16>>,
    C1 = send_method(C0, 0, 10, 50, Args),
    {0, 10, 51, _, C2} = recv_method(C1),
    close(C2),
    ok.

heartbeat_frame_is_accepted(Config) ->
    C0 = open_channel(connect(Config), 1),
    %% A heartbeat is an empty type-8 frame; the connection must survive it.
    C1 = send_frame(C0, 8, 0, <<>>),
    {_, C2} = declare_queue(C1, 1, <<"ct.hb">>),
    close(C2),
    ok.

%% §4.2.7: the server proposes a heartbeat in `connection.tune', the client
%% echoes a (possibly lower) value in tune-ok, and once negotiated the server
%% emits heartbeat frames while the peer is idle and closes the connection if
%% the peer stays silent for 2*Hb. With the broker configured to 1s, both are
%% observable within a test's timetrap.
heartbeat_is_negotiated_and_enforced(Config) ->
    ok = application:set_env(broker_proto_amqp, heartbeat, 1),
    try
        {ServerHb, C0} = connect_with_heartbeat(Config, 1),
        ?assertEqual(1, ServerHb),
        C1 = open_channel(C0, 1),
        %% Idle: a heartbeat frame (type 8, empty) must arrive within the
        %% watchdog interval.
        {8, 0, <<>>, C2} = recv_frame(C1, 5000),
        %% Stay idle past 2*Hb: the watchdog decides the peer is gone and the
        %% socket closes.
        ?assertEqual({error, closed}, gen_tcp:recv(C2#c.s, 0, 5000)),
        ok
    after
        ok = application:unset_env(broker_proto_amqp, heartbeat)
    end.

heartbeat_zero_does_not_disable_a_nonzero_peer(Config) ->
    try
        lists:foreach(
          fun({Server, Client}) ->
                  application:set_env(broker_proto_amqp, heartbeat, Server),
                  {Proposed, C0} = connect_with_heartbeat(Config, Client),
                  ?assertEqual(Server, Proposed),
                  C1 = open_channel(C0, 1),
                  case Server + Client of
                      0 ->
                          ?assertEqual(timeout, recv_frame(C1, 1500)),
                          close(C1);
                      _ ->
                          {8, 0, <<>>, C2} = recv_frame(C1, 5000),
                          ok = gen_tcp:send(C2#c.s, <<8:8, 0:16, 0:32, 16#CE>>),
                          close(C2)
                  end
          end, [{1, 0}, {0, 1}, {0, 0}]),
        ok
    after
        application:unset_env(broker_proto_amqp, heartbeat)
    end.

bad_frame_end_stops_connection(Config) ->
    C0 = connect(Config),
    %% A method frame whose terminator is not 0xCE.
    Bad = <<1:8, 0:16, 4:32, 0:16, 10:16, 16#FF:8>>,
    ok = gen_tcp:send(C0#c.s, Bad),
    ?assertEqual({error, closed}, gen_tcp:recv(C0#c.s, 0, 5000)),
    ok.

%%%_* S7: the shared identity table -----------------------------------------

a_valid_credential_is_accepted(Config) ->
    C1 = connect_with(Config, <<"guest">>, <<"guest">>),
    %% The handshake proceeds past start-ok to connection.tune, which is what
    %% "the credential was accepted" looks like on the wire.
    {0, 10, 30, _Tune, C2} = recv_method(C1),
    close(C2),
    ok.

a_wrong_credential_is_refused(Config) ->
    %% A rejected credential is a connection-level failure: the broker sends
    %% connection.close and drops the connection, so the handshake never
    %% reaches tune.
    {error, closed} = connect_expecting_refusal(Config, <<"guest">>, <<"wrong">>),
    ok.

require_auth_refuses_an_anonymous_connect(Config) ->
    application:set_env(broker_security, require_auth, [<<"amqp">>]),
    {error, closed} = connect_expecting_refusal(Config, <<>>, <<>>),
    ok.

%% MQ-17 #10: a revocation must act on the sessions that are live *now*, not
%% only refuse the next CONNECT. AMQP registers each authenticated session under
%% its principal and evicts it on revoke: connection.close 403, then stop.
a_revoked_principal_live_amqp_session_is_evicted(Config) ->
    ok = application:set_env(broker_security, require_auth, []),
    ok = broker_security:clear_revocation(<<"guest">>),
    C = connect_as(Config, <<"guest">>, <<"guest">>),
    ok = broker_security:revoke(<<"guest">>, undefined),
    {0, 10, 50, CloseArgs, C2} = recv_method(C),
    <<403:16, _Len:8, _Text:_Len/binary, 0:16, 0:16>> = CloseArgs,
    close(C2),
    ok = broker_security:clear_revocation(<<"guest">>).

%% The negative control: an anonymous session carries no principal, is never
%% indexed, and therefore must survive a revocation of some other identity.
a_revoked_principal_anonymous_amqp_session_survives(Config) ->
    ok = application:set_env(broker_security, require_auth, []),
    ok = broker_security:clear_revocation(<<"guest">>),
    C = connect_as(Config, <<>>, <<>>),
    ok = broker_security:revoke(<<"guest">>, undefined),
    %% Still alive: a channel.open is answered instead of a connection.close.
    C1 = open_channel(C, 1),
    close(C1),
    ok = broker_security:clear_revocation(<<"guest">>).

%%%_* Compatibility remediation cases (RQ items) ------------------------------

%% RQ-20: the refusal close frame is reply-code(short 403) + shortstr +
%% class-id + method-id -- not a shortstr where the code belongs.
auth_close_carries_a_short_reply_code(Config) ->
    C1 = connect_with(Config, <<"guest">>, <<"wrong">>),
    {0, 10, 50, CloseArgs, C2} = recv_method(C1),
    <<403:16, _Len:8, _Text:_Len/binary, 0:16, 0:16>> = CloseArgs,
    close(C2),
    ok.

%% RQ-09 (unblocked by RQ-01): basic.get reads pre-consumer backlog.
basic_get_reads_the_backlog_and_then_answers_empty(Config) ->
    C0 = open_channel(connect(Config), 1),
    {_, C1} = declare_queue(C0, 1, <<"ct.get">>),
    %% Empty queue -> get-empty.
    {1, 60, 72, <<0>>, C2} = basic_get(C1, 1, <<"ct.get">>),
    %% Publish AFTER the queue exists but BEFORE any get: backlog read.
    C3 = publish(C2, 1, <<>>, <<"ct.get">>, <<"first">>),
    C4 = publish(C3, 1, <<>>, <<"ct.get">>, <<"second">>),
    {1, 60, 71, Args1, C5b} = basic_get(C4, 1, <<"ct.get">>),
    Tag1 = get_ok_tag(<<"ct.get">>, Args1),
    {2, 1, _H1, C6} = recv_frame(C5b),
    {3, 1, <<"first">>, C7} = recv_frame(C6),
    C8 = ack(C7, 1, Tag1),
    {1, 60, 71, Args2, C9b} = basic_get(C8, 1, <<"ct.get">>),
    Tag2 = get_ok_tag(<<"ct.get">>, Args2),
    {2, 1, _H2, C10} = recv_frame(C9b),
    {3, 1, <<"second">>, C11} = recv_frame(C10),
    C12 = ack(C11, 1, Tag2),
    {_, 60, 72, <<0>>, C13} = basic_get(C12, 1, <<"ct.get">>),
    close(C13),
    ok.

%% RQ-01 acceptance 1+2: 100 messages published BEFORE any consumer joins are
%% all delivered, in order, exactly once across competing consumers.
backlog_published_before_consume_is_delivered(Config) ->
    C0 = open_channel(connect(Config), 1),
    {_, C1} = declare_queue(C0, 1, <<"ct.backlog">>),
    Bodies = [<<"b-", (integer_to_binary(I))/binary>> || I <- lists:seq(1, 100)],
    C2 = lists:foldl(fun(B, Acc) ->
                             publish(Acc, 1, <<>>, <<"ct.backlog">>, B)
                     end, C1, Bodies),
    {_, C3} = consume(C2, 1, <<"ct.backlog">>, <<"late">>, false),
    {Got, _C4} = recv_n_bodies(C3, 100, []),
    ?assertEqual(Bodies, Got),
    close(lists:foldl(fun(Tag, Acc) -> ack(Acc, 1, Tag) end, C3,
                      lists:seq(1, 100))),
    ok.

recv_n_bodies(C, 0, Acc) ->
    {lists:reverse(Acc), C};
recv_n_bodies(C, N, Acc) ->
    {D, C1} = recv_deliver(C),
    recv_n_bodies(C1, N - 1, [maps:get(body, D) | Acc]).

%% RQ-12: purge counts only ready records. The held delivery keeps its original
%% channel delivery tag and remains ACKable after the purge has committed.
queue_purge_counts_ready_and_preserves_unacked_tags(Config) ->
    C0 = open_channel(connect(Config), 1),
    {_, C1} = declare_queue(C0, 1, <<"ct.purge.held">>),
    C2 = qos(C1, 1, 1),
    {_, C3} = consume(C2, 1, <<"ct.purge.held">>, <<"held">>, false),
    C4 = publish(C3, 1, <<>>, <<"ct.purge.held">>, <<"unacked">>),
    C5 = publish(C4, 1, <<>>, <<"ct.purge.held">>, <<"ready-1">>),
    C6 = publish(C5, 1, <<>>, <<"ct.purge.held">>, <<"ready-2">>),
    {D, C7} = recv_deliver(C6),
    ?assertEqual(<<"unacked">>, maps:get(body, D)),
    {1, 50, 31, <<2:32>>, C8} = queue_purge(C7, 1, <<"ct.purge.held">>, false),
    %% The old tag still resolves against the same assignment; no channel error.
    C9 = ack(C8, 1, maps:get(delivery_tag, D)),
    ?assertEqual(timeout, recv_frame(C9, 300)),
    %% Neither purged ready message is redelivered after the held one is ACKed.
    {1, 60, 72, <<0>>, C10} = basic_get(C9, 1, <<"ct.purge.held">>),
    C11 = publish(C10, 1, <<>>, <<"ct.purge.held">>, <<"after">>),
    {D2, C12} = recv_deliver(C11),
    ?assertEqual(<<"after">>, maps:get(body, D2)),
    C13 = ack(C12, 1, maps:get(delivery_tag, D2)),
    {1, 50, 31, <<0:32>>, C14} = queue_purge(C13, 1, <<"ct.purge.held">>, false),
    close(C14),
    ok.

queue_purge_empty_missing_and_no_wait(Config) ->
    C0 = open_channel(connect(Config), 1),
    C1 = open_channel(C0, 2),
    C2 = open_channel(C1, 3),
    {_, C3} = declare_queue(C2, 1, <<"ct.purge.empty">>),
    {1, 50, 31, <<0:32>>, C4} = queue_purge(C3, 1, <<"ct.purge.empty">>, false),
    %% A no-wait success emits no method. A following no-wait purge on the same
    %% channel is also silent; use a waiting purge as the processing barrier.
    C5 = queue_purge(C4, 1, <<"ct.purge.empty">>, true),
    ?assertEqual(timeout, recv_frame(C5, 250)),
    C6 = queue_purge(C5, 1, <<"ct.purge.empty">>, true),
    ?assertEqual(timeout, recv_frame(C6, 250)),
    {1, 50, 31, <<0:32>>, C7} = queue_purge(C6, 1, <<"ct.purge.empty">>, false),
    %% Missing queues are channel 404 even when no-wait is set.
    {2, 20, 40, Args2, _} = purge_expect_error(C7, 2, <<"ct.purge.missing">>, false, 404),
    <<404:16, _/binary>> = Args2,
    {3, 20, 40, Args3, _} = purge_expect_error(C7, 3, <<"ct.purge.missing">>, true, 404),
    <<404:16, _/binary>> = Args3,
    close(C7),
    ok.

queue_purge_isolated_in_a_shared_partition(Config) ->
    {QA, QB, P} = same_partition_queues(<<"ct.purge.iso">>),
    C0 = open_channel(connect(Config), 1),
    {_, C1} = declare_queue(C0, 1, QA),
    {_, C2} = declare_queue(C1, 1, QB),
    C3 = publish(C2, 1, <<>>, QB, <<"other">>),
    C4 = publish(C3, 1, <<>>, QA, <<"mine">>),
    {1, 50, 31, <<1:32>>, C5} = queue_purge(C4, 1, QA, false),
    {1, 60, 72, <<0>>, C6} = basic_get(C5, 1, QA),
    %% Purging A acknowledged A's scan of B's offset, not B's own cursor.
    {1, 60, 71, Args, C7b} = basic_get(C6, 1, QB),
    Tag = get_ok_tag(QB, Args),
    {2, 1, _, C8} = recv_frame(C7b),
    {3, 1, <<"other">>, C9} = recv_frame(C8),
    C10 = ack(C9, 1, Tag),
    ?assertEqual({QB, P}, partition_of(QB)),
    close(C10),
    ok.

queue_purge_survives_departure_and_broker_restart(Config) ->
    C0 = open_channel(connect(Config), 1),
    {_, C1} = declare_queue(C0, 1, <<"ct.purge.restart">>),
    C2 = publish(C1, 1, <<>>, <<"ct.purge.restart">>, <<"departed">>),
    {_, C3} = consume(C2, 1, <<"ct.purge.restart">>, <<"departing">>, false),
    {D, C4} = recv_deliver(C3),
    ?assertEqual(<<"departed">>, maps:get(body, D)),
    %% Depart with an unacked assignment: the queue-owned entity remains and
    %% the lease becomes ready again, without resetting any purge progress.
    close(C4),
    C5 = open_channel(connect(Config), 1),
    C6 = wait_ready_count(C5, 1, <<"ct.purge.restart">>, 1, 100),
    {1, 50, 31, <<1:32>>, C7} = queue_purge(C6, 1, <<"ct.purge.restart">>, false),
    close(C7),
    %% Full broker restart loses transient topology, not the queue cursor file.
    Config1 = restart_broker(Config),
    C8 = open_channel(connect(Config1), 1),
    {_, C9} = declare_queue(C8, 1, <<"ct.purge.restart">>),
    {1, 60, 72, <<0>>, C10} = basic_get(C9, 1, <<"ct.purge.restart">>),
    C11 = publish(C10, 1, <<>>, <<"ct.purge.restart">>, <<"fresh">>),
    {1, 60, 71, Args, C12b} = basic_get(C11, 1, <<"ct.purge.restart">>),
    Tag = get_ok_tag(<<"ct.purge.restart">>, Args),
    {2, 1, _, C13} = recv_frame(C12b),
    {3, 1, <<"fresh">>, C14} = recv_frame(C13),
    close(ack(C14, 1, Tag)),
    ok.

no_local_suppresses_same_connection_across_channels(Config) ->
    Queue = <<"ct.no-local.same-connection">>,
    Exchange = <<"ct.no-local.direct">>,
    C0 = connect(Config),
    try
        C1 = open_channel(C0, 1),
        {_, C2} = declare_queue(C1, 1, Queue),
        C3 = declare_exchange(C2, 1, Exchange, <<"direct">>),
        C4 = bind(C3, 1, Queue, Exchange, <<"key">>),
        {_, C5} = consume_no_local(C4, 1, Queue, <<"first">>, true, false),
        C6 = open_channel(C5, 2),
        {_, C7} = consume_no_local(C6, 2, Queue, <<"second">>, true, false),
        C8 = publish(C7, 1, Exchange, <<"key">>, <<"own">>),
        C9 = wait_ready_count(C8, 1, Queue, 1, 100),
        C10 = wait_ready_count(C9, 2, Queue, 1, 100),
        ?assertEqual(timeout, recv_frame(C10, 150)),
        C11 = open_channel(C10, 3),
        {_, C12} = consume_no_local(C11, 3, Queue, <<"ordinary">>, false, true),
        C13 = publish(C12, 1, Exchange, <<"key">>, <<"later">>),
        {#{consumer_tag := <<"ordinary">>, redelivered := false,
           body := <<"own">>}, C14} = recv_deliver(C13),
        {#{consumer_tag := <<"ordinary">>, redelivered := false,
           body := <<"later">>}, C15} = recv_deliver(C14),
        ?assertEqual(timeout, recv_frame(C15, 150))
    after
        close(C0)
    end.

no_local_suppresses_same_connection_but_not_other_connections(Config) ->
    Queue = <<"ct.no-local.cross-connection">>,
    C0 = connect(Config),
    try
        C1 = open_channel(C0, 1),
        {_, C2} = declare_queue(C1, 1, Queue),
        {_, C3} = consume_no_local(C2, 1, Queue, <<"self">>, true, true),
        D0 = open_channel(connect(Config), 1),
        try
            {_, D1} = consume(D0, 1, Queue, <<"other">>, false),
            C4 = publish(C3, 1, <<>>, Queue, <<"own">>),
            ?assertEqual(timeout, recv_frame(C4, 150)),
            {#{consumer_tag := <<"other">>, redelivered := false,
               body := <<"own">>}, D2} = recv_deliver(D1),
            D3 = ack(D2, 1, 1),
            ?assertEqual(timeout, recv_frame(C4, 150)),
            C5 = publish(C4, 1, <<>>, Queue, <<"cross">>),
            {#{consumer_tag := <<"other">>, redelivered := false,
               body := <<"cross">>}, D4} = recv_deliver(D3),
            _ = ack(D4, 1, 2),
            ?assertEqual(timeout, recv_frame(C5, 150))
        after
            close(D0)
        end
    after
        close(C0)
    end.

basic_get_is_not_subject_to_no_local(Config) ->
    Queue = <<"ct.no-local.basic-get">>,
    C0 = connect(Config),
    try
        C1 = open_channel(C0, 1),
        {_, C2} = declare_queue(C1, 1, Queue),
        {_, C3} = consume_no_local(C2, 1, Queue, <<"self">>, true, true),
        C4 = publish(C3, 1, <<>>, Queue, <<"own">>),
        C5 = wait_ready_count(C4, 1, Queue, 1, 100),
        {1, 60, 71, Args, C6} = basic_get(C5, 1, Queue),
        {_DTag, Rest} = amqp_codec:get_shortstr(Args),
        <<Redelivered:8, _/binary>> = Rest,
        ?assertEqual(0, Redelivered),
        {2, 1, Header, C7} = recv_frame(C6),
        {60, _Weight, BodySize, _Props} =
            amqp_codec:decode_content_header(Header),
        {<<"own">>, _C8} = recv_body(C7, 1, BodySize)
    after
        close(C0)
    end.

queue_purge_handler_fences_a_recreated_queue(Config) ->
    Queue = <<"ct.purge.stale-handler">>,
    C0 = open_channel(connect(Config), 1),
    {_, C1} = declare_queue(C0, 1, Queue),
    {ok, #{generation := OldGeneration}} = amqp_topo:queue_info(Queue),
    C2 = queue_delete(C1, 1, Queue),
    {_, C3} = declare_queue(C2, 1, Queue),
    C4 = publish(C3, 1, <<>>, Queue, <<"fresh">>),
    C5 = wait_ready_count(C4, 1, Queue, 1, 100),
    Ref = broker_subscription:queue_ref(Queue, <<"t0">>),
    Filter = queue_filter(Queue),
    ?assertEqual({ok, 1}, broker_subscription:ready_count(Ref, Filter)),
    ok = amqp_conn:purge_with_generation_for_test(Queue, OldGeneration, <<"t0">>),
    ?assertEqual({ok, 1}, broker_subscription:ready_count(Ref, Filter)),
    {ok, #{generation := NewGeneration}} = amqp_topo:queue_info(Queue),
    ok = amqp_conn:purge_with_generation_for_test(Queue, NewGeneration, <<"t0">>),
    ?assertEqual({ok, 0}, broker_subscription:ready_count(Ref, Filter)),
    close(C5),
    ok.

basic_get_handler_fences_a_recreated_queue(Config) ->
    Queue = <<"ct.get.stale-handler">>,
    C0 = open_channel(connect(Config), 1),
    {_, C1} = declare_queue(C0, 1, Queue),
    {ok, #{generation := OldGeneration}} = amqp_topo:queue_info(Queue),
    C2 = queue_delete(C1, 1, Queue),
    {_, C3} = declare_queue(C2, 1, Queue),
    C4 = publish(C3, 1, <<>>, Queue, <<"fresh">>),
    C5 = wait_ready_count(C4, 1, Queue, 1, 100),
    Ref = broker_subscription:queue_ref(Queue, <<"t0">>),
    Filter = queue_filter(Queue),
    ?assertEqual({ok, 1}, broker_subscription:ready_count(Ref, Filter)),
    ok = amqp_conn:get_with_generation_for_test(
           Queue, OldGeneration, <<"t0">>, <<"ct.stale-get">>),
    ?assertEqual({ok, 1}, broker_subscription:ready_count(Ref, Filter)),
    {ok, #{generation := NewGeneration}} = amqp_topo:queue_info(Queue),
    ok = amqp_conn:get_with_generation_for_test(
           Queue, NewGeneration, <<"t0">>, <<"ct.current-get">>),
    ?assertEqual({ok, 0}, broker_subscription:ready_count(Ref, Filter)),
    close(C5),
    ok.

basic_get_acks_only_its_cross_destination_scan(Config) ->
    {QA, QB, _P} = same_partition_queues(<<"ct.get.scan">>),
    C0 = open_channel(connect(Config), 1),
    {_, C1} = declare_queue(C0, 1, QA),
    {_, C2} = declare_queue(C1, 1, QB),
    C3 = publish(C2, 1, <<>>, QB, <<"skip-on-a">>),
    C4 = publish(C3, 1, <<>>, QA, <<"deliver-on-a">>),
    C4a = wait_ready_count(C4, 1, QA, 1, 100),
    C4b = wait_ready_count(C4a, 1, QB, 1, 100),
    {1, 60, 71, Args, C5b} = basic_get(C4b, 1, QA),
    Tag = get_ok_tag(QA, Args),
    {2, 1, _, C6} = recv_frame(C5b),
    {3, 1, <<"deliver-on-a">>, C7} = recv_frame(C6),
    C8 = ack(C7, 1, Tag),
    %% B's cursor was untouched by A's scan, so its first record remains readable.
    {1, 60, 71, ArgsB, C9b} = basic_get(C8, 1, QB),
    TagB = get_ok_tag(QB, ArgsB),
    {2, 1, _, C10} = recv_frame(C9b),
    {3, 1, <<"skip-on-a">>, C11} = recv_frame(C10),
    close(ack(C11, 1, TagB)),
    ok.

%%%_* Byte-level client -----------------------------------------------------

mandatory_unroutable_gets_basic_return(Config) ->
    C0 = open_channel(connect(Config), 1),
    C0a = declare_exchange(C0, 1, <<"ct.mand">>, <<"direct">>),
    %% No binding at all: a mandatory publish must come back, body intact.
    C1 = publish_mandatory(C0a, 1, <<"ct.mand">>, <<"no-such-rk">>, <<"give-back">>),
    {1, 60, 50, RetArgs, C2} = recv_method(C1),
    <<312:16, TLen:8, _Text:TLen/binary, Rest/binary>> = RetArgs,
    {ExchangeName, R3} = amqp_codec:get_shortstr(Rest),
    ?assertEqual(<<"ct.mand">>, ExchangeName),
    {RK, _} = amqp_codec:get_shortstr(R3),
    ?assertEqual(<<"no-such-rk">>, RK),
    {2, 1, _Header, C3} = recv_frame(C2),
    {3, 1, <<"give-back">>, C4} = recv_frame(C3),
    close(C4),
    ok.

publish_to_missing_exchange_is_404(Config) ->
    C0 = open_channel(connect(Config), 1),
    C1 = publish_expect_error(C0, 1, <<"ct.missing.ex">>, <<"rk">>, 404),
    C2 = open_channel(C1, 2),
    Args = <<0:16, (amqp_codec:encode_shortstr(<<"ct.missing.ex">>))/binary,
             (amqp_codec:encode_shortstr(<<"rk">>))/binary,
             (amqp_codec:encode_bits([true, false]))/binary>>,
    method_expect_error(C2, 2, 60, 40, Args, 404).

immediate_publish_is_refused_540(Config) ->
    C0 = open_channel(connect(Config), 1),
    {_, C1} = declare_queue(C0, 1, <<"ct.imm">>),
    Args = <<0:16, (amqp_codec:encode_shortstr(<<>>))/binary,
             (amqp_codec:encode_shortstr(<<"ct.imm">>))/binary,
             (amqp_codec:encode_bits([false, true]))/binary>>,
    C2 = send_method(C1, 1, 60, 40, Args),
    {1, 20, 40, CloseArgs, C3} = recv_method(C2),
    <<540:16, _/binary>> = CloseArgs,
    close(C3),
    ok.

confirm_select_acks_after_the_store(Config) ->
    C0 = open_channel(connect(Config), 1),
    C1 = confirm_select(C0, 1),
    {_, C2} = declare_queue(C1, 1, <<"ct.conf">>),
    C3 = publish(C2, 1, <<>>, <<"ct.conf">>, <<"confirmed">>),
    %% One confirm ack per publish, tags from 1, multiple=false.
    {1, 60, 80, <<1:64, 0:8>>, C4} = recv_method(C3),
    C5 = publish(C4, 1, <<>>, <<"ct.conf">>, <<"again">>),
    {1, 60, 80, <<2:64, 0:8>>, C6} = recv_method(C5),
    close(C6),
    ok.

%% A second confirm.select must not restart the tag sequence: the tag the
%% client already saw must not be reissued, or its outstanding-confirm
%% bookkeeping would collide two publishes on one tag.
confirm_select_twice_keeps_the_sequence(Config) ->
    C0 = open_channel(connect(Config), 1),
    C1 = confirm_select(C0, 1),
    {_, C2} = declare_queue(C1, 1, <<"ct.conf2">>),
    C3 = publish(C2, 1, <<>>, <<"ct.conf2">>, <<"one">>),
    {1, 60, 80, <<1:64, 0:8>>, C4} = recv_method(C3),
    C5 = confirm_select(C4, 1),
    C6 = publish(C5, 1, <<>>, <<"ct.conf2">>, <<"two">>),
    {1, 60, 80, <<2:64, 0:8>>, C7} = recv_method(C6),
    close(C7),
    ok.

tx_select_is_idempotent(Config) ->
    C0 = open_channel(connect(Config), 1),
    {_, C1} = declare_queue(C0, 1, <<"ct.tx.select">>),
    C2 = tx_select(C1, 1),
    C3 = publish(C2, 1, <<>>, <<"ct.tx.select">>, <<"pending">>),
    C4 = tx_select(C3, 1),
    {1, 60, 72, <<0>>, C5} = basic_get(C4, 1, <<"ct.tx.select">>),
    C6 = tx_commit(C5, 1),
    {1, 60, 71, Args, C7} = basic_get(C6, 1, <<"ct.tx.select">>),
    Tag = get_ok_tag(<<"ct.tx.select">>, Args),
    {2, 1, _Header, C8} = recv_frame(C7),
    {3, 1, <<"pending">>, C9} = recv_frame(C8),
    close(ack(C9, 1, Tag)),
    ok.

tx_commit_makes_buffered_publish_visible(Config) ->
    C0 = open_channel(connect(Config), 1),
    {_, C1} = declare_queue(C0, 1, <<"ct.tx.commit">>),
    C2 = tx_select(C1, 1),
    C3 = publish(C2, 1, <<>>, <<"ct.tx.commit">>, <<"committed">>),
    {1, 60, 72, <<0>>, C4} = basic_get(C3, 1, <<"ct.tx.commit">>),
    C5 = tx_commit(C4, 1),
    {1, 60, 71, Args, C6} = basic_get(C5, 1, <<"ct.tx.commit">>),
    Tag = get_ok_tag(<<"ct.tx.commit">>, Args),
    {2, 1, _Header, C7} = recv_frame(C6),
    {3, 1, <<"committed">>, C8} = recv_frame(C7),
    C9 = ack(C8, 1, Tag),
    {1, 60, 72, <<0>>, C10} = basic_get(C9, 1, <<"ct.tx.commit">>),
    close(C10),
    ok.

tx_rollback_discards_buffered_publish(Config) ->
    C0 = open_channel(connect(Config), 1),
    {_, C1} = declare_queue(C0, 1, <<"ct.tx.rollback">>),
    C2 = tx_select(C1, 1),
    C3 = publish(C2, 1, <<>>, <<"ct.tx.rollback">>, <<"discarded">>),
    C4 = tx_rollback(C3, 1),
    {1, 60, 72, <<0>>, C5} = basic_get(C4, 1, <<"ct.tx.rollback">>),
    %% Transaction mode remains selected after rollback.
    C6 = publish(C5, 1, <<>>, <<"ct.tx.rollback">>, <<"next">>),
    {1, 60, 72, <<0>>, C7} = basic_get(C6, 1, <<"ct.tx.rollback">>),
    C8 = tx_commit(C7, 1),
    {1, 60, 71, Args, C9} = basic_get(C8, 1, <<"ct.tx.rollback">>),
    Tag = get_ok_tag(<<"ct.tx.rollback">>, Args),
    {2, 1, _Header, C10} = recv_frame(C9),
    {3, 1, <<"next">>, C11} = recv_frame(C10),
    close(ack(C11, 1, Tag)),
    ok.

tx_ack_is_deferred_until_commit(Config) ->
    Queue = <<"ct.tx.ack">>,
    {Queue, P} = partition_of(Queue),
    C0 = open_channel(connect(Config), 1),
    {_, C1} = declare_queue(C0, 1, Queue),
    C2 = publish(C1, 1, <<>>, Queue, <<"held">>),
    {_, C3} = consume(C2, 1, Queue, <<"tx">>, false),
    {Delivery, C4} = recv_deliver(C3),
    C5 = tx_select(C4, 1),
    C6 = ack(C5, 1, maps:get(delivery_tag, Delivery)),
    Ref = broker_subscription:queue_ref(Queue, <<"t0">>),
    [{_, #{assigned := AssignedBefore}}] =
        ets:lookup(broker_subscription_cursors, {Ref, P}),
    ?assertNotEqual(#{}, AssignedBefore),
    C7 = tx_commit(C6, 1),
    ?assertEqual({ok, 2}, broker_subscription:cursor(Ref, P)),
    [{_, #{assigned := AssignedAfter}}] =
        ets:lookup(broker_subscription_cursors, {Ref, P}),
    ?assertEqual(#{}, AssignedAfter),
    close(C7),
    ok.

tx_rollback_preserves_unacked_delivery(Config) ->
    Queue = <<"ct.tx.ack.rollback">>,
    {Queue, P} = partition_of(Queue),
    C0 = open_channel(connect(Config), 1),
    {_, C1} = declare_queue(C0, 1, Queue),
    C2 = publish(C1, 1, <<>>, Queue, <<"still-held">>),
    {_, C3} = consume(C2, 1, Queue, <<"tx-rb">>, false),
    {Delivery, C4} = recv_deliver(C3),
    C5 = tx_select(C4, 1),
    C6 = ack(C5, 1, maps:get(delivery_tag, Delivery)),
    C7 = tx_rollback(C6, 1),
    Ref = broker_subscription:queue_ref(Queue, <<"t0">>),
    [{_, #{assigned := Assigned}}] =
        ets:lookup(broker_subscription_cursors, {Ref, P}),
    ?assertNotEqual(#{}, Assigned),
    C8 = recover(C7, 1),
    {Redelivered, C9} = recv_deliver(C8),
    ?assertEqual(<<"still-held">>, maps:get(body, Redelivered)),
    ?assertEqual(true, maps:get(redelivered, Redelivered)),
    C10 = ack(C9, 1, maps:get(delivery_tag, Redelivered)),
    close(tx_commit(C10, 1)),
    ok.

tx_and_confirm_are_mutually_exclusive(Config) ->
    C0 = open_channel(connect(Config), 1),
    C1 = confirm_select(C0, 1),
    C2 = method_expect_error(C1, 1, 90, 10, <<>>, 406),
    close(C2),
    C3 = open_channel(connect(Config), 1),
    C4 = tx_select(C3, 1),
    C5 = method_expect_error(C4, 1, 85, 10,
                             (amqp_codec:encode_bits([false])), 406),
    close(C5),
    ok.

tx_commit_without_select_is_540(Config) ->
    C0 = open_channel(connect(Config), 1),
    C1 = method_expect_error(C0, 1, 90, 20, <<>>, 540),
    close(C1),
    ok.

recover_requeues_with_the_redelivered_flag(Config) ->
    C0 = open_channel(connect(Config), 1),
    {_, C1} = declare_queue(C0, 1, <<"ct.rec">>),
    {_, C2} = consume(C1, 1, <<"ct.rec">>, <<"r">>, false),
    C3 = publish(C2, 1, <<>>, <<"ct.rec">>, <<"recover-me">>),
    {D1, C4} = recv_deliver(C3),
    ?assertEqual(false, maps:get(redelivered, D1)),
    C5 = recover(C4, 1),
    {D2, C6} = recv_deliver(C5),
    ?assertEqual(<<"recover-me">>, maps:get(body, D2)),
    %% RQ-11: the requeued delivery is redelivered=1.
    ?assertEqual(true, maps:get(redelivered, D2)),
    C7 = ack(C6, 1, maps:get(delivery_tag, D2)),
    ?assertEqual(timeout, recv_frame(C7, 500)),
    close(C7),
    ok.

recover_without_requeue_keeps_unacked_messages(Config) ->
    C0 = open_channel(connect(Config), 1),
    {_, C1} = declare_queue(C0, 1, <<"ct.rec.keep">>),
    {_, C2} = consume(C1, 1, <<"ct.rec.keep">>, <<"keep">>, false),
    C3 = publish(C2, 1, <<>>, <<"ct.rec.keep">>, <<"still-held">>),
    {_D1, C4} = recv_deliver(C3),
    C5 = recover(C4, 1, false),
    ?assertEqual(timeout, recv_frame(C5, 600)),
    {1, 60, 72, _, C6} = basic_get(C5, 1, <<"ct.rec.keep">>),
    C7 = recover(C6, 1, true),
    {D2, C8} = recv_deliver(C7),
    ?assertEqual(<<"still-held">>, maps:get(body, D2)),
    ?assertEqual(true, maps:get(redelivered, D2)),
    close(ack(C8, 1, maps:get(delivery_tag, D2))),
    ok.

nack_requeue_sets_redelivered(Config) ->
    C0 = open_channel(connect(Config), 1),
    {_, C1} = declare_queue(C0, 1, <<"ct.nred">>),
    {_, C2} = consume(C1, 1, <<"ct.nred">>, <<"n">>, false),
    C3 = publish(C2, 1, <<>>, <<"ct.nred">>, <<"requeue-me">>),
    {D1, C4} = recv_deliver(C3),
    C5 = nack(C4, 1, maps:get(delivery_tag, D1), false, true),
    {D2, C6} = recv_deliver(C5),
    %% RQ-11: the old build kept redelivered=0 forever.
    ?assertEqual(true, maps:get(redelivered, D2)),
    C7 = ack(C6, 1, maps:get(delivery_tag, D2)),
    close(C7),
    ok.

basic_properties_roundtrip(Config) ->
    C0 = open_channel(connect(Config), 1),
    {_, C1} = declare_queue(C0, 1, <<"ct.props">>),
    {_, C2} = consume(C1, 1, <<"ct.props">>, <<"p">>, false),
    Props = #{content_type => <<"application/json">>,
              content_encoding => <<"utf-8">>,
              delivery_mode => 2,
              priority => 7,
              correlation_id => <<"corr-1">>,
              reply_to => <<"reply/q">>,
              message_id => <<"msg-1">>,
              type => <<"task">>,
              app_id => <<"ct">>,
              headers => #{<<"s">> => <<"v">>,
                           <<"b">> => true,
                           <<"i32">> => 42,
                           <<"i64">> => 9000000000,
                           <<"nested">> => #{<<"deep">> => <<"x">>}}},
    C3 = publish_props(C2, 1, <<>>, <<"ct.props">>, <<"body">>, Props),
    {D, C4} = recv_deliver_props(C3),
    Got = maps:get(props, D),
    ?assertEqual(<<"application/json">>, maps:get(content_type, Got)),
    ?assertEqual(<<"utf-8">>, maps:get(content_encoding, Got)),
    ?assertEqual(2, maps:get(delivery_mode, Got)),
    ?assertEqual(7, maps:get(priority, Got)),
    ?assertEqual(<<"corr-1">>, maps:get(correlation_id, Got)),
    ?assertEqual(<<"reply/q">>, maps:get(reply_to, Got)),
    ?assertEqual(<<"msg-1">>, maps:get(message_id, Got)),
    ?assertEqual(<<"task">>, maps:get(type, Got)),
    ?assertEqual(<<"ct">>, maps:get(app_id, Got)),
    H = maps:get(headers, Got),
    ?assertEqual(<<"v">>, maps:get(<<"s">>, H)),
    ?assertEqual(true, maps:get(<<"b">>, H)),
    ?assertEqual(42, maps:get(<<"i32">>, H)),
    ?assertEqual(9000000000, maps:get(<<"i64">>, H)),
    ?assertEqual(#{<<"deep">> => <<"x">>}, maps:get(<<"nested">>, H)),
    close(C4),
    ok.

unknown_method_is_refused_540(Config) ->
    C0 = open_channel(connect(Config), 1),
    %% Class 999 method 1 does not exist anywhere.
    C1 = send_method(C0, 1, 999, 1, <<>>),
    {1, 20, 40, CloseArgs, C2} = recv_method(C1),
    <<540:16, _/binary>> = CloseArgs,
    close(C2),
    ok.

ack_unknown_delivery_tag_is_406(Config) ->
    C0 = open_channel(connect(Config), 1),
    {_, C1} = declare_queue(C0, 1, <<"ct.badtag">>),
    C2 = ack(C1, 1, 4242),
    {1, 20, 40, CloseArgs, C3} = recv_method(C2),
    <<406:16, _/binary>> = CloseArgs,
    close(C3),
    ok.

cancel_unknown_consumer_tag_is_404(Config) ->
    C0 = open_channel(connect(Config), 1),
    {_, C1} = declare_queue(C0, 1, <<"ct.badcancel">>),
    C2 = send_method(C1, 1, 60, 30,
                     <<(amqp_codec:encode_shortstr(<<"no-such-tag">>))/binary,
                       (amqp_codec:encode_bits([false]))/binary>>),
    {1, 20, 40, CloseArgs, C3} = recv_method(C2),
    <<404:16, _/binary>> = CloseArgs,
    close(C3),
    ok.

%% §1.8.3.2: basic.cancel stops new deliveries but does not repudiate the ones
%% already in flight -- they are still the client's to ack. The old build called
%% `broker_subscription:leave/2', which released every claim the connection held
%% on that queue: the unacked message was handed back to the cursor, and the
%% client's later ack came back `unowned' and was silently dropped.
cancel_keeps_inflight_deliveries_ackable(Config) ->
    C0 = open_channel(connect(Config), 1),
    {_, C1} = declare_queue(C0, 1, <<"ct.cancel.keep">>),
    {_, C2} = consume(C1, 1, <<"ct.cancel.keep">>, <<"k">>, false),
    C3 = publish(C2, 1, <<>>, <<"ct.cancel.keep">>, <<"in-flight">>),
    {D1, C4} = recv_deliver(C3),
    C5 = cancel(C4, 1, <<"k">>),
    %% The claim must NOT have been released: nothing is redelivered, because
    %% this is still an open delivery the client has not answered.
    ?assertEqual(timeout, recv_frame(C5, 700)),
    %% And the ack for it is accepted (a genuine ack, not an `unowned' no-op):
    %% a fresh consumer re-reads nothing, proving the offset moved forward.
    C6 = ack(C5, 1, maps:get(delivery_tag, D1)),
    {_, C7} = consume(C6, 1, <<"ct.cancel.keep">>, <<"k2">>, false),
    ?assertEqual(timeout, recv_frame(C7, 700)),
    close(C7),
    ok.

%% The queue's cursor group is keyed by (queue, client), so two consumer tags on
%% two channels of one connection share a SubRef. Cancelling on channel 1 must
%% not touch channel 2's in-flight delivery: leaving the shared group would
%% release *its* claim and requeue a message nobody cancelled.
cancel_does_not_steal_another_channels_claims(Config) ->
    C0 = open_channel(connect(Config), 1),
    C1 = open_channel(C0, 2),
    {_, C2} = declare_queue(C1, 1, <<"ct.cancel.cross">>),
    {_, C3} = consume(C2, 1, <<"ct.cancel.cross">>, <<"one">>, false),
    {_, C4} = consume(C3, 2, <<"ct.cancel.cross">>, <<"two">>, false),
    C5 = publish(C4, 1, <<>>, <<"ct.cancel.cross">>, <<"a">>),
    C6 = publish(C5, 1, <<>>, <<"ct.cancel.cross">>, <<"b">>),
    {D1, C7} = recv_deliver(C6),
    {D2, C8} = recv_deliver(C7),
    %% Both are unacked, one per channel. Cancel channel 1's consumer and ack
    %% the delivery that belongs to channel 2: if cancel had stolen the claim the
    %% ack would be dropped and the offset would sit unacked forever.
    C9 = cancel(C8, 1, <<"one">>),
    ?assertEqual(timeout, recv_frame(C9, 700)),
    %% Ack the delivery that belongs to channel 2, on channel 2. Delivery tags
    %% are per channel, so acking on the wrong one would be a 406 -- and if
    %% cancel had stolen the claim the ack would be dropped instead.
    Ch2 = maps:get(channel, D2),
    C10 = ack(C9, Ch2, maps:get(delivery_tag, D2)),
    ?assertEqual(timeout, recv_frame(C10, 500)),
    %% Prove the ack moved the offset: a fresh scan finds nothing left.
    {_, C11} = consume(C10, 1, <<"ct.cancel.cross">>, <<"one-b">>, false),
    ?assertEqual(timeout, recv_frame(C11, 700)),
    _ = D1,
    close(C11),
    ok.

cancel_releases_an_unused_backend_membership(Config) ->
    Queue = <<"ct.cancel.membership">>,
    C0 = open_channel(connect(Config), 1),
    {_, C1} = declare_queue(C0, 1, Queue),
    {_, C2} = consume(C1, 1, Queue, <<"one">>, true),
    R0 = open_channel(connect(Config), 1),
    {_, R1} = consume(R0, 1, Queue, <<"two">>, true),
    Ref = broker_subscription:queue_ref(Queue, <<"t0">>),
    MemberCount = fun() ->
                          length(ets:match_object(broker_subscription_members,
                                                  {{'_', Ref}}))
                  end,
    ?assertEqual(2, MemberCount()),
    _ = cancel(C2, 1, <<"one">>),
    ?assertEqual(1, MemberCount()),
    close(R1),
    ok.

%% §1.5.2.5: closing a channel requeues its unacked deliveries. The old build
%% just forgot the channel map, leaving the claims with a tag nothing could ever
%% ack and pinning the group's `low' until the whole connection died.
channel_close_requeues_unacked_deliveries(Config) ->
    C0 = open_channel(connect(Config), 1),
    {_, C1} = declare_queue(C0, 1, <<"ct.chanclose">>),
    {_, C2} = consume(C1, 1, <<"ct.chanclose">>, <<"c">>, false),
    C3 = publish(C2, 1, <<>>, <<"ct.chanclose">>, <<"orphan">>),
    {D1, C4} = recv_deliver(C3),
    ?assertEqual(<<"orphan">>, maps:get(body, D1)),
    %% Close the channel without acking, then re-open and consume again.
    C5 = send_method(C4, 1, 20, 40, <<200:16, 0:16, 0:16>>),
    {1, 20, 41, _, C6} = recv_method(C5),
    C7 = open_channel(C6, 1),
    {_, C8} = consume(C7, 1, <<"ct.chanclose">>, <<"c2">>, false),
    {D2, C9} = recv_deliver(C8),
    ?assertEqual(<<"orphan">>, maps:get(body, D2)),
    ?assertEqual(true, maps:get(redelivered, D2)),
    C10 = ack(C9, 1, maps:get(delivery_tag, D2)),
    close(C10),
    ok.

channel_close_preserves_another_channels_membership(Config) ->
    Queue = <<"ct.chanclose.cross">>,
    {Queue, P} = partition_of(Queue),
    C0 = open_channel(connect(Config), 1),
    C1 = open_channel(C0, 2),
    {_, C2} = declare_queue(C1, 1, Queue),
    C3 = qos(C2, 1, 1),
    C4 = qos(C3, 2, 1),
    {_, C5} = consume(C4, 1, Queue, <<"one">>, false),
    {_, C6} = consume(C5, 2, Queue, <<"two">>, false),
    C7 = publish(C6, 1, <<>>, Queue, <<"a">>),
    C8 = publish(C7, 1, <<>>, Queue, <<"b">>),
    {D1, C9} = recv_deliver(C8),
    {D2, C10} = recv_deliver(C9),
    Ch1 = maps:get(channel, D1),
    Ch2 = maps:get(channel, D2),
    ?assertNotEqual(Ch1, Ch2),
    C11 = send_method(C10, Ch1, 20, 40, <<200:16, 0:16, 0:16>>),
    {Ch1, 20, 41, _, C12} = recv_method(C11),
    C13 = ack(C12, Ch2, maps:get(delivery_tag, D2)),
    {Redelivered, C14} = recv_deliver(C13),
    ?assertEqual(maps:get(body, D1), maps:get(body, Redelivered)),
    ?assertEqual(true, maps:get(redelivered, Redelivered)),
    ?assertEqual(Ch2, maps:get(channel, Redelivered)),
    C15 = ack(C14, Ch2, maps:get(delivery_tag, Redelivered)),
    ?assertEqual(timeout, recv_frame(C15, 500)),
    Ref = broker_subscription:queue_ref(Queue, <<"t0">>),
    ?assertEqual({ok, 3}, broker_subscription:cursor(Ref, P)),
    close(C15),
    ok.

recover_without_quorum_keeps_the_delivery_tag(Config) ->
    start_shared_cluster(Config),
    Queue = <<"ct.recover.noquorum">>,
    {Queue, P} = partition_of(Queue),
    C0 = open_channel(connect(Config), 1),
    {_, C1} = declare_queue(C0, 1, Queue),
    C2 = publish(C1, 1, <<>>, Queue, <<"held">>),
    {_, C3} = consume(C2, 1, Queue, <<"held">>, false),
    {Delivery, C4} = recv_deliver(C3),
    ok = ra:stop_server(default, {broker_cluster_meta, node()}),
    C5 = recover(C4, 1),
    C6 = ack(C5, 1, maps:get(delivery_tag, Delivery)),
    ?assertEqual(timeout, recv_frame(C6, 500)),
    Ref = broker_subscription:queue_ref(Queue, <<"t0">>),
    [{_, #{assigned := #{1 := _}}}] =
        ets:lookup(broker_subscription_cursors, {Ref, P}),
    close(C6),
    ok.

%% RQ-04: the field-table types a Java client sends survive the round trip.
table_types_roundtrip(Config) ->
    C0 = open_channel(connect(Config), 1),
    {_, C1} = declare_queue(C0, 1, <<"ct.tbl">>),
    {_, C2} = consume(C1, 1, <<"ct.tbl">>, <<"t">>, false),
    %% Hand-built table bytes: $s signed-16, $u unsigned-16, $B unsigned-8,
    %% $l signed-64 (entry = keylen, key, type, value).
    Table = <<1, $s, $s, 5:16/signed,
              1, $u, $u, 7:16,
              1, $B, $B, 9,
              1, $l, $l, (-5):64/signed>>,
    %% content-header: class 60, weight 0, body-size 0, property flags with
    %% only the headers bit (13) set, then the length-prefixed table.
    Header = <<60:16, 0:16, 0:64, 16#2000:16, (byte_size(Table)):32, Table/binary>>,
    Args = <<0:16, (amqp_codec:encode_shortstr(<<>>))/binary,
             (amqp_codec:encode_shortstr(<<"ct.tbl">>))/binary,
             (amqp_codec:encode_bits([false, false]))/binary>>,
    C3 = send_method(C2, 1, 60, 40, Args),
    %% BodySize 0: the header alone completes the publish.
    C4 = send_frame(C3, 2, 1, Header),
    {D, C5} = recv_deliver_props(C4),
    H = maps:get(headers, maps:get(props, D)),
    ?assertEqual(5, maps:get(<<"s">>, H)),
    ?assertEqual(7, maps:get(<<"u">>, H)),
    ?assertEqual(9, maps:get(<<"B">>, H)),
    ?assertEqual(-5, maps:get(<<"l">>, H)),
    close(C5),
    ok.

%% RQ-04: a reserved/unknown field-table type byte must close the connection
%% with 503 instead of corrupting the stream or crashing the process.
unknown_table_type_closes_with_503(Config) ->
    C0 = open_channel(connect(Config), 1),
    {_, C1} = declare_queue(C0, 1, <<"ct.badt">>),
    %% header with a headers-property whose value type byte is 16#77 ('w').
    Table = <<1, $x, 16#77, 3:32, 1, 2, 3>>,
    Header = <<60:16, 0:16, 0:64, 16#2000:16,
               (byte_size(Table)):32, Table/binary>>,
    Args = <<0:16, (amqp_codec:encode_shortstr(<<>>))/binary,
             (amqp_codec:encode_shortstr(<<"ct.badt">>))/binary,
             (amqp_codec:encode_bits([false, false]))/binary>>,
    C2 = send_method(C1, 1, 60, 40, Args),
    %% BodySize 0: the malformed table rides the header alone.
    C3 = send_frame(C2, 2, 1, Header),
    {0, 10, 50, CloseArgs, _C4} = recv_method(C3),
    <<503:16, _/binary>> = CloseArgs,
    ok.

%% RQ-21: server-properties.capabilities names exactly what is implemented.
start_declares_implemented_capabilities(Config) ->
    %% A raw handshake: connect_with/2 already consumes the start frame, and
    %% this case inspects exactly that frame.
    Port = ?config(port, Config),
    {ok, S} = gen_tcp:connect({127, 0, 0, 1}, Port,
                              [binary, {active, false}, {nodelay, true}]),
    C0 = #c{s = S},
    ok = gen_tcp:send(S, <<"AMQP", 0, 0, 9, 1>>),
    {0, 10, 10, Args, C1} = recv_method(C0),
    %% version-major(8) version-minor(8) then the server-properties table.
    <<_Maj:8, _Min:8, Rest/binary>> = Args,
    {Props, _} = amqp_codec:get_table(Rest),
    Caps = maps:get(<<"capabilities">>, Props),
    ?assertEqual(true, maps:get(<<"publisher_confirms">>, Caps)),
    ?assertEqual(true, maps:get(<<"basic.nack">>, Caps)),
    ?assertEqual(true, maps:get(<<"authentication_failure_close">>, Caps)),
    %% Absent, not false: unimplemented features are not declared at all.
    ?assertNot(maps:is_key(<<"consumer_cancel_notify">>, Caps)),
    ?assertNot(maps:is_key(<<"direct_reply_to">>, Caps)),
    close(C1),
    ok.

%%%_* docs/security.md §4: the ACL gate on publish and subscribe -----------

%% ACL rule list: the guest principal may publish and subscribe on the two
%% "ok" queues, and nothing else. A destination is the `amqp/<queue>' form
%% messages are stored and fetched under (amqp_conn:queue_filter/1), so the
%% patterns name the real destinations, not the bare queue name. Each of the
%% four cases below points at a destination these rules do NOT name to prove
%% the refusal, and at one they DO name as the positive control.
acl_allow_rules() ->
    [#{effect => allow, principal => <<"guest">>, action => publish,
       pattern => <<"amqp/ct.aclpub.ok">>},
     #{effect => allow, principal => <<"guest">>, action => subscribe,
       pattern => <<"amqp/ct.aclpub.ok">>},
     #{effect => allow, principal => <<"guest">>, action => publish,
       pattern => <<"amqp/ct.aclsub.ok">>},
     #{effect => allow, principal => <<"guest">>, action => subscribe,
       pattern => <<"amqp/ct.aclsub.ok">>}].

acl_denies_a_publish_outside_the_rule(Config) ->
    ok = application:set_env(broker_security, acl, acl_allow_rules()),
    C0 = open_channel(connect(Config), 1),
    {_, C1} = declare_queue(C0, 1, <<"ct.aclpub.deny">>),
    %% The publish to a destination no allow rule names is refused with AMQP's
    %% own channel-level access-refusal (403) and nothing is appended.
    C2 = publish(C1, 1, <<>>, <<"ct.aclpub.deny">>, <<"nope">>),
    {1, 20, 40, CloseArgs, _C3} = recv_method(C2),
    <<403:16, _/binary>> = CloseArgs,
    %% The refusal is the ACL, not a missing route or a dropped connection: the
    %% channel is closed but the connection is alive and the queue stays empty.
    ?assertEqual(timeout, recv_frame(C2, 400)),
    close(C2),
    ok.

acl_allows_a_publish_inside_the_rule(Config) ->
    ok = application:set_env(broker_security, acl, acl_allow_rules()),
    C0 = open_channel(connect(Config), 1),
    {_, C1} = declare_queue(C0, 1, <<"ct.aclpub.ok">>),
    {_, C2} = consume(C1, 1, <<"ct.aclpub.ok">>, <<"aclpub">>, false),
    %% The destination matches an allow rule, so the message is stored and
    %% delivered exactly as without the gate -- the positive control.
    C3 = publish(C2, 1, <<>>, <<"ct.aclpub.ok">>, <<"yes">>),
    {D, C4} = recv_deliver(C3),
    ?assertEqual(<<"yes">>, maps:get(body, D)),
    close(C4),
    ok.

acl_denies_a_subscribe_outside_the_rule(Config) ->
    ok = application:set_env(broker_security, acl, acl_allow_rules()),
    C0 = open_channel(connect(Config), 1),
    {_, C1} = declare_queue(C0, 1, <<"ct.aclsub.deny">>),
    %% A consume of a destination no subscribe rule names is refused with a 403
    %% channel error; the consumer is never registered (the channel error
    %% aborts the method, so no delivery can reach this channel).
    C2 = consume_expect_error(C1, 1, <<"ct.aclsub.deny">>, <<"deny-tag">>, 403),
    %% Nothing further arrives on the dead channel, and the connection itself is
    %% still usable (a channel error, not a connection close).
    ?assertEqual(timeout, recv_frame(C2, 400)),
    _ = open_channel(C2, 2),
    close(C2),
    ok.

acl_allows_a_subscribe_inside_the_rule(Config) ->
    ok = application:set_env(broker_security, acl, acl_allow_rules()),
    C0 = open_channel(connect(Config), 1),
    {_, C1} = declare_queue(C0, 1, <<"ct.aclsub.ok">>),
    %% The destination matches a subscribe allow rule, so the consumer is
    %% registered and the publish delivered to it -- the positive control.
    {<<"ok-tag">>, C2} = consume(C1, 1, <<"ct.aclsub.ok">>, <<"ok-tag">>, false),
    C3 = publish(C2, 1, <<>>, <<"ct.aclsub.ok">>, <<"recv">>),
    {D, C4} = recv_deliver(C3),
    ?assertEqual(<<"recv">>, maps:get(body, D)),
    close(C4),
    ok.

acl_denies_a_purge_outside_the_rule(Config) ->
    C0 = open_channel(connect(Config), 1),
    {_, C1} = declare_queue(C0, 1, <<"ct.aclsub.deny">>),
    C2 = publish(C1, 1, <<>>, <<"ct.aclsub.deny">>, <<"keep">>),
    C3 = wait_ready_count(C2, 1, <<"ct.aclsub.deny">>, 1, 100),
    close(C3),
    ok = application:set_env(broker_security, acl, acl_allow_rules()),
    C4 = open_channel(connect(Config), 1),
    {1, 20, 40, CloseArgs, C5} = purge_expect_error(
                                    C4, 1, <<"ct.aclsub.deny">>, false, 403),
    <<403:16, _/binary>> = CloseArgs,
    C6 = open_channel(C5, 2),
    _ = wait_ready_count(C6, 2, <<"ct.aclsub.deny">>, 1, 100),
    close(C6),
    ok.

%% The publish gate authorises every bound queue *before* storing to any, so a
%% fanout that reaches one denied queue is refused whole -- no partial write. A
%% rule list that allows publish to ct.aclfan.a but not ct.aclfan.b proves it:
%% the publish to the fanout exchange 403s, and neither queue (not even the
%% allowed a) receives the message.
acl_denies_a_fanout_publish_without_a_partial_write(Config) ->
    ok = application:set_env(
           broker_security, acl,
           [#{effect => allow, principal => <<"guest">>, action => publish,
              pattern => <<"amqp/ct.aclfan.a">>},
            #{effect => allow, principal => <<"guest">>, action => subscribe,
              pattern => <<"amqp/ct.aclfan.a">>},
            #{effect => allow, principal => <<"guest">>, action => subscribe,
              pattern => <<"amqp/ct.aclfan.b">>}]),
    C0 = open_channel(connect(Config), 1),
    C1 = declare_exchange(C0, 1, <<"ct.aclfan">>, <<"fanout">>),
    {_, C2} = declare_queue(C1, 1, <<"ct.aclfan.a">>),
    {_, C3} = declare_queue(C2, 1, <<"ct.aclfan.b">>),
    C4 = bind(C3, 1, <<"ct.aclfan.a">>, <<"ct.aclfan">>, <<>>),
    C5 = bind(C4, 1, <<"ct.aclfan.b">>, <<"ct.aclfan">>, <<>>),
    %% The publish fans out to both; the fanout exchange names no queue on the
    %% wire, so the gate pre-checks every bound destination and refuses whole.
    C6 = publish(C5, 1, <<"ct.aclfan">>, <<"ignored">>, <<"partial">>),
    {1, 20, 40, CloseArgs, C7} = recv_method(C6),
    <<403:16, _/binary>> = CloseArgs,
    %% No partial write: the allowed queue a is empty too. Re-open channel 1
    %% (the 403 closed it) and pull with basic.get -- get-empty means nothing
    %% was stored.
    C8 = open_channel(C7, 1),
    {1, 60, 72, <<0>>, C9} = basic_get(C8, 1, <<"ct.aclfan.a">>),
    close(C9),
    ok.

acl_gates_basic_get_before_claiming(Config) ->
    Queue = <<"ct.aclget">>,
    C0 = open_channel(connect(Config), 1),
    {_, C1} = declare_queue(C0, 1, Queue),
    C2 = publish(C1, 1, <<>>, Queue, <<"keep">>),
    _ = wait_ready_count(C2, 1, Queue, 1, 100),
    ok = application:set_env(broker_security, acl,
                             acl_rule(admin, Queue)),
    C4 = open_channel(connect(Config), 1),
    C5 = basic_get_expect_error(C4, 1, Queue, 403),
    C6 = open_channel(C5, 2),
    _ = wait_ready_count(C6, 2, Queue, 1, 100),
    ok = application:set_env(broker_security, acl,
                             acl_rule(subscribe, Queue)),
    {2, 60, 71, _Args, C7} = basic_get(C6, 2, Queue),
    {2, 2, _Header, C8} = recv_frame(C7),
    {3, 2, <<"keep">>, C9} = recv_frame(C8),
    close(C9),
    ok.

acl_gates_queue_delete_before_removing_state(Config) ->
    Queue = <<"ct.acldelete">>,
    C0 = open_channel(connect(Config), 1),
    {_, C1} = declare_queue(C0, 1, Queue),
    C2 = publish(C1, 1, <<>>, Queue, <<"keep">>),
    _ = wait_ready_count(C2, 1, Queue, 1, 100),
    ok = application:set_env(broker_security, acl,
                             acl_rule(subscribe, Queue)),
    C4 = open_channel(connect(Config), 1),
    C5 = queue_delete_expect_error(C4, 1, Queue, 403),
    C6 = open_channel(C5, 2),
    _ = wait_ready_count(C6, 2, Queue, 1, 100),
    ok = application:set_env(broker_security, acl,
                             acl_rule(admin, Queue)),
    C7 = queue_delete(C6, 2, Queue),
    C8 = open_channel(C7, 3),
    _ = declare_queue_passive_expect_error(C8, 3, Queue, 404),
    close(C8),
    ok.

foreign_tenant_cannot_access_queue_topology_or_payload(Config) ->
    Queue = <<"ct.tenant.owned">>,
    Exchange = <<"ct.tenant.ex">>,
    C0 = open_channel(connect(Config), 1),
    C1 = declare_exchange(C0, 1, Exchange, <<"direct">>),
    {_, C2} = declare_queue(C1, 1, Queue),
    C3 = bind(C2, 1, Queue, Exchange, <<"key">>),
    C4 = publish(C3, 1, <<>>, Queue, <<"keep">>),
    Owner = wait_ready_count(C4, 1, Queue, 1, 100),
    F0 = open_channel(connect_as(Config, <<"bob">>, <<"bob">>), 1),
    F1 = declare_queue_passive_expect_error(F0, 1, Queue, 403),
    F2 = open_channel(F1, 2),
    F3 = declare_queue_expect_error(F2, 2, Queue, 403),
    F4 = open_channel(F3, 3),
    {3, 20, 40, _, F5} = purge_expect_error(F4, 3, Queue, false, 403),
    F6 = open_channel(F5, 4),
    F7 = consume_expect_error(F6, 4, Queue, <<"foreign">>, 403),
    F8 = open_channel(F7, 5),
    F9 = basic_get_expect_error(F8, 5, Queue, 403),
    F10 = open_channel(F9, 6),
    F11 = queue_delete_expect_error(F10, 6, Queue, 403),
    F12 = open_channel(F11, 7),
    F13 = bind_expect_error(F12, 7, Queue, Exchange, <<"key">>, 403),
    F14 = open_channel(F13, 8),
    F15 = unbind_expect_error(F14, 8, Queue, Exchange, <<"key">>, 403),
    F16 = open_channel(F15, 9),
    F17 = publish_expect_error(F16, 9, <<>>, Queue, 403),
    ?assertEqual([Queue], amqp_topo:queues_for(Exchange, <<"key">>)),
    ?assert(amqp_topo:queue_exists(Queue)),
    Owner1 = wait_ready_count(Owner, 1, Queue, 1, 100),
    {1, 60, 71, Args, Owner2} = basic_get(Owner1, 1, Queue),
    Tag = get_ok_tag(Queue, Args),
    {2, 1, _, Owner3} = recv_frame(Owner2),
    {3, 1, <<"keep">>, Owner4} = recv_frame(Owner3),
    close(F17),
    close(ack(Owner4, 1, Tag)),
    ok.

basic_get_filters_foreign_tenant_records(Config) ->
    Queue = <<"ct.tenant.get">>,
    {Queue, P} = partition_of(Queue),
    C0 = open_channel(connect(Config), 1),
    {_, C1} = declare_queue(C0, 1, Queue),
    {ok, _} = append_amqp_record(P, Queue, <<"t1">>, <<"foreign">>),
    {ok, _} = append_amqp_record(P, Queue, <<"t0">>, <<"mine">>),
    C2 = wait_ready_count(C1, 1, Queue, 1, 100),
    {1, 60, 71, Args, C3} = basic_get(C2, 1, Queue),
    Tag = get_ok_tag(Queue, Args),
    {2, 1, _, C4} = recv_frame(C3),
    {3, 1, <<"mine">>, C5} = recv_frame(C4),
    C6 = ack(C5, 1, Tag),
    {1, 60, 72, <<0>>, C7} = basic_get(C6, 1, Queue),
    close(C7),
    ok.

consume_filters_foreign_tenant_records(Config) ->
    Queue = <<"ct.tenant.consume">>,
    {Queue, P} = partition_of(Queue),
    C0 = open_channel(connect(Config), 1),
    {_, C1} = declare_queue(C0, 1, Queue),
    {ok, _} = append_amqp_record(P, Queue, <<"t1">>, <<"foreign">>),
    {ok, _} = append_amqp_record(P, Queue, <<"t0">>, <<"mine">>),
    {_, C2} = consume(C1, 1, Queue, <<"mine">>, true),
    {Delivery, C3} = recv_deliver(C2),
    ?assertEqual(<<"mine">>, maps:get(body, Delivery)),
    close(C3),
    ok.

queue_generation_fences_stale_ack(Config) ->
    start_shared_cluster(Config),
    Queue = <<"ct.generation.ack">>,
    {Queue, P} = partition_of(Queue),
    C0 = open_channel(connect(Config), 1),
    C1 = open_channel(C0, 2),
    {_, C2} = declare_queue(C1, 1, Queue),
    C3 = publish(C2, 1, <<>>, Queue, <<"old">>),
    {OldTag, C4} = get_delivery(C3, 1, Queue),
    C5 = queue_delete(C4, 2, Queue),
    {_, C6} = declare_queue(C5, 1, Queue),
    {NewTag, C7} = get_delivery(C6, 1, Queue),
    Ref = broker_subscription:queue_ref(Queue, <<"t0">>),
    [{_, #{assigned := #{1 := _}}}] =
        ets:lookup(broker_subscription_cursors, {Ref, P}),
    C8 = ack(C7, 1, OldTag),
    {1, 60, 72, <<0>>, C9} = basic_get(C8, 1, Queue),
    ?assertEqual({ok, 1}, broker_subscription:cursor(Ref, P)),
    [{_, #{assigned := #{1 := _}}}] =
        ets:lookup(broker_subscription_cursors, {Ref, P}),
    C10 = ack(C9, 1, NewTag),
    {1, 60, 72, <<0>>, C11} = basic_get(C10, 1, Queue),
    ?assertEqual({ok, 2}, broker_subscription:cursor(Ref, P)),
    close(C11),
    ok.

queue_generation_fences_stale_requeue(Config) ->
    start_shared_cluster(Config),
    Queue = <<"ct.generation.requeue">>,
    {Queue, P} = partition_of(Queue),
    C0 = open_channel(connect(Config), 1),
    {_, C1} = declare_queue(C0, 1, Queue),
    C2 = publish(C1, 1, <<>>, Queue, <<"old">>),
    {OldTag, C3} = get_delivery(C2, 1, Queue),
    C4 = queue_delete(C3, 1, Queue),
    {_, C5} = declare_queue(C4, 1, Queue),
    {NewTag, C6} = get_delivery(C5, 1, Queue),
    C7 = qos(C6, 1, 0),
    Ref = broker_subscription:queue_ref(Queue, <<"t0">>),
    [{_, #{assigned := #{1 := _}}}] =
        ets:lookup(broker_subscription_cursors, {Ref, P}),
    C8 = nack(C7, 1, OldTag, false, true),
    C9 = qos(C8, 1, 0),
    [{_, #{assigned := #{1 := _}}}] =
        ets:lookup(broker_subscription_cursors, {Ref, P}),
    C10 = ack(C9, 1, NewTag),
    C11 = qos(C10, 1, 0),
    ?assertEqual({ok, 2}, broker_subscription:cursor(Ref, P)),
    close(C11),
    ok.

local_queue_generation_fences_stale_ack(Config) ->
    Queue = <<"ct.local.generation.ack">>,
    {Queue, P} = partition_of(Queue),
    C0 = open_channel(connect(Config), 1),
    C1 = open_channel(C0, 2),
    {_, C2} = declare_queue(C1, 1, Queue),
    C3 = publish(C2, 1, <<>>, Queue, <<"old">>),
    {OldTag, C4} = get_delivery(C3, 1, Queue),
    C5 = queue_delete(C4, 2, Queue),
    {_, C6} = declare_queue(C5, 1, Queue),
    {NewTag, C7} = get_delivery(C6, 1, Queue),
    ?assertNotEqual(OldTag, NewTag),
    Ref = broker_subscription:queue_ref(Queue, <<"t0">>),
    C8 = ack(C7, 1, OldTag),
    {1, 60, 72, <<0>>, C9} = basic_get(C8, 1, Queue),
    ?assertEqual({ok, 1}, broker_subscription:cursor(Ref, P)),
    [{_, #{assigned := #{1 := _}}}] =
        ets:lookup(broker_subscription_cursors, {Ref, P}),
    C10 = ack(C9, 1, NewTag),
    {1, 60, 72, <<0>>, C11} = basic_get(C10, 1, Queue),
    ?assertEqual({ok, 2}, broker_subscription:cursor(Ref, P)),
    close(C11),
    ok.

%% A remote queue.delete cannot cancel this connection's consumer. Once another
%% connection recreates the queue, neither the push loop nor basic.get may adopt
%% the new generation through that stale registration.
stale_consumer_cannot_rejoin_recreated_queue(Config) ->
    %% Keep the poll loop from retiring the registration before the explicit
    %% get below; consume itself still performs one immediate pull.
    ok = application:set_env(broker_proto_amqp, poll_ms, 60000),
    try
        Queue = <<"ct.stale.consumer">>,
        {Queue, P} = partition_of(Queue),
        C0 = open_channel(connect(Config), 1),
        {_, C1} = declare_queue(C0, 1, Queue),
        R0 = open_channel(connect(Config), 1),
        {_, R1} = consume(R0, 1, Queue, <<"stale">>, false),
        %% Bypass dispatch so this old-generation record is still ready when
        %% the queue is deleted and recreated.
        {ok, _} = append_amqp_record(P, Queue, <<"t0">>, <<"old">>),
        C2 = queue_delete(C1, 1, Queue),
        {_, C3} = declare_queue(C2, 1, Queue),
        {1, 60, 30, _, R2} = recv_method(R1),
        %% A get on the surviving connection must not re-join the recreated
        %% queue or drain either its inherited old record or a later new one.
        {1, 60, 72, <<0>>, R2} = basic_get(R2, 1, Queue),
        C4 = publish(C3, 1, <<>>, Queue, <<"new-generation">>),
        C5 = wait_ready_count(C4, 1, Queue, 2, 100),
        ?assertEqual(timeout, recv_frame(R2, 300)),
        %% A newly registered consumer still joins and receives both records.
        {_, R3} = consume(R2, 1, Queue, <<"fresh">>, true),
        {Old, R4} = recv_deliver(R3),
        ?assertEqual(<<"old">>, maps:get(body, Old)),
        {New, R5} = recv_deliver(R4),
        ?assertEqual(<<"new-generation">>, maps:get(body, New)),
        ?assertEqual(<<"fresh">>, maps:get(consumer_tag, New)),
        close(R5),
        close(C5),
        ok
    after
        ok = application:set_env(broker_proto_amqp, poll_ms, 25)
    end.

stale_consumer_retirement_sends_basic_cancel(Config) ->
    ok = application:set_env(broker_proto_amqp, poll_ms, 10),
    try
        Queue = <<"ct.stale.consumer.cancel">>,
        C0 = open_channel(connect(Config), 1),
        {_, C1} = declare_queue(C0, 1, Queue),
        {_, C2} = consume(C1, 1, Queue, <<"retired">>, false),
        ok = broker_subscription:delete_queue(Queue, <<"t0">>),
        {1, 60, 30, Args, C3} = recv_method(C2),
        {Tag, Rest} = amqp_codec:get_shortstr(Args),
        ?assertEqual(<<"retired">>, Tag),
        ?assertEqual(<<0>>, Rest),
        close(C3),
        ok
    after
        ok = application:set_env(broker_proto_amqp, poll_ms, 25)
    end.

queue_delete_cancels_consumers_before_recreation(Config) ->
    Queue = <<"ct.delete.consumer">>,
    C0 = open_channel(connect(Config), 1),
    {_, C1} = declare_queue(C0, 1, Queue),
    R0 = open_channel(connect(Config), 1),
    {_, R1} = declare_queue(R0, 1, Queue),
    C2 = publish(C1, 1, <<>>, Queue, <<"old">>),
    {_, C3} = consume(C2, 1, Queue, <<"old-consumer">>, false),
    {Delivery, C4} = recv_deliver(C3),
    ?assertEqual(<<"old">>, maps:get(body, Delivery)),
    C5 = ack(C4, 1, maps:get(delivery_tag, Delivery)),
    {_, R2} = consume(R1, 1, Queue, <<"remote-consumer">>, true),
    C5b = open_channel(C5, 2),
    C6 = queue_delete(C5b, 2, Queue),
    {1, 60, 30, _, C7} = recv_method(C6),
    {1, 60, 30, _, R3} = recv_method(R2),
    C8 = open_channel(C7, 3),
    {_, C9} = declare_queue(C8, 3, Queue),
    %% queue.delete deliberately does not remove shared-WAL records (RQ-12).
    %% Purge the recreated cursor so the fresh publish is the only ready record.
    {3, 50, 31, _Purged, C10} = queue_purge(C9, 3, Queue, false),
    C11 = publish(C10, 3, <<>>, Queue, <<"new">>),
    C12 = wait_ready_count(C11, 3, Queue, 1, 100),
    ?assertEqual(timeout, recv_frame(C12)),
    ?assertEqual(timeout, recv_frame(R3)),
    {3, 60, 71, Args, C13} = basic_get(C12, 3, Queue),
    Tag = get_ok_tag(Queue, Args),
    {2, 3, _, C14} = recv_frame(C13),
    {3, 3, <<"new">>, C15} = recv_frame(C14),
    close(ack(C15, 3, Tag)),
    ok.

exchange_redeclare_checks_durable_and_other_flags(Config) ->
    C0 = open_channel(connect(Config), 1),
    C1 = declare_exchange_flags(C0, 1, <<"ct.flags.ex">>, <<"direct">>,
                                true, false, false),
    C2 = declare_exchange_flags(C1, 1, <<"ct.flags.ex">>, <<"direct">>,
                                false, false, false),
    {1, 20, 40, Args, C3} = C2,
    <<406:16, _/binary>> = Args,
    C4 = open_channel(C3, 2),
    _ = declare_exchange_flags(C4, 2, <<"ct.flags.ex">>, <<"direct">>,
                               true, false, false),
    close(C4),
    ok.

exchange_delete_if_unused_checks_bindings(Config) ->
    C0 = open_channel(connect(Config), 1),
    C1 = declare_exchange_flags(C0, 1, <<"ct.if-unused.ex">>, <<"direct">>,
                                false, false, false),
    {_, C2} = declare_queue(C1, 1, <<"ct.if-unused.q">>),
    C3 = bind(C2, 1, <<"ct.if-unused.q">>, <<"ct.if-unused.ex">>, <<"k">>),
    C4 = exchange_delete(C3, 1, <<"ct.if-unused.ex">>, true),
    {1, 20, 40, Args, C5} = C4,
    <<406:16, _/binary>> = Args,
    C6 = open_channel(C5, 2),
    C7 = unbind(C6, 2, <<"ct.if-unused.q">>, <<"ct.if-unused.ex">>, <<"k">>),
    ?assertNotMatch({_, 20, 40, _, _},
                    exchange_delete(C7, 2, <<"ct.if-unused.ex">>, true)),
    close(C6),
    ok.

default_exchange_delete_is_refused(Config) ->
    C0 = open_channel(connect(Config), 1),
    C1 = exchange_delete(C0, 1, <<>>, false),
    {1, 20, 40, Args, C2} = C1,
    <<403:16, _/binary>> = Args,
    _ = open_channel(C2, 2),
    ?assertEqual({ok, direct}, amqp_topo:exchange_type(<<>>)),
    ok.

internal_exchange_refuses_direct_publish(Config) ->
    C0 = open_channel(connect(Config), 1),
    C1 = confirm_select(C0, 1),
    C2 = declare_exchange_flags(C1, 1, <<"ct.internal.ex">>, <<"fanout">>,
                                false, false, true),
    C3 = publish(C2, 1, <<"ct.internal.ex">>, <<>>, <<"body">>),
    {1, 20, 40, Args, C4} = recv_method(C3),
    <<403:16, _/binary>> = Args,
    C5 = send_method(C4, 1, 60, 10, <<0:32, 1:16, 0:8>>),
    ?assertEqual(timeout, recv_frame(C5, 500)),
    close(C5),
    ok.

exclusive_queue_refuses_another_connection(Config) ->
    Queue = <<"ct.exclusive.q">>,
    C0 = open_channel(connect(Config), 1),
    {_, C1} = declare_queue_flags(C0, 1, Queue, false, true, false),
    R0 = open_channel(connect(Config), 1),
    R1 = declare_queue_flags(R0, 1, Queue, false, true, false),
    {1, 20, 40, Args, _} = R1,
    <<403:16, _/binary>> = Args,
    close(C1),
    ok.

auto_delete_queue_is_removed_on_disconnect(Config) ->
    Queue = <<"ct.auto-delete.q">>,
    C0 = open_channel(connect(Config), 1),
    {_, C1} = declare_queue_flags(C0, 1, Queue, false, false, true),
    {_, C2} = consume(C1, 1, Queue, <<"auto">>, true),
    close(C2),
    P0 = open_channel(connect(Config), 1),
    P1 = wait_queue_absent(P0, 1, Queue, 200),
    _ = declare_queue(P1, 1, Queue),
    close(P1),
    ok.

channel_error_cleans_up_an_auto_delete_consumer(Config) ->
    Queue = <<"ct.channel-error.auto-delete.q">>,
    C0 = open_channel(connect(Config), 1),
    {_, C1} = declare_queue_flags(C0, 1, Queue, false, false, true),
    {_, C2} = consume(C1, 1, Queue, <<"auto">>, true),
    C3 = exchange_delete(C2, 1, <<"ct.channel-error.missing">>, false),
    {1, 20, 40, <<404:16, _/binary>>, C4} = C3,
    C5 = open_channel(C4, 2),
    C6 = wait_queue_absent(C5, 2, Queue, 200),
    close(C6),
    ok.

queue_declare_counts_consumers_across_connections(Config) ->
    Queue = <<"ct.consumer-count.q">>,
    C0 = open_channel(connect(Config), 1),
    {_, C1} = declare_queue(C0, 1, Queue),
    R0 = open_channel(connect(Config), 1),
    {_, R1} = consume(R0, 1, Queue, <<"remote">>, true),
    C1b = open_channel(C1, 2),
    {Queue, Count, C2} = queue_declare_counts(C1b, 2, Queue),
    ?assertEqual(1, Count),
    close(R1),
    close(C2),
    ok.

queue_delete_if_unused_checks_all_connections(Config) ->
    Queue = <<"ct.remote-if-unused.q">>,
    C0 = open_channel(connect(Config), 1),
    {_, C1} = declare_queue(C0, 1, Queue),
    R0 = open_channel(connect(Config), 1),
    {_, R1} = consume(R0, 1, Queue, <<"remote">>, true),
    C2 = queue_delete_flags(C1, 1, Queue, true, false),
    {1, 20, 40, Args, C3} = C2,
    <<406:16, _/binary>> = Args,
    C4 = open_channel(C3, 2),
    _ = cancel(R1, 1, <<"remote">>),
    ?assertNotMatch({_, 20, 40, _, _}, queue_delete_flags(C4, 2, Queue, true, false)),
    close(C4),
    close(R1),
    ok.

queue_delete_if_empty_checks_ready_messages(Config) ->
    Queue = <<"ct.if-empty.q">>,
    C0 = open_channel(connect(Config), 1),
    {_, C1} = declare_queue(C0, 1, Queue),
    C2 = publish(C1, 1, <<>>, Queue, <<"ready">>),
    C3 = wait_ready_count(C2, 1, Queue, 1, 100),
    C4 = queue_delete_flags(C3, 1, Queue, false, true),
    {1, 20, 40, Args, C5} = C4,
    <<406:16, _/binary>> = Args,
    C6 = open_channel(C5, 2),
    {2, 50, 31, _Purged, C7} = queue_purge(C6, 2, Queue, false),
    ?assertNotMatch({_, 20, 40, _, _}, queue_delete_flags(C7, 2, Queue, false, true)),
    close(C6),
    ok.

exclusive_consume_refuses_an_existing_consumer(Config) ->
    Queue = <<"ct.exclusive-consumer.q">>,
    C0 = open_channel(connect(Config), 1),
    {_, C1} = declare_queue(C0, 1, Queue),
    {_, C2} = consume(C1, 1, Queue, <<"first">>, true),
    R0 = open_channel(connect(Config), 1),
    R1 = consume_flags(R0, 1, Queue, <<"second">>, true, true),
    {1, 20, 40, Args, _} = R1,
    <<403:16, _/binary>> = Args,
    close(C2),
    ok.

queue_delete_notifies_another_connection(Config) ->
    Queue = <<"ct.delete-notify.q">>,
    C0 = open_channel(connect(Config), 1),
    {_, C1} = declare_queue(C0, 1, Queue),
    R0 = open_channel(connect(Config), 1),
    {_, R1} = consume(R0, 1, Queue, <<"remote-tag">>, true),
    C1b = open_channel(C1, 2),
    C2 = queue_delete(C1b, 2, Queue),
    {1, 60, 30, RemoteArgs, R2} = recv_method(R1),
    {RemoteTag, _} = amqp_codec:get_shortstr(RemoteArgs),
    ?assertEqual(<<"remote-tag">>, RemoteTag),
    close(C2),
    close(R2),
    ok.

start_shared_cluster(Config) ->
    ok = application:set_env(broker_cluster, data_dir,
                             filename:join([?config(data_dir, Config), "ra"])),
    ok = application:set_env(broker_cluster, members, []),
    ok = application:set_env(broker_cluster, quorum_timeout_ms, 3000),
    ok = application:set_env(broker_subscription, cluster_shared_rebalance, true),
    {ok, Cache} = broker_cluster_cache:start_link(),
    unlink(Cache),
    {ok, Meta} = broker_cluster_meta:start_link(),
    unlink(Meta),
    ok.

get_ok_tag(Queue, Args) ->
    Len = byte_size(Queue),
    <<Tag:64, _Redelivered:8, 0:8, Len:8, Queue:Len/binary,
      _MessageCount:32>> = Args,
    Tag.

get_delivery(C, Ch, Queue) ->
    {Ch, 60, 71, Args, C1} = basic_get(C, Ch, Queue),
    Tag = get_ok_tag(Queue, Args),
    {2, Ch, _, C2} = recv_frame(C1),
    {3, Ch, _, C3} = recv_frame(C2),
    {Tag, C3}.

acl_rule(Action, Queue) ->
    [#{effect => allow, principal => <<"guest">>, action => Action,
       pattern => queue_filter(Queue)}].

queue_filter(Queue) ->
    <<"amqp/", Queue/binary>>.

restart_broker(Config) ->
    stop_all(),
    {ok, _} = application:ensure_all_started(broker_storage),
    ok = create_partitions(),
    {ok, _} = application:ensure_all_started(broker_proto_amqp),
    [{port, listener_port()} | proplists:delete(port, Config)].

same_partition_queues(Base) ->
    {QA, P} = partition_of(<<Base/binary, ".a">>),
    {QB, P} = partition_of_same(<<Base/binary, ".b">>, 1, P),
    {QA, QB, P}.

partition_of_same(Base, N, P) ->
    Queue = <<Base/binary, (integer_to_binary(N))/binary>>,
    case partition_of(Queue) of
        {Queue, P} -> {Queue, P};
        {Queue, _Other} -> partition_of_same(Base, N + 1, P)
    end.

partition_of(Queue) ->
    {ok, Env} = broker_router:env(),
    Destination = <<"amqp/", Queue/binary>>,
    {ok, [{P, _Refs}]} = broker_router_hash:route(Destination, #{}, Env),
    {Queue, P}.

append_amqp_record(Partition, Queue, Tenant, Body) ->
    Msg = #broker_message{
              message_id = Body, tenant_id = Tenant,
              destination = queue_filter(Queue), partition_id = Partition,
              payload = Body, payload_encoding = raw, headers = #{},
              proto_meta = #{<<"amqp">> => #{<<"exchange">> => <<>>,
                                              <<"routing_key">> => Queue}},
              persistence = durable, reliability = fsync,
              created_at = erlang:system_time(millisecond)},
    broker_queue:append(Partition, Msg, fsync).

wait_ready_count(C, Ch, Queue, Want, Budget) ->
    Args = <<0:16, (amqp_codec:encode_shortstr(Queue))/binary,
             (amqp_codec:encode_bits([true, false, false, false, false]))/binary,
             (amqp_codec:encode_table(#{}))/binary>>,
    C1 = send_method(C, Ch, 50, 10, Args),
    {Ch, 50, 11, Reply, C2} = recv_method(C1),
    {_Q, Rest} = amqp_codec:get_shortstr(Reply),
    <<Ready:32, _Consumers:32>> = Rest,
    case Ready of
        Want -> C2;
        _ when Budget > 0 ->
            timer:sleep(25),
            wait_ready_count(C2, Ch, Queue, Want, Budget - 1);
        _ -> ct:fail({ready_count, Ready, Want})
    end.

queue_purge(C, Ch, Queue, NoWait) ->
    Args = <<0:16, (amqp_codec:encode_shortstr(Queue))/binary,
             (amqp_codec:encode_bits([NoWait]))/binary>>,
    C1 = send_method(C, Ch, 50, 30, Args),
    case NoWait of
        true -> C1;
        false ->
            {Ch, 50, 31, Reply, C2} = recv_method(C1),
            <<Count:32>> = Reply,
            {Ch, 50, 31, <<Count:32>>, C2}
    end.

purge_expect_error(C, Ch, Queue, NoWait, Code) ->
    Args = <<0:16, (amqp_codec:encode_shortstr(Queue))/binary,
             (amqp_codec:encode_bits([NoWait]))/binary>>,
    C1 = send_method(C, Ch, 50, 30, Args),
    {Ch, 20, 40, CloseArgs, C2} = recv_method(C1),
    <<Code:16, _/binary>> = CloseArgs,
    {Ch, 20, 40, CloseArgs, C2}.

connect(Config) ->
    connect_as(Config, <<"guest">>, <<"guest">>).

connect_as(Config, User, Pass) ->
    connect_as_vhost(Config, User, Pass, <<"/">>).

connect_as_vhost(Config, User, Pass, VHost) ->
    C2 = connect_with(Config, User, Pass),
    {0, 10, 30, _Tune, C3} = recv_method(C2),
    C4 = send_method(C3, 0, 10, 31, <<2047:16, 131072:32, 0:16>>),
    Open = <<(amqp_codec:encode_shortstr(VHost))/binary,
             (amqp_codec:encode_shortstr(<<>>))/binary, 0:8>>,
    C5 = send_method(C4, 0, 10, 40, Open),
    {0, 10, 41, _, C6} = recv_method(C5),
    C6.

%% @doc The handshake that also ECHOES a heartbeat value in tune-ok, and
%% reports the heartbeat the server proposed. `Hb' is the negotiated client
%% side; the server's own proposal is returned so a test can assert it.
connect_with_heartbeat(Config, Hb) ->
    C2 = connect_with(Config, <<"guest">>, <<"guest">>),
    {0, 10, 30, <<2047:16, 131072:32, ServerHb:16>>, C3} = recv_method(C2),
    C4 = send_method(C3, 0, 10, 31, <<2047:16, 131072:32, Hb:16>>),
    Open = <<(amqp_codec:encode_shortstr(<<"/">>))/binary,
             (amqp_codec:encode_shortstr(<<>>))/binary, 0:8>>,
    C5 = send_method(C4, 0, 10, 40, Open),
    {0, 10, 41, _, C6} = recv_method(C5),
    {ServerHb, C6}.

%% @doc The AMQP handshake up to `connection.tune', with the given PLAIN
%% credentials.  The caller finishes the handshake (tune-ok, open).
connect_with(Config, User, Pass) ->
    Port = ?config(port, Config),
    {ok, S} = gen_tcp:connect({127, 0, 0, 1}, Port,
                              [binary, {active, false}, {nodelay, true}]),
    C0 = #c{s = S},
    ok = gen_tcp:send(S, <<"AMQP", 0, 0, 9, 1>>),
    {0, 10, 10, _Start, C1} = recv_method(C0),
    StartOk = <<(amqp_codec:encode_table(#{<<"product">> => <<"ct">>}))/binary,
                (amqp_codec:encode_shortstr(<<"PLAIN">>))/binary,
                (amqp_codec:encode_longstr(<<0, User/binary, 0, Pass/binary>>))/binary,
                (amqp_codec:encode_shortstr(<<"en_US">>))/binary>>,
    C2 = send_method(C1, 0, 10, 11, StartOk),
    C2.

%% @doc The handshake with credentials the broker must refuse.  The broker
%% closes the connection, so the client's next read fails.
connect_expecting_refusal(Config, User, Pass) ->
    C1 = connect_with(Config, User, Pass),
    case recv_method(C1) of
        timeout -> {error, closed};
        {0, 10, 50, _, _} -> {error, closed};
        _Other -> {error, closed}
    end.

open_channel(C, Ch) ->
    C1 = send_method(C, Ch, 20, 10, amqp_codec:encode_shortstr(<<>>)),
    {Ch, 20, 11, _, C2} = recv_method(C1),
    C2.

declare_exchange(C, Ch, Name, Type) ->
    Args = <<0:16, (amqp_codec:encode_shortstr(Name))/binary,
             (amqp_codec:encode_shortstr(Type))/binary,
             (amqp_codec:encode_bits([false, false, false, false, false]))/binary,
             (amqp_codec:encode_table(#{}))/binary>>,
    C1 = send_method(C, Ch, 40, 10, Args),
    {Ch, 40, 11, _, C2} = recv_method(C1),
    C2.

declare_exchange_flags(C, Ch, Name, Type, Durable, AutoDelete, Internal) ->
    Args = <<0:16, (amqp_codec:encode_shortstr(Name))/binary,
             (amqp_codec:encode_shortstr(Type))/binary,
             (amqp_codec:encode_bits([false, Durable, AutoDelete,
                                      Internal, false]))/binary,
             (amqp_codec:encode_table(#{}))/binary>>,
    C1 = send_method(C, Ch, 40, 10, Args),
    case recv_method(C1) of
        {Ch, 40, 11, _, C2} -> C2;
        {Ch, 20, 40, _, _} = Error -> Error
    end.

declare_queue_flags(C, Ch, Name, Durable, Exclusive, AutoDelete) ->
    Args = <<0:16, (amqp_codec:encode_shortstr(Name))/binary,
             (amqp_codec:encode_bits([false, Durable, Exclusive,
                                      AutoDelete, false]))/binary,
             (amqp_codec:encode_table(#{}))/binary>>,
    C1 = send_method(C, Ch, 50, 10, Args),
    case recv_method(C1) of
        {Ch, 50, 11, Reply, C2} ->
            {Queue, _} = amqp_codec:get_shortstr(Reply),
            {Queue, C2};
        {Ch, 20, 40, _, _} = Error -> Error
    end.

exchange_delete(C, Ch, Name, IfUnused) ->
    Args = <<0:16, (amqp_codec:encode_shortstr(Name))/binary,
             (amqp_codec:encode_bits([IfUnused, false]))/binary>>,
    C1 = send_method(C, Ch, 40, 20, Args),
    case recv_method(C1) of
        {Ch, 40, 21, _, C2} -> C2;
        {Ch, 20, 40, _, _} = Error -> Error
    end.

queue_delete_flags(C, Ch, Queue, IfUnused, IfEmpty) ->
    Args = <<0:16, (amqp_codec:encode_shortstr(Queue))/binary,
             (amqp_codec:encode_bits([IfUnused, IfEmpty, false]))/binary>>,
    C1 = send_method(C, Ch, 50, 40, Args),
    case recv_method(C1) of
        {Ch, 50, 41, _, C2} -> C2;
        {Ch, 20, 40, _, _} = Error -> Error
    end.

queue_declare_counts(C, Ch, Queue) ->
    Args = <<0:16, (amqp_codec:encode_shortstr(Queue))/binary,
             (amqp_codec:encode_bits([false, false, false, false, false]))/binary,
             (amqp_codec:encode_table(#{}))/binary>>,
    C1 = send_method(C, Ch, 50, 10, Args),
    {Ch, 50, 11, Reply, C2} = recv_method(C1),
    {Declared, Rest} = amqp_codec:get_shortstr(Reply),
    <<_Ready:32, Count:32>> = Rest,
    {Declared, Count, C2}.

declare_queue(C, Ch, Name) ->
    Args = <<0:16, (amqp_codec:encode_shortstr(Name))/binary,
             (amqp_codec:encode_bits([false, false, false, false, false]))/binary,
             (amqp_codec:encode_table(#{}))/binary>>,
    C1 = send_method(C, Ch, 50, 10, Args),
    {Ch, 50, 11, Reply, C2} = recv_method(C1),
    {Queue, _} = amqp_codec:get_shortstr(Reply),
    {Queue, C2}.

declare_queue_expect_error(C, Ch, Name, Code) ->
    Args = <<0:16, (amqp_codec:encode_shortstr(Name))/binary,
             (amqp_codec:encode_bits([false, false, false, false, false]))/binary,
             (amqp_codec:encode_table(#{}))/binary>>,
    method_expect_error(C, Ch, 50, 10, Args, Code).

bind_expect_error(C, Ch, Queue, Exchange, RK, Code) ->
    Args = <<0:16, (amqp_codec:encode_shortstr(Queue))/binary,
             (amqp_codec:encode_shortstr(Exchange))/binary,
             (amqp_codec:encode_shortstr(RK))/binary,
             (amqp_codec:encode_bits([false]))/binary,
             (amqp_codec:encode_table(#{}))/binary>>,
    method_expect_error(C, Ch, 50, 20, Args, Code).

unbind_expect_error(C, Ch, Queue, Exchange, RK, Code) ->
    Args = <<0:16, (amqp_codec:encode_shortstr(Queue))/binary,
             (amqp_codec:encode_shortstr(Exchange))/binary,
             (amqp_codec:encode_shortstr(RK))/binary,
             (amqp_codec:encode_bits([false]))/binary,
             (amqp_codec:encode_table(#{}))/binary>>,
    method_expect_error(C, Ch, 50, 50, Args, Code).

publish_expect_error(C, Ch, Exchange, RK, Code) ->
    Args = <<0:16, (amqp_codec:encode_shortstr(Exchange))/binary,
             (amqp_codec:encode_shortstr(RK))/binary,
             (amqp_codec:encode_bits([false, false]))/binary>>,
    C1 = send_method(C, Ch, 60, 40, Args),
    C2 = send_frame(C1, 2, Ch, amqp_codec:encode_content_header(0)),
    channel_error_reply(C2, Ch, Code).

method_expect_error(C, Ch, Class, Method, Args, Code) ->
    C1 = send_method(C, Ch, Class, Method, Args),
    channel_error_reply(C1, Ch, Code).

channel_error_reply(C, Ch, Code) ->
    {Ch, 20, 40, CloseArgs, C2} = recv_method(C),
    <<Code:16, _/binary>> = CloseArgs,
    C2.

declare_queue_passive_expect_error(C, Ch, Name, Code) ->
    Args = <<0:16, (amqp_codec:encode_shortstr(Name))/binary,
             (amqp_codec:encode_bits([true, false, false, false, false]))/binary,
             (amqp_codec:encode_table(#{}))/binary>>,
    C1 = send_method(C, Ch, 50, 10, Args),
    {Ch, 20, 40, CloseArgs, C2} = recv_method(C1),
    <<Code:16, _/binary>> = CloseArgs,
    C2.

bind(C, Ch, Queue, Exchange, RK) ->
    Args = <<0:16, (amqp_codec:encode_shortstr(Queue))/binary,
             (amqp_codec:encode_shortstr(Exchange))/binary,
             (amqp_codec:encode_shortstr(RK))/binary,
             (amqp_codec:encode_bits([false]))/binary,
             (amqp_codec:encode_table(#{}))/binary>>,
    C1 = send_method(C, Ch, 50, 20, Args),
    {Ch, 50, 21, _, C2} = recv_method(C1),
    C2.

bind_with_args(C, Ch, Queue, Exchange, RK, Args) ->
    Payload = <<0:16, (amqp_codec:encode_shortstr(Queue))/binary,
                (amqp_codec:encode_shortstr(Exchange))/binary,
                (amqp_codec:encode_shortstr(RK))/binary,
                (amqp_codec:encode_bits([false]))/binary,
                (amqp_codec:encode_table(Args))/binary>>,
    C1 = send_method(C, Ch, 50, 20, Payload),
    {Ch, 50, 21, _, C2} = recv_method(C1),
    C2.

unbind(C, Ch, Queue, Exchange, RK) ->
    Args = <<0:16, (amqp_codec:encode_shortstr(Queue))/binary,
             (amqp_codec:encode_shortstr(Exchange))/binary,
             (amqp_codec:encode_shortstr(RK))/binary,
             (amqp_codec:encode_table(#{}))/binary>>,
    C1 = send_method(C, Ch, 50, 50, Args),
    {Ch, 50, 51, _, C2} = recv_method(C1),
    C2.

queue_delete(C, Ch, Queue) ->
    Args = <<0:16, (amqp_codec:encode_shortstr(Queue))/binary,
             (amqp_codec:encode_bits([false, false, false]))/binary>>,
    C1 = send_method(C, Ch, 50, 40, Args),
    {Ch, 50, 41, _, C2} = recv_method(C1),
    C2.

queue_delete_expect_error(C, Ch, Queue, Code) ->
    Args = <<0:16, (amqp_codec:encode_shortstr(Queue))/binary,
             (amqp_codec:encode_bits([false, false, false]))/binary>>,
    C1 = send_method(C, Ch, 50, 40, Args),
    {Ch, 20, 40, CloseArgs, C2} = recv_method(C1),
    <<Code:16, _/binary>> = CloseArgs,
    C2.

basic_get_expect_error(C, Ch, Queue, Code) ->
    Args = <<0:16, (amqp_codec:encode_shortstr(Queue))/binary,
             (amqp_codec:encode_bits([false]))/binary>>,
    C1 = send_method(C, Ch, 60, 70, Args),
    {Ch, 20, 40, CloseArgs, C2} = recv_method(C1),
    <<Code:16, _/binary>> = CloseArgs,
    C2.

%% basic.consume that the broker must refuse: expect a channel.close with the
%% given reply code instead of consume-ok (used by the ACL subscribe gate test).
consume_expect_error(C, Ch, Queue, Tag, Code) ->
    Args = <<0:16, (amqp_codec:encode_shortstr(Queue))/binary,
             (amqp_codec:encode_shortstr(Tag))/binary,
             (amqp_codec:encode_bits([false, false, false, false]))/binary,
             (amqp_codec:encode_table(#{}))/binary>>,
    C1 = send_method(C, Ch, 60, 20, Args),
    {Ch, 20, 40, CloseArgs, C2} = recv_method(C1),
    <<Code:16, _/binary>> = CloseArgs,
    C2.

consume(C, Ch, Queue, Tag, NoAck) ->
    Args = <<0:16, (amqp_codec:encode_shortstr(Queue))/binary,
             (amqp_codec:encode_shortstr(Tag))/binary,
             (amqp_codec:encode_bits([false, NoAck, false, false]))/binary,
             (amqp_codec:encode_table(#{}))/binary>>,
    C1 = send_method(C, Ch, 60, 20, Args),
    {Ch, 60, 21, Reply, C2} = recv_method(C1),
    {Tag2, _} = amqp_codec:get_shortstr(Reply),
    {Tag2, C2}.

consume_no_local(C, Ch, Queue, Tag, NoLocal, NoAck) ->
    Args = <<0:16, (amqp_codec:encode_shortstr(Queue))/binary,
             (amqp_codec:encode_shortstr(Tag))/binary,
             (amqp_codec:encode_bits([NoLocal, NoAck, false, false]))/binary,
             (amqp_codec:encode_table(#{}))/binary>>,
    C1 = send_method(C, Ch, 60, 20, Args),
    {Ch, 60, 21, Reply, C2} = recv_method(C1),
    {Tag2, _} = amqp_codec:get_shortstr(Reply),
    {Tag2, C2}.

consume_flags(C, Ch, Queue, Tag, NoAck, Exclusive) ->
    Args = <<0:16, (amqp_codec:encode_shortstr(Queue))/binary,
             (amqp_codec:encode_shortstr(Tag))/binary,
             (amqp_codec:encode_bits([false, NoAck, Exclusive, false]))/binary,
             (amqp_codec:encode_table(#{}))/binary>>,
    C1 = send_method(C, Ch, 60, 20, Args),
    case recv_method(C1) of
        {Ch, 60, 21, Reply, C2} ->
            {ConsumerTag, _} = amqp_codec:get_shortstr(Reply),
            {ConsumerTag, C2};
        {Ch, 20, 40, _, _} = Error -> Error
    end.

wait_queue_absent(C, Ch, Queue, Budget) ->
    case amqp_topo:queue_exists(Queue) of
        false -> C;
        true when Budget > 0 ->
            timer:sleep(10), wait_queue_absent(C, Ch, Queue, Budget - 1);
        true -> ct:fail({queue_not_auto_deleted, Queue})
    end.

qos(C, Ch, Prefetch) ->
    C1 = send_method(C, Ch, 60, 10, <<0:32, Prefetch:16, 0:8>>),
    {Ch, 60, 11, _, C2} = recv_method(C1),
    C2.

publish_mandatory(C, Ch, Exchange, RK, Body) ->
    Args = <<0:16, (amqp_codec:encode_shortstr(Exchange))/binary,
             (amqp_codec:encode_shortstr(RK))/binary,
             (amqp_codec:encode_bits([true, false]))/binary>>,
    C1 = send_method(C, Ch, 60, 40, Args),
    Header = amqp_codec:encode_content_header(byte_size(Body)),
    C2 = send_frame(C1, 2, Ch, Header),
    send_frame(C2, 3, Ch, Body).

publish_props(C, Ch, Exchange, RK, Body, Props) ->
    Args = <<0:16, (amqp_codec:encode_shortstr(Exchange))/binary,
             (amqp_codec:encode_shortstr(RK))/binary,
             (amqp_codec:encode_bits([false, false]))/binary>>,
    C1 = send_method(C, Ch, 60, 40, Args),
    Header = amqp_codec:encode_content_header(byte_size(Body), Props),
    C2 = send_frame(C1, 2, Ch, Header),
    send_frame(C2, 3, Ch, Body).

confirm_select(C, Ch) ->
    C1 = send_method(C, Ch, 85, 10, (amqp_codec:encode_bits([false]))),
    {Ch, 85, 11, _, C2} = recv_method(C1),
    C2.

tx_select(C, Ch) ->
    C1 = send_method(C, Ch, 90, 10, <<>>),
    {Ch, 90, 11, _, C2} = recv_method(C1),
    C2.

tx_commit(C, Ch) ->
    C1 = send_method(C, Ch, 90, 20, <<>>),
    {Ch, 90, 21, _, C2} = recv_method(C1),
    C2.

tx_rollback(C, Ch) ->
    C1 = send_method(C, Ch, 90, 30, <<>>),
    {Ch, 90, 31, _, C2} = recv_method(C1),
    C2.

recover(C, Ch) ->
    recover(C, Ch, true).

recover(C, Ch, Requeue) ->
    C1 = send_method(C, Ch, 60, 110, (amqp_codec:encode_bits([Requeue]))),
    {Ch, 60, 111, _, C2} = recv_method(C1),
    C2.

%% basic.get: answers {Ch, 60, 71, GetOkArgs, C} or {Ch, 60, 72, Empty, C}.
basic_get(C, Ch, Queue) ->
    Args = <<0:16, (amqp_codec:encode_shortstr(Queue))/binary,
             (amqp_codec:encode_bits([false]))/binary>>,
    C1 = send_method(C, Ch, 60, 70, Args),
    case recv_frame(C1) of
        {1, _Ch, Payload, C2} ->
            {Class, Method, Body} = amqp_codec:decode_method(Payload),
            {Ch, Class, Method, Body, C2};
        Other -> Other
    end.

publish(C, Ch, Exchange, RK, Body) ->
    Args = <<0:16, (amqp_codec:encode_shortstr(Exchange))/binary,
             (amqp_codec:encode_shortstr(RK))/binary,
             (amqp_codec:encode_bits([false, false]))/binary>>,
    C1 = send_method(C, Ch, 60, 40, Args),
    Header = amqp_codec:encode_content_header(byte_size(Body)),
    C2 = send_frame(C1, 2, Ch, Header),
    send_frame(C2, 3, Ch, Body).

ack(C, Ch, Tag) ->
    send_method(C, Ch, 60, 80, <<Tag:64, (amqp_codec:encode_bits([false]))/binary>>).

nack(C, Ch, Tag, Multiple, Requeue) ->
    send_method(C, Ch, 60, 120,
                <<Tag:64, (amqp_codec:encode_bits([Multiple, Requeue]))/binary>>).

cancel(C, Ch, ConsumerTag) ->
    C1 = send_method(C, Ch, 60, 30,
                     <<(amqp_codec:encode_shortstr(ConsumerTag))/binary,
                       (amqp_codec:encode_bits([false]))/binary>>),
    {Ch, 60, 31, Reply, C2} = recv_method(C1),
    {ConsumerTag, _} = amqp_codec:get_shortstr(Reply),
    C2.

recv_deliver(C) ->
    {Ch, 60, 60, Args, C1} = recv_method(C),
    {CTag, R1} = amqp_codec:get_shortstr(Args),
    <<DTag:64, Redelivered:8, R2/binary>> = R1,
    {Exchange, R3} = amqp_codec:get_shortstr(R2),
    {RK, _} = amqp_codec:get_shortstr(R3),
    {2, Ch, Header, C2} = recv_frame(C1),
    {60, _Weight, BodySize, _Props} = amqp_codec:decode_content_header(Header),
    {Body, C3} = recv_body(C2, Ch, BodySize),
    {#{consumer_tag => CTag, delivery_tag => DTag, channel => Ch,
       redelivered => Redelivered =/= 0,
       exchange => Exchange, routing_key => RK, body => Body}, C3}.

recv_deliver_props(C) ->
    {Ch, 60, 60, Args, C1} = recv_method(C),
    {_CTag, R1} = amqp_codec:get_shortstr(Args),
    <<_DTag:64, _Red:8, R2/binary>> = R1,
    {Exchange, R3} = amqp_codec:get_shortstr(R2),
    {RK, _} = amqp_codec:get_shortstr(R3),
    {2, Ch, Header, C2} = recv_frame(C1),
    {60, _W, BodySize, PropsBin} = amqp_codec:decode_content_header(Header),
    {Props, _} = amqp_codec:decode_properties(PropsBin),
    {Body, C3} = recv_body(C2, Ch, BodySize),
    {#{exchange => Exchange, routing_key => RK, body => Body,
       props => Props}, C3}.

recv_body(C, _Ch, 0) ->
    {<<>>, C};
recv_body(C, Ch, Size) ->
    recv_body(C, Ch, Size, <<>>).

recv_body(C, _Ch, Size, Acc) when byte_size(Acc) >= Size ->
    {Acc, C};
recv_body(C, Ch, Size, Acc) ->
    {3, Ch, Payload, C1} = recv_frame(C),
    recv_body(C1, Ch, Size, <<Acc/binary, Payload/binary>>).

send_method(C, Ch, Class, Method, Args) ->
    send_frame(C, 1, Ch, amqp_codec:encode_method(Class, Method, Args)).

send_frame(#c{s = S} = C, Type, Channel, Payload) ->
    ok = gen_tcp:send(S, amqp_codec:encode_frame(Type, Channel, Payload)),
    C.

recv_method(C) ->
    {1, Ch, Payload, C1} = recv_frame(C),
    {Class, Method, Args} = amqp_codec:decode_method(Payload),
    {Ch, Class, Method, Args, C1}.

recv_frame(C) ->
    recv_frame(C, 5000).

recv_frame(C, Timeout) ->
    case recv_exact(C, 7, Timeout) of
        timeout ->
            timeout;
        {<<Type:8, Channel:16, Size:32>>, C1} ->
            {Payload, C2} = recv_exact(C1, Size, Timeout),
            {<<16#CE>>, C3} = recv_exact(C2, 1, Timeout),
            {Type, Channel, Payload, C3}
    end.

recv_exact(C, N, Timeout) ->
    #c{s = S, buf = Buf} = C,
    case byte_size(Buf) >= N of
        true ->
            <<Part:N/binary, Rest/binary>> = Buf,
            {Part, C#c{buf = Rest}};
        false ->
            case gen_tcp:recv(S, 0, Timeout) of
                {ok, Data} ->
                    recv_exact(C#c{buf = <<Buf/binary, Data/binary>>}, N, Timeout);
                {error, timeout} ->
                    timeout;
                {error, closed} ->
                    ct:fail(socket_closed);
                {error, Reason} ->
                    ct:fail({recv, Reason})
            end
    end.

close(#c{s = S}) ->
    _ = gen_tcp:close(S),
    ok.
