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
     partitioned_metadata_zero,
     lookup_returns_broker_url,
     producer_success,
     send_single_then_receipt,
     send_batch_appends_all,
     subscribe_flow_delivers_in_order,
     consume_then_ack,
     ack_response_echoes_request_id,
     unknown_ack_consumer_returns_error,
     redelivery_after_consumer_close,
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
    ok = application:set_env(broker_storage, wal, #{require_durable_fs => false}),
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

partitioned_metadata_zero(Config) ->
    C = connect(Config),
    connect_ok(C),
    send_simple(C, command(21, 21, [str(1, <<"persistent://t0/ns/t">>),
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
      authoritative := true} = recv(C),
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
    ?assertEqual(0, EntryId),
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
    #{type := error, request_id := 78, error := 13} = recv(C),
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

acl_denies_a_send_outside_the_rule(Config) ->
    ok = application:set_env(broker_security, acl,
                             [#{effect => allow,
                                principal => <<"alice">>,
                                action => publish,
                                %% The destination a Pulsar message is stored
                                %% and fetched under is `pulsar/<topic>' (see
                                %% `pulsar_conn:destination/1'); an ACL pattern
                                %% matches that same form exactly.
                                pattern => <<"pulsar/persistent://t0/ns/ok">>}]),
    C = authed_connect(Config),
    #{type := producer_success} =
        producer(C, <<"persistent://t0/ns/deny">>, 1, 1, <<"p-deny">>),
    %% `pulsar/persistent://t0/ns/deny' matches no allow rule -> deny. The
    %% refused send comes back as the error frame `send_one' already reads.
    #{type := error, error := 4} = send_one(C, 1, 7, <<"x">>),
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
    ?assertEqual(ok, pulsar_subscriptions:ack(
                       <<"t1">>, Topic, <<"same-sub">>, 10, cumulative, [1])),
    ?assertEqual(1, wait_unacked(<<"t2">>, Topic, <<"same-sub">>, 1)),
    %% Bob's seek replays only Bob's B=1 and leaves Alice's B=0 cursor alone.
    seek(B, 10, 0, 30),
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
    ?assertEqual(Before, sys:get_state(Registry)),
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
    {st, Subs} = sys:get_state(Registry),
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
    ConnPid ! {pulsar_deliver, 10, TopicA, <<"s">>, OldRegistration, 0, Msg},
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
    ok = pulsar_subscriptions:flow(<<"t1">>, Topic, <<"s">>, 10, 1),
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
    #{type := error, request_id := 73, error := 4} = recv(Reader),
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
    ok = pulsar_subscriptions:flow(<<"t1">>, Topic, <<"s">>, 10, 1),
    %% The preflight allows, the delivery recheck denies, and there is no other
    %% candidate: the record's scan/index advancement must be rolled back.
    ?assertEqual([{<<"t1">>, Topic, <<"s">>, 1, 0, 0, 0, 0}],
                 lists:sort(pulsar_subscriptions:stats())),
    true = ets:insert(Checks, {allowed, true}),
    ok = pulsar_subscriptions:flow(<<"t1">>, Topic, <<"s">>, 10, 0),
    receive
        {pulsar_deliver, 10, _, _, _, 0, #broker_message{payload = <<"pending">>}} -> ok
    after 1000 ->
        exit(delivery_not_recovered)
    end,
    ok = pulsar_subscriptions:close_consumer(<<"t1">>, Topic, <<"s">>, 10),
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
    ok = pulsar_subscriptions:flow(<<"t1">>, Topic, <<"s">>, 10, 1),
    ok = pulsar_subscriptions:flow(<<"t1">>, Topic, <<"s">>, 20, 1),
    receive
        {pulsar_deliver, 20, _, _, _, 0, #broker_message{payload = <<"first">>}} -> ok
    after 1000 ->
        exit(later_consumer_starved)
    end,
    ?assertEqual([{<<"t1">>, Topic, <<"s">>, 2, 1, 2, 1, 0}],
                 lists:sort(pulsar_subscriptions:stats())),
    %% Consumer 10 was denied, not consumed: its original permit is still
    %% available without another FLOW once its authorization is restored.
    true = ets:insert(Flags, {allow_10, true}),
    ok = seed_message(Destination, <<"t1">>, <<"second">>),
    ok = pulsar_subscriptions:flow(<<"t1">>, Topic, <<"s">>, 10, 0),
    receive
        {pulsar_deliver, 10, _, _, _, 1, #broker_message{payload = <<"second">>}} -> ok
    after 1000 ->
        exit(denied_consumer_permit_was_consumed)
    end,
    ?assertEqual([{<<"t1">>, Topic, <<"s">>, 2, 2, 3, 2, 0}],
                 lists:sort(pulsar_subscriptions:stats())),
    ok = pulsar_subscriptions:close_consumer(<<"t1">>, Topic, <<"s">>, 10),
    ok = pulsar_subscriptions:close_consumer(<<"t1">>, Topic, <<"s">>, 20),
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
    ok = pulsar_subscriptions:flow(<<"t1">>, Topic, <<"s">>, 20, 1),
    receive
        {pulsar_deliver, 20, _, _, _, 0, #broker_message{payload = <<"redeliver">>}} -> ok
    after 1000 ->
        exit(initial_delivery_failed)
    end,
    {ok, _} = pulsar_subscriptions:subscribe(<<"t1">>, Topic, <<"s">>, shared,
                                        10, self(), true, earliest, Denied),
    {ok, _} = pulsar_subscriptions:subscribe(<<"t1">>, Topic, <<"s">>, shared,
                                        30, self(), true, earliest, Allowed),
    ok = pulsar_subscriptions:flow(<<"t1">>, Topic, <<"s">>, 10, 1),
    ok = pulsar_subscriptions:flow(<<"t1">>, Topic, <<"s">>, 30, 1),
    ok = pulsar_subscriptions:close_consumer(<<"t1">>, Topic, <<"s">>, 20),
    %% The denied lowest id must not pin the pending redelivery ahead of 30.
    ok = pulsar_subscriptions:flow(<<"t1">>, Topic, <<"s">>, 10, 0),
    receive
        {pulsar_deliver, 30, _, _, _, 0, #broker_message{payload = <<"redeliver">>}} -> ok
    after 1000 ->
        exit(later_redelivery_starved)
    end,
    ?assertEqual([{<<"t1">>, Topic, <<"s">>, 2, 1, 2, 1, 0}],
                 lists:sort(pulsar_subscriptions:stats())),
    %% Redelivery authorization denial also leaves consumer 10's permit intact.
    true = ets:insert(Flags, {allow_10, true}),
    ok = seed_message(Destination, <<"t1">>, <<"after-redelivery">>),
    ok = pulsar_subscriptions:flow(<<"t1">>, Topic, <<"s">>, 10, 0),
    receive
        {pulsar_deliver, 10, _, _, _, 1, #broker_message{payload = <<"after-redelivery">>}} -> ok
    after 1000 ->
        exit(redelivery_denial_consumed_permit)
    end,
    ok = pulsar_subscriptions:close_consumer(<<"t1">>, Topic, <<"s">>, 10),
    ok = pulsar_subscriptions:close_consumer(<<"t1">>, Topic, <<"s">>, 30),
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

wait_unacked(_Tenant, _Topic, _Sub, _Expected, 0) ->
    {still_unacked, pulsar_subscriptions:stats()};
wait_unacked(Tenant, Topic, Sub, Expected, N) ->
    case [Unacked || {T, Tp, S, _C, _Next, _Scan, Unacked, _R} <-
                         pulsar_subscriptions:stats(),
                     T =:= Tenant, Tp =:= Topic, S =:= Sub] of
        [Expected] -> Expected;
        _ -> timer:sleep(20), wait_unacked(Tenant, Topic, Sub, Expected, N - 1)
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

flow(C, ConsumerId, Permits) ->
    send_simple(C, command(11, 11, [varint(1, ConsumerId), varint(2, Permits)])),
    ok.

send_one(C, ProducerId, Seq, Payload) ->
    Meta = pulsar_codec:encode_message_metadata(
             #{producer_name => <<"p">>, sequence_id => Seq,
               publish_time => 1700000000000 + Seq,
               uncompressed_size => byte_size(Payload)}),
    Frame = pulsar_codec:encode_payload_frame(
              base_command(6, 6, [varint(1, ProducerId), varint(2, Seq),
                                  varint(3, 1)]),
              Meta, Payload),
    ok = gen_tcp:send(C#c.s, Frame),
    recv(C).

send_batch(C, ProducerId, Seq, Count, Records) ->
    Payload = iolist_to_binary(Records),
    Meta = pulsar_codec:encode_message_metadata(
             #{producer_name => <<"p">>, sequence_id => Seq,
               publish_time => 1700000000000,
               num_messages_in_batch => Count,
               uncompressed_size => byte_size(Payload)}),
    Frame = pulsar_codec:encode_payload_frame(
              base_command(6, 6, [varint(1, ProducerId), varint(2, Seq),
                                  varint(3, Count)]),
              Meta, Payload),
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
    {ok, Page, _Next} = broker_queue:read_from(?PARTITION, 0, 256),
    [M || {_Off, #broker_message{destination = D} = M} <- Page, D =:= Destination].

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
    Meta = iolist_to_binary([key(3, 0), uvarint(byte_size(Payload)),
                             key(8, 0), uvarint(Seq)]),
    <<(byte_size(Meta)):32/signed, Meta/binary, Payload/binary>>.
