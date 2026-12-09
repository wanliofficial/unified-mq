%% @doc S5 WebSocket adapter: RFC 6455 handshake + the broker's own JSON/binary
%% message API, over real sockets.
%%
%% The suite's client is intentionally byte-level (it speaks the documented
%% framing directly). The Gate S5 evidence for third-party transport comes from
%% `test/protocol-compatibility/ws/` (Python `websocket-client'); this suite
%% pins the application protocol and the refusal paths.
-module(ws_conn_SUITE).

-compile([export_all, nowarn_export_all]).

-include_lib("common_test/include/ct.hrl").
-include_lib("stdlib/include/assert.hrl").
-include_lib("broker_core/include/broker_message.hrl").

-define(N, 2).
-define(REF, {ws, 0}).
-define(POLL_MS, 25).
-define(POLL_BUDGET_MS, 5000).
-define(VALID_PARENT,
        <<"00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01">>).
-define(UPPER_PARENT,
        <<"00-4BF92F3577B34DA6A3CE929D0E0E4736-00F067AA0BA902B7-01">>).

all() ->
    [plain_http_is_rejected,
     connect_returns_connack,
     publish_qos1_roundtrip_and_ack,
     qos0_delivery_needs_no_ack,
     binary_frame_publish_and_delivery,
     cloudevent_headers_roundtrip,
     policy_rejection_is_reported_and_quarantined,
     unsubscribe_stops_delivery,
     offline_catch_up_after_clean_false,
     clean_start_discards_the_session,
     invalid_filter_is_refused,
     shared_subscription_is_refused,
     ping_pong,
     oversized_publish_is_refused,
     malformed_json_gets_an_error,
     acknowledgement_of_unknown_delivery_is_an_error,
     a_valid_credential_is_accepted,
     a_wrong_credential_is_refused,
     a_client_supplied_tenant_is_ignored,
     tenant_isolation_scopes_subscriptions,
     require_auth_refuses_an_anonymous_connect,
     trace_context_roundtrips_through_a_delivery,
     trace_context_is_stripped_when_propagation_is_off,
     a_malformed_traceparent_is_not_propagated,
     wss_is_served_when_tls_is_enabled,
     connections_current_tracks_the_connection_lifecycle,
     %% S12-B (ADR-032 D7): the node-level admission gate.
     over_capacity_is_refused_before_the_upgrade,
     a_released_slot_is_usable_again,
     %% ACL (broker_security:authorize/2): WS authenticates but, until now, never
     %% enforced the ACL -- the one client-facing front end that carried a
     %% principal without gating publish/subscribe on it.
     acl_denies_a_publish_outside_the_rule,
     acl_denies_a_subscribe_outside_the_rule,
     acl_anonymous_is_not_gated_under_a_rule_list,
     a_revoked_principal_live_ws_session_is_evicted,
     a_revoked_principal_anonymous_ws_session_survives].

%% S12-B (ADR-032 D7): before this, only the MQTT front ends wrote
%% `connections_current', so the gauge did not describe the node. This is the
%% negative control ADR-032 asks for -- the count must go up for a live
%% connection and back down when it closes, not merely "not crash".
%%
%% Measured as a delta against a baseline rather than against zero: other suites
%% on the shared CT node may hold connections of their own, and asserting an
%% absolute number would make this case order-dependent.
connections_current_tracks_the_connection_lifecycle(Config) ->
    Base = current(),
    S = open(Config),
    connack(S, <<"counted1">>),
    ?assertEqual(Base + 1, current()),
    close(S),
    wait_until(fun() -> current() =:= Base end),
    ok.

%%%_* Fixtures --------------------------------------------------------------

init_per_suite(Config) ->
    _ = application:load(broker_storage),
    _ = application:load(broker_router),
    _ = application:load(broker_queue),
    _ = application:load(broker_subscription),
    _ = application:load(broker_event),
    _ = application:load(broker_security),
    _ = application:load(broker_proto_ws),
    Config.

end_per_suite(_Config) ->
    stop_all(),
    ok.

init_per_testcase(Case, Config0) ->
    stop_all(),
    %% Snapshot the ORIGINAL tls env and thread it through Config so
    %% `end_per_testcase' restores exactly that: reading it at teardown would
    %% capture what the wss case left behind and leak TLS into every suite that
    %% runs after this one in the shared CT node.
    SavedTls = saved_tls(),
    restore_tls(SavedTls),
    {Cert, Key} = self_signed(),
    Config = [{certfile, Cert}, {keyfile, Key}, {saved_tls, SavedTls} | Config0],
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
    ok = application:set_env(broker_event, policy, pass_through),
    %% Per-destination policy rules and quarantine are both opt-in; a case (or
    %% an earlier suite in the shared CT node) that configures them must not
    %% leak into the cases that follow (the J10 cross-case env rule).
    ok = application:set_env(broker_event, policies, []),
    ok = application:set_env(broker_event, quarantine, []),
    %% README §10.2: trace propagation is opt-in; keep every other case on
    %% the default (off) even if a previous case enabled it.
    ok = application:set_env(broker_event, trace_context, off),
    %% S7: the connect frame's credential resolves against the shared
    %% broker_security identity table, so the suite needs a user to
    %% authenticate as.
    ok = application:set_env(broker_security, users,
                             [{<<"alice">>, #{password => <<"pw">>, tenant_id => <<"t1">>}},
                              {<<"bob">>, #{password => <<"pw">>, tenant_id => <<"t2">>}}]),
    ok = application:set_env(broker_security, acl, allow),
    %% S12-B: the admission gate's budget, back to "off" for every case.
    ok = application:set_env(broker_security, limits,
                             #{max_connections => infinity}),
    ok = application:set_env(broker_security, require_auth, []),
    ok = application:set_env(broker_proto_ws, listeners,
                             [#{port => 0, num_acceptors => 4, max_connections => 128}]),
    ok = application:set_env(broker_proto_ws, max_publish_bytes, 1024),
    %% TLS has to be on *before* the listener boots: `broker_security_tls:
    %% transport/0' is read once, by the supervisor's child spec.
    ok = case Case of
             wss_is_served_when_tls_is_enabled -> enable_tls(Config);
             _ -> ok
         end,
    {ok, _} = application:ensure_all_started(broker_storage),
    ok = create_partitions(),
    {ok, _} = application:ensure_all_started(broker_proto_ws),
    [{data_dir, DataDir}, {port, listener_port()} | Config].

end_per_testcase(_Case, Config) ->
    stop_all(),
    %% S12-B: the admission budget is node state, not case state. A case that
    %% pushed it down to one must hand it back, or every later suite in this
    %% shared CT node inherits "capacity 1" and its second connection is refused.
    ok = application:set_env(broker_security, limits,
                             #{max_connections => infinity}),
    %% J10: `acl' is node state too. The ACL cases below set a rule list; a
    %% suite that runs later in the same shared node (broker_security_SUITE's
    %% `authorize_stub_always_allows') relies on the permissive default, so the
    %% rule list must not leak out of this suite.
    ok = application:set_env(broker_security, acl, allow),
    restore_tls(?config(saved_tls, Config)),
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
    _ = application:stop(broker_proto_ws),
    _ = application:stop(broker_retain),
    _ = application:stop(broker_event),
    _ = application:stop(broker_security),
    _ = application:stop(broker_subscription),
    _ = application:stop(broker_queue),
    _ = application:stop(broker_router),
    _ = application:stop(broker_storage),
    ok.

%%%_* Cases -----------------------------------------------------------------

plain_http_is_rejected(Config) ->
    Port = ?config(port, Config),
    {ok, S} = gen_tcp:connect({127, 0, 0, 1}, Port, [binary, {active, false}]),
    ok = gen_tcp:send(S, <<"GET / HTTP/1.1\r\nHost: x\r\n\r\n">>),
    {ok, Response} = gen_tcp:recv(S, 0, 5000),
    <<"HTTP/1.1 400", _/binary>> = Response,
    gen_tcp:close(S),
    ok.

connect_returns_connack(Config) ->
    S = open(Config),
    #{<<"op">> := <<"connack">>, <<"session_present">> := false} =
        request(S, #{<<"op">> => <<"connect">>, <<"client_id">> => <<"c1">>}),
    close(S),
    ok.

publish_qos1_roundtrip_and_ack(Config) ->
    Sub = open(Config),
    Publisher = open(Config),
    connack(Sub, <<"sub1">>),
    connack(Publisher, <<"pub1">>),
    suback(Sub, <<"sport/#">>, 1),
    publish(Publisher, <<"sport/a">>, 1, <<"hello">>),
    Frame = recv_message(Sub),
    #{<<"op">> := <<"message">>, <<"destination">> := <<"sport/a">>,
      <<"payload_b64">> := B64, <<"delivery_id">> := Id, <<"qos">> := 1}
        = message_header(Frame),
    <<"hello">> = base64:decode(B64),
    ok = send_json(Sub, #{<<"op">> => <<"ack">>, <<"delivery_id">> => Id}),
    #{<<"op">> := <<"ackack">>} = recv_json(Sub),
    close(Sub),
    close(Publisher),
    ok.

qos0_delivery_needs_no_ack(Config) ->
    Sub = open(Config),
    Publisher = open(Config),
    connack(Sub, <<"sub0">>),
    connack(Publisher, <<"pub0">>),
    suback(Sub, <<"t/0">>, 0),
    publish(Publisher, <<"t/0">>, 0, <<"zero">>),
    Frame = message_header(recv_message(Sub)),
    #{<<"qos">> := 0, <<"delivery_id">> := null} = Frame,
    close(Sub),
    close(Publisher),
    ok.

binary_frame_publish_and_delivery(Config) ->
    Sub = open(Config),
    Publisher = open(Config),
    connack(Sub, <<"subb">>),
    connack(Publisher, <<"pubb">>),
    suback(Sub, <<"bin/#">>, 1),
    Header = #{<<"op">> => 1, <<"id">> => 7, <<"destination">> => <<"bin/a">>,
               <<"qos">> => 1},
    HeaderBin = iolist_to_binary(json:encode(Header)),
    Body = <<0, 1, 2, 255>>,
    HLen = byte_size(HeaderBin),
    ok = send_frame(Publisher, 2,
                    <<1:8, HLen:32, HeaderBin/binary, Body/binary>>),
    #{<<"op">> := <<"puback">>, <<"id">> := 7} = recv_json(Publisher),
    Frame = recv_frame(Sub),
    #{opcode := 2, payload := <<3:8, SHLen:32, H:SHLen/binary, SBody/binary>>} = Frame,
    #{<<"op">> := <<"message">>, <<"destination">> := <<"bin/a">>,
      <<"delivery_id">> := Id} = json:decode(H),
    <<0, 1, 2, 255>> = SBody,
    ok = send_binary(Sub, 2, #{<<"op">> => 2, <<"delivery_id">> => Id}, <<>>),
    #{<<"op">> := <<"ackack">>} = recv_json(Sub),
    close(Sub),
    close(Publisher),
    ok.

cloudevent_headers_roundtrip(Config) ->
    Sub = open(Config),
    Publisher = open(Config),
    connack(Sub, <<"subce">>),
    connack(Publisher, <<"pubce">>),
    suback(Sub, <<"ce/#">>, 1),
    #{<<"op">> := <<"puback">>} =
        request(Publisher, #{<<"op">> => <<"publish">>, <<"id">> => 1,
                             <<"destination">> => <<"ce/a">>, <<"qos">> => 1,
                             <<"payload_b64">> => base64:encode(<<"binary-data">>),
                             <<"ce-specversion">> => <<"1.0">>,
                             <<"ce-id">> => <<"e1">>,
                             <<"ce-source">> => <<"/s5">>,
                             <<"ce-type">> => <<"demo">>,
                             <<"content-type">> => <<"text/plain">>}),
    #{<<"op">> := <<"message">>, <<"destination">> := <<"ce/a">>,
      <<"ce-id">> := <<"e1">>, <<"ce-specversion">> := <<"1.0">>,
      <<"content-type">> := <<"text/plain">>, <<"delivery_id">> := Id}
        = message_header(recv_message(Sub)),
    ok = send_json(Sub, #{<<"op">> => <<"ack">>, <<"delivery_id">> => Id}),
    #{<<"op">> := <<"ackack">>} = recv_json(Sub),
    close(Sub),
    close(Publisher),
    ok.

%% A rejection is reported to the publisher AND, because quarantine is wired
%% into the shared `broker_event:apply_policy/1' seam (not just MQTT), the
%% rejected message is copied to the configured isolation target. `required'
%% rejects a publish that carries none of the mandatory CloudEvents attributes.
%% The copy is stored, not live-dispatched (``quarantine/2'' appends only), so
%% this reads the queue rather than waiting on a subscriber.
policy_rejection_is_reported_and_quarantined(Config) ->
    ok = application:set_env(broker_event, policy, required),
    ok = application:set_env(
           broker_event, quarantine,
           [{<<"t0">>, <<"ce/#">>, <<"quarantine/ws">>}]),
    Pub = open(Config),
    connack(Pub, <<"qpub">>),
    #{<<"op">> := <<"error">>, <<"code">> := <<"cloudevent_rejected">>} =
        request(Pub, #{<<"op">> => <<"publish">>, <<"id">> => 9,
                       <<"destination">> => <<"ce/reject">>, <<"qos">> => 1,
                       <<"payload_b64">> => base64:encode(<<"evidence">>)}),
    Copies = [Copy || P <- broker_queue:partition_ids(),
                      {ok, Rows, _} <- [broker_queue:read_from(P, 0, 10)],
                      {_Offset, Copy} <- Rows],
    [#broker_message{destination = <<"quarantine/ws">>,
                     payload = <<"evidence">>}] = Copies,
    close(Pub),
    ok.

unsubscribe_stops_delivery(Config) ->
    Sub = open(Config),
    Publisher = open(Config),
    connack(Sub, <<"subu">>),
    connack(Publisher, <<"pubu">>),
    suback(Sub, <<"u/1">>, 1),
    ok = send_json(Sub, #{<<"op">> => <<"unsubscribe">>, <<"id">> => 2,
                          <<"destination">> => <<"u/1">>}),
    #{<<"op">> := <<"unsuback">>} = recv_json(Sub),
    publish(Publisher, <<"u/1">>, 1, <<"gone">>),
    %% `recv_frame' reads the socket directly; there is no `{ws_frame, _}'
    %% message to receive, so the old `receive' here could never fire and the
    %% test only checked that nothing crashed.
    {error, timeout} = gen_tcp:recv(Sub, 0, 300),
    close(Sub),
    close(Publisher),
    ok.

offline_catch_up_after_clean_false(Config) ->
    Sub = open(Config),
    connack(Sub, <<"off1">>, false),
    suback(Sub, <<"off/#">>, 1),
    close(Sub),
    wait_until(fun() -> broker_subscription:session(<<"off1">>) =/= {error, not_found} end),
    Publisher = open(Config),
    connack(Publisher, <<"puboff">>),
    publish(Publisher, <<"off/a">>, 1, <<"later">>),
    Sub2 = open(Config),
    #{<<"op">> := <<"connack">>, <<"session_present">> := true} =
        request(Sub2, #{<<"op">> => <<"connect">>, <<"client_id">> => <<"off1">>,
                        <<"clean_start">> => false}),
    Frame = recv_message(Sub2),
    #{<<"destination">> := <<"off/a">>, <<"delivery_id">> := Id} = message_header(Frame),
    ok = send_json(Sub2, #{<<"op">> => <<"ack">>, <<"delivery_id">> => Id}),
    #{<<"op">> := <<"ackack">>} = recv_json(Sub2),
    close(Sub2),
    close(Publisher),
    ok.

clean_start_discards_the_session(Config) ->
    Sub = open(Config),
    connack(Sub, <<"clean1">>, false),
    suback(Sub, <<"c/#">>, 1),
    close(Sub),
    wait_until(fun() -> broker_subscription:session(<<"clean1">>) =/= {error, not_found} end),
    Sub2 = open(Config),
    #{<<"op">> := <<"connack">>, <<"session_present">> := false} =
        request(Sub2, #{<<"op">> => <<"connect">>, <<"client_id">> => <<"clean1">>,
                        <<"clean_start">> => true}),
    close(Sub2),
    wait_until(fun() -> broker_subscription:session(<<"clean1">>) =:= {error, not_found} end),
    ok.

invalid_filter_is_refused(Config) ->
    S = open(Config),
    connack(S, <<"badf">>),
    #{<<"op">> := <<"suback">>, <<"granted">> := false} =
        request(S, #{<<"op">> => <<"subscribe">>, <<"id">> => 1,
                     <<"destination">> => <<"a/#/b">>, <<"qos">> => 1}),
    close(S),
    ok.

shared_subscription_is_refused(Config) ->
    S = open(Config),
    connack(S, <<"shared">>),
    #{<<"op">> := <<"suback">>, <<"granted">> := false,
      <<"reason">> := <<"shared subscriptions are not supported (S5 WebSocket v1)">>} =
        request(S, #{<<"op">> => <<"subscribe">>, <<"id">> => 1,
                     <<"destination">> => <<"s/#">>, <<"qos">> => 1,
                     <<"kind">> => <<"shared">>, <<"group">> => <<"g">>}),
    close(S),
    ok.

ping_pong(Config) ->
    S = open(Config),
    connack(S, <<"p1">>),
    #{<<"op">> := <<"pong">>} = request(S, #{<<"op">> => <<"ping">>}),
    close(S),
    ok.

oversized_publish_is_refused(Config) ->
    S = open(Config),
    connack(S, <<"big">>),
    #{<<"op">> := <<"error">>, <<"code">> := <<"payload_too_large">>} =
        request(S, #{<<"op">> => <<"publish">>, <<"id">> => 1,
                     <<"destination">> => <<"big/a">>,
                     <<"payload_b64">> => base64:encode(binary:copy(<<"x">>, 5000))}),
    close(S),
    ok.

malformed_json_gets_an_error(Config) ->
    S = open(Config),
    ok = send_frame(S, 1, <<"{not json">>),
    #{<<"op">> := <<"error">>, <<"code">> := <<"bad_json">>} = recv_json(S),
    close(S),
    ok.

acknowledgement_of_unknown_delivery_is_an_error(Config) ->
    S = open(Config),
    connack(S, <<"acku">>),
    #{<<"op">> := <<"error">>, <<"code">> := <<"unknown_delivery">>} =
        request(S, #{<<"op">> => <<"ack">>, <<"delivery_id">> => 999}),
    close(S),
    ok.

%%%_* S7: the shared identity table -----------------------------------------

a_valid_credential_is_accepted(Config) ->
    %% Requiring a credential makes this a real assertion: without the valid
    %% one the connection would be refused rather than falling through to the
    %% anonymous path.
    application:set_env(broker_security, require_auth, [<<"ws">>]),
    S = open(Config),
    #{<<"op">> := <<"connack">>} =
        request(S, #{<<"op">> => <<"connect">>, <<"client_id">> => <<"ca">>,
                     <<"username">> => <<"alice">>, <<"password">> => <<"pw">>}),
    close(S),
    ok.

a_wrong_credential_is_refused(Config) ->
    S = open(Config),
    #{<<"op">> := <<"error">>, <<"code">> := <<"unauthorized">>} =
        request(S, #{<<"op">> => <<"connect">>, <<"client_id">> => <<"cb">>,
                     <<"username">> => <<"alice">>, <<"password">> => <<"wrong">>}),
    close(S),
    ok.

a_client_supplied_tenant_is_ignored(Config) ->
    %% The tenant is the isolation boundary, so it comes from the user
    %% record.  A client that names a tenant in its connect frame gets the
    %% record's tenant, not its own.
    S = open(Config),
    #{<<"op">> := <<"connack">>} =
        request(S, #{<<"op">> => <<"connect">>, <<"client_id">> => <<"cc">>,
                     <<"username">> => <<"alice">>, <<"password">> => <<"pw">>,
                     <<"tenant">> => <<"t2">>}),
    close(S),
    %% alice's tenant is t1, so a message published as her lands in t1 -- not
    %% in the t2 the frame asked for.  Both subscribers are registered before
    %% the publish (a fresh subscription never replays history): alice's own
    %% proves the message exists, bob (t2) proves it did not land in t2.
    Sub = authed_open(Config, <<"ct-sub">>, <<"alice">>),
    suback(Sub, <<"t/#">>, 0),
    Bob = authed_open(Config, <<"ct-bob">>, <<"bob">>),
    suback(Bob, <<"t/#">>, 0),
    Pub = authed_open(Config, <<"ct-pub">>, <<"alice">>),
    publish(Pub, <<"t/x">>, 0, <<"hi">>),
    #{<<"op">> := <<"message">>, <<"destination">> := <<"t/x">>} =
        message_header(recv_message(Sub)),
    {error, timeout} = gen_tcp:recv(Bob, 0, 300),
    close(Bob),
    close(Sub),
    close(Pub),
    ok.

%% The data layer scopes routing by tenant (docs/security.md §3), so a
%% subscription must be registered under the connection's tenant.
%% `subscribe/3' registers `<<"*">>' ("visible to every tenant", the pre-S6
%% legacy form), which let bob (t2) receive a message alice (t1) published to
%% the same destination -- the read-side half of tenant isolation never ran
%% for WS.  Alice's own subscription on the same filter receives it, so "bob
%% got nothing" is isolation, not a broken route.
tenant_isolation_scopes_subscriptions(Config) ->
    Alice = authed_open(Config, <<"iso-alice">>, <<"alice">>),
    AliceSub = authed_open(Config, <<"iso-alice-sub">>, <<"alice">>),
    Bob = authed_open(Config, <<"iso-bob">>, <<"bob">>),
    suback(AliceSub, <<"iso/#">>, 0),
    suback(Bob, <<"iso/#">>, 0),
    publish(Alice, <<"iso/x">>, 0, <<"t1-only">>),
    #{<<"op">> := <<"message">>, <<"destination">> := <<"iso/x">>} =
        message_header(recv_message(AliceSub)),
    %% `recv_frame' reads the socket directly (no `{ws_frame, _}' message), so
    %% the absence of a delivery is "this socket has nothing to read".
    {error, timeout} = gen_tcp:recv(Bob, 0, 300),
    close(Bob),
    close(AliceSub),
    close(Alice),
    ok.

%% Connect over a real socket with a credential from the shared identity
%% table; the tenant is then whatever that user record says.
authed_open(Config, ClientId, User) ->
    S = open(Config),
    #{<<"op">> := <<"connack">>} =
        request(S, #{<<"op">> => <<"connect">>, <<"client_id">> => ClientId,
                     <<"username">> => User, <<"password">> => <<"pw">>}),
    S.

require_auth_refuses_an_anonymous_connect(Config) ->
    application:set_env(broker_security, require_auth, [<<"ws">>]),
    S = open(Config),
    #{<<"op">> := <<"error">>, <<"code">> := <<"unauthorized">>} =
        request(S, #{<<"op">> => <<"connect">>, <<"client_id">> => <<"cd">>}),
    close(S),
    ok.

%%%_* README §10.2: trace context over a real socket -----------------------

trace_context_roundtrips_through_a_delivery(Config) ->
    application:set_env(broker_event, trace_context, on),
    try
        Header = publish_with_trace(Config, ?UPPER_PARENT, <<"vendor=v">>),
        %% The inbound upper-case parent is normalised to lower case, and both
        %% keys survive the WAL hop and are echoed on delivery.
        ?assertEqual(?VALID_PARENT, maps:get(<<"traceparent">>, Header)),
        ?assertEqual(<<"vendor=v">>, maps:get(<<"tracestate">>, Header))
    after
        application:set_env(broker_event, trace_context, off)
    end,
    ok.

trace_context_is_stripped_when_propagation_is_off(Config) ->
    %% opt-in: with the default `off' a client-supplied traceparent is not
    %% admitted into the message at all, so it cannot leak to a consumer.
    Header = publish_with_trace(Config, ?VALID_PARENT, <<"vendor=v">>),
    ?assertEqual(false, maps:is_key(<<"traceparent">>, Header)),
    ?assertEqual(false, maps:is_key(<<"tracestate">>, Header)),
    ok.

a_malformed_traceparent_is_not_propagated(Config) ->
    application:set_env(broker_event, trace_context, on),
    try
        Header = publish_with_trace(Config, <<"not-a-parent">>, <<"vendor=v">>),
        ?assertEqual(false, maps:is_key(<<"traceparent">>, Header)),
        %% W3C: with no valid parent the tracestate is ignored too.
        ?assertEqual(false, maps:is_key(<<"tracestate">>, Header))
    after
        application:set_env(broker_event, trace_context, off)
    end,
    ok.

publish_with_trace(Config, Parent, State) ->
    Sub = open(Config),
    Publisher = open(Config),
    connack(Sub, <<"subtr">>),
    connack(Publisher, <<"pubtr">>),
    suback(Sub, <<"tr/#">>, 1),
    Frame = #{<<"op">> => <<"publish">>, <<"id">> => 1,
              <<"destination">> => <<"tr/a">>, <<"qos">> => 1,
              <<"payload_b64">> => base64:encode(<<"body">>),
              <<"traceparent">> => Parent, <<"tracestate">> => State},
    #{<<"op">> := <<"puback">>} = request(Publisher, Frame),
    Header = message_header(recv_message(Sub)),
    #{<<"delivery_id">> := Id} = Header,
    ok = send_json(Sub, #{<<"op">> => <<"ack">>, <<"delivery_id">> => Id}),
    #{<<"op">> := <<"ackack">>} = recv_json(Sub),
    close(Sub),
    close(Publisher),
    Header.

%% Regression for a real defect: the listener spec has always honoured
%% `broker_security_tls', so a TLS-enabled node produced a `ranch_ssl' listener,
%% but `ws_conn' never called `RanchTransport:handshake/2'. The socket was never
%% handshaked, `ssl:setopts/2' failed with `notsup_on_transport_accept_socket',
%% and every wss client saw a connection that closed immediately. Nothing caught
%% it because no case ever connected over TLS.
wss_is_served_when_tls_is_enabled(Config) ->
    S = tls_open(Config),
    #{<<"op">> := <<"connack">>, <<"session_present">> := false} =
        tls_request(S, #{<<"op">> => <<"connect">>, <<"client_id">> => <<"wss1">>}),
    ok = ssl:close(S),
    ok.

%%%_* S12-B: the node-level admission gate (ADR-032 D7) -----------------------
%%
%% The gate runs inside `handshake/2', before the 101. That ordering is the point:
%% a WebSocket client correlates the upgrade with its socket, so refusing after a
%% 101 would look like a protocol failure inside MQTT rather than "this node is
%% full". 503 with `Retry-After` is the answer an HTTP client already knows how to
%% act on.

over_capacity_is_refused_before_the_upgrade(Config) ->
    ok = application:set_env(broker_security, limits, #{max_connections => 1}),
    Holder = open(Config),
    %% A raw upgrade attempt: the refusal has to arrive instead of a 101.
    Port = ?config(port, Config),
    {ok, S} = gen_tcp:connect({127, 0, 0, 1}, Port,
                              [binary, {active, false}, {nodelay, true}]),
    Key = base64:encode(crypto:strong_rand_bytes(16)),
    ok = gen_tcp:send(S, [<<"GET /ws HTTP/1.1\r\nHost: localhost\r\n"
                           "Upgrade: websocket\r\nConnection: Upgrade\r\n"
                           "Sec-WebSocket-Key: ">>, Key, <<"\r\n"
                           "Sec-WebSocket-Version: 13\r\n\r\n">>]),
    {ok, Response} = recv_until(S, <<"\r\n\r\n">>, <<>>),
    <<"HTTP/1.1 503", _/binary>> = Response,
    %% Header names are case-insensitive on the wire; the front end writes the
    %% conventional capitalisation, so compare on a lowered copy.
    ?assertNotEqual(nomatch,
                    binary:match(string:lowercase(Response), <<"retry-after: 5">>)),
    gen_tcp:close(S),
    %% The holder is still a working MQTT session, not merely an open socket.
    #{<<"op">> := <<"connack">>} =
        request(Holder, #{<<"op">> => <<"connect">>, <<"client_id">> => <<"g1">>}),
    close(Holder),
    ok.

a_released_slot_is_usable_again(Config) ->
    ok = application:set_env(broker_security, limits, #{max_connections => 1}),
    Holder = open(Config),
    Port = ?config(port, Config),
    {ok, S} = gen_tcp:connect({127, 0, 0, 1}, Port,
                              [binary, {active, false}, {nodelay, true}]),
    Key = base64:encode(crypto:strong_rand_bytes(16)),
    ok = gen_tcp:send(S, [<<"GET /ws HTTP/1.1\r\nHost: localhost\r\n"
                           "Upgrade: websocket\r\nConnection: Upgrade\r\n"
                           "Sec-WebSocket-Key: ">>, Key, <<"\r\n"
                           "Sec-WebSocket-Version: 13\r\n\r\n">>]),
    {ok, <<"HTTP/1.1 503", _/binary>>} = recv_until(S, <<"\r\n\r\n">>, <<>>),
    gen_tcp:close(S),
    close(Holder),
    ok = wait_admission(0),
    Again = open(Config),
    #{<<"op">> := <<"connack">>} =
        request(Again, #{<<"op">> => <<"connect">>, <<"client_id">> => <<"g2">>}),
    close(Again),
    ok.

%%%_* ACL (broker_security:authorize/2) ----------------------------------------
%%
%% WS authenticates a principal (from the shared identity table) but, unlike
%% MQTT/MQTT-SN/CoAP/WebRTC/NATS/Kafka/Pulsar/AMQP, never ran the ACL: an
%% authenticated client could publish or subscribe to any destination with no
%% rule check at all. These cases pin the gate on both paths. The destinations
%% are raw (the client-addressed string, no per-protocol prefix) because WS is
%% the project-defined protocol, so an ACL rule is written against exactly what
%% the client sees.

acl_denies_a_publish_outside_the_rule(Config) ->
    %% A rule list with one allow rule for each direction: alice (t1) may
    %% publish and subscribe only under `t1/pub/'. A publish elsewhere is
    %% refused with the protocol's `forbidden' error frame and is never stored
    %% (the subscriber receives nothing), while a publish inside the rule is
    %% accepted and delivered -- so "denied" is the ACL, not a broken route.
    application:set_env(broker_security, acl,
                         [rule(allow, <<"alice">>, publish, <<"t1/pub/#">>),
                          rule(allow, <<"alice">>, subscribe, <<"t1/pub/#">>)]),
    Pub = authed_open(Config, <<"acl-pub">>, <<"alice">>),
    Sub = authed_open(Config, <<"acl-pub-sub">>, <<"alice">>),
    suback(Sub, <<"t1/pub/#">>, 0),
    %% Outside the rule: refused, and nothing is stored or routed.
    #{<<"op">> := <<"error">>, <<"code">> := <<"forbidden">>} =
        request(Pub, #{<<"op">> => <<"publish">>, <<"id">> => 1,
                       <<"destination">> => <<"t1/other">>, <<"qos">> => 0,
                       <<"payload_b64">> => base64:encode(<<"no">>)}),
    {error, timeout} = gen_tcp:recv(Sub, 0, 300),
    %% Inside the rule: accepted, and the same-tenant subscriber receives it.
    publish(Pub, <<"t1/pub/x">>, 0, <<"yes">>),
    #{<<"op">> := <<"message">>, <<"destination">> := <<"t1/pub/x">>} =
        message_header(recv_message(Sub)),
    close(Sub),
    close(Pub),
    ok.

acl_denies_a_subscribe_outside_the_rule(Config) ->
    %% The read side of the same gate: a refused subscribe never reaches
    %% `broker_subscription', so the client gets a `suback' with
    %% `granted => false' + reason `forbidden' and no usable SubRef -- the same
    %% refusal shape the shared/invalid-filter cases use. A publish allow rule is
    %% included so the in-rule positive control can actually deliver.
    application:set_env(broker_security, acl,
                         [rule(allow, <<"alice">>, publish, <<"t1/pub/#">>),
                          rule(allow, <<"alice">>, subscribe, <<"t1/pub/#">>)]),
    Sub = authed_open(Config, <<"acl-sub">>, <<"alice">>),
    #{<<"op">> := <<"suback">>, <<"destination">> := <<"t1/other">>,
      <<"granted">> := false, <<"reason">> := <<"forbidden">>} =
        request(Sub, #{<<"op">> => <<"subscribe">>, <<"id">> => 1,
                       <<"destination">> => <<"t1/other">>, <<"qos">> => 0}),
    %% Inside the rule: granted, and a same-tenant publish is delivered.
    suback(Sub, <<"t1/pub/x">>, 0),
    Pub = authed_open(Config, <<"acl-sub-pub">>, <<"alice">>),
    publish(Pub, <<"t1/pub/x">>, 0, <<"yes">>),
    #{<<"op">> := <<"message">>, <<"destination">> := <<"t1/pub/x">>} =
        message_header(recv_message(Sub)),
    close(Pub),
    close(Sub),
    ok.

acl_anonymous_is_not_gated_under_a_rule_list(Config) ->
    %% An anonymous connection (no principal) stays out of the ACL under the
    %% `allow' posture and a rule list alike, exactly as NATS/MQTT/CoAP: a rule
    %% list refuses only a *named* principal it does not name, and an
    %% unauthenticated client is allowed. The one lever that also refuses the
    %% anonymous door is the explicit `deny' posture. This pins that boundary so
    %% a future "deny anonymous" change is a deliberate one.
    application:set_env(broker_security, acl,
                         [rule(allow, <<"alice">>, publish, <<"t1/#">>)]),
    Anon = open(Config),
    connack(Anon, <<"acl-anon">>),
    %% The default tenant is t0; the rule does not name the anonymous client, yet
    %% the publish is still allowed because the rule list never applies to it.
    publish(Anon, <<"t0/anything">>, 0, <<"anon-ok">>),
    close(Anon),
    ok.

%% MQ-17 #10: a revocation must act on the sessions that are live *now*, not
%% only refuse the next CONNECT. WS registers each authenticated session under
%% its principal and evicts it on revoke -- a 1000 close frame, then stop.
a_revoked_principal_live_ws_session_is_evicted(Config) ->
    S = authed_open(Config, <<"evict-ws">>, <<"alice">>),
    ok = broker_security:revoke(<<"alice">>, undefined),
    %% The server sends a WebSocket close frame before it stops.
    #{opcode := 8} = recv_frame(S),
    close(S),
    ok = broker_security:clear_revocation(<<"alice">>).

%% The negative control: an anonymous session carries no principal, is never
%% indexed, and therefore must survive a revocation of some other identity.
a_revoked_principal_anonymous_ws_session_survives(Config) ->
    S = open(Config),
    connack(S, <<"anon-evict">>),
    ok = broker_security:revoke(<<"alice">>, undefined),
    {error, timeout} = gen_tcp:recv(S, 0, 300),
    close(S),
    ok = broker_security:clear_revocation(<<"alice">>).

rule(Effect, Principal, Action, Pattern) ->
    #{effect => Effect, principal => Principal,
      action => Action, pattern => Pattern}.

wait_admission(Expected) ->
    wait_admission(Expected, 200).

wait_admission(_Expected, 0) ->
    exit({admission_did_not_settle, broker_admission:snapshot()});
wait_admission(Expected, Budget) ->
    case maps:get(in_use, broker_admission:snapshot()) of
        Expected -> ok;
        _ -> timer:sleep(20), wait_admission(Expected, Budget - 1)
    end.

%%%_* Wire client -----------------------------------------------------------

open(Config) ->
    Port = ?config(port, Config),
    {ok, S} = gen_tcp:connect({127, 0, 0, 1}, Port,
                              [binary, {active, false}, {nodelay, true}]),
    Key = base64:encode(crypto:strong_rand_bytes(16)),
    Request = [<<"GET /ws HTTP/1.1\r\nHost: localhost\r\n"
                 "Upgrade: websocket\r\nConnection: Upgrade\r\n"
                 "Sec-WebSocket-Key: ">>, Key, <<"\r\n"
                 "Sec-WebSocket-Version: 13\r\n\r\n">>],
    ok = gen_tcp:send(S, Request),
    {ok, Response} = recv_until(S, <<"\r\n\r\n">>, <<>>),
    <<"HTTP/1.1 101", _/binary>> = Response,
    S.

recv_until(S, Needle, Acc) ->
    case binary:match(Acc, Needle) of
        nomatch ->
            case gen_tcp:recv(S, 0, 5000) of
                {ok, Data} -> recv_until(S, Needle, <<Acc/binary, Data/binary>>);
                Other -> Other
            end;
        _ ->
            {ok, Acc}
    end.

connack(S, ClientId) ->
    connack(S, ClientId, true).

connack(S, ClientId, Clean) ->
    #{<<"op">> := <<"connack">>} =
        request(S, #{<<"op">> => <<"connect">>, <<"client_id">> => ClientId,
                     <<"clean_start">> => Clean}),
    S.

suback(S, Filter, QoS) ->
    #{<<"op">> := <<"suback">>, <<"destination">> := Filter, <<"qos">> := QoS} =
        request(S, #{<<"op">> => <<"subscribe">>, <<"id">> => 1,
                     <<"destination">> => Filter, <<"qos">> => QoS}),
    ok.

publish(S, Dest, QoS, Payload) ->
    #{<<"op">> := <<"puback">>} =
        request(S, #{<<"op">> => <<"publish">>, <<"id">> => 1,
                     <<"destination">> => Dest, <<"qos">> => QoS,
                     <<"payload_b64">> => base64:encode(Payload)}),
    ok.

request(S, Map) ->
    ok = send_json(S, Map),
    recv_json(S).

send_json(S, Map) ->
    send_frame(S, 1, json:encode(Map)).

send_binary(S, Op, Header, Body) ->
    H = iolist_to_binary(json:encode(Header)),
    send_frame(S, 2, <<Op:8, (byte_size(H)):32, H/binary, Body/binary>>).

send_frame(S, Op, Payload) ->
    gen_tcp:send(S, ws_frame:encode(Op, Payload, true)).

recv_json(S) ->
    #{opcode := 1, payload := Payload} = recv_frame(S),
    json:decode(Payload).

recv_message(S) ->
    recv_frame(S).

message_header(#{opcode := 1, payload := Payload}) ->
    json:decode(Payload);
message_header(#{opcode := 2,
                 payload := <<3:8, HLen:32, H:HLen/binary, _Body/binary>>}) ->
    json:decode(H).

recv_frame(S) ->
    {ok, <<Fin:1, Rsv:3, Op:4, Mask:1, Len0:7>>} = gen_tcp:recv(S, 2, 5000),
    0 = Rsv,
    Len = case Len0 of
              126 -> {ok, <<L:16>>} = gen_tcp:recv(S, 2, 5000), L;
              127 -> {ok, <<L:64>>} = gen_tcp:recv(S, 8, 5000), L;
              _ -> Len0
          end,
    Key = case Mask of
              1 -> {ok, K} = gen_tcp:recv(S, 4, 5000), K;
              0 -> <<>>
          end,
    {ok, Payload0} = gen_tcp:recv(S, Len, 5000),
    Payload = case Mask of
                  1 -> unmask(Key, Payload0);
                  0 -> Payload0
              end,
    #{fin => Fin =:= 1, opcode => Op, payload => Payload}.

unmask(Key, Payload) ->
    Size = byte_size(Payload),
    Stream = binary:copy(Key, (Size div 4) + 1),
    crypto:exor(Payload, binary:part(Stream, 0, Size)).

close(S) ->
    try gen_tcp:send(S, ws_frame:encode(8, ws_frame:close_payload(1000, <<>>), true))
    catch _:_ -> ok end,
    try gen_tcp:close(S) catch _:_ -> ok end,
    ok.

current() ->
    maps:get(connections_current, broker_metrics:snapshot()).

tls_open(Config) ->
    {ok, S} = ssl:connect("localhost", ?config(port, Config),
                          [binary, {active, false}, {verify, verify_none}], 5000),
    Key = base64:encode(crypto:strong_rand_bytes(16)),
    Request = [<<"GET /ws HTTP/1.1\r\nHost: localhost\r\n"
                 "Upgrade: websocket\r\nConnection: Upgrade\r\n"
                 "Sec-WebSocket-Key: ">>, Key, <<"\r\n"
                 "Sec-WebSocket-Version: 13\r\n\r\n">>],
    ok = ssl:send(S, Request),
    {ok, Response} = ssl_recv_until(S, <<"\r\n\r\n">>, <<>>),
    <<"HTTP/1.1 101", _/binary>> = Response,
    S.

ssl_recv_until(S, Needle, Acc) ->
    case binary:match(Acc, Needle) of
        nomatch ->
            case ssl:recv(S, 0, 5000) of
                {ok, Data} -> ssl_recv_until(S, Needle, <<Acc/binary, Data/binary>>);
                Other -> Other
            end;
        _ ->
            {ok, Acc}
    end.

tls_request(S, Map) ->
    ok = ssl:send(S, ws_frame:encode(1, json:encode(Map), true)),
    tls_recv_json(S, <<>>).

%% Skip control/irrelevant frames; the case only cares about the JSON answer.
tls_recv_json(S, Buf) ->
    case ws_frame:decode(Buf, 16777216) of
        {ok, #{opcode := 1, payload := Payload}, _Rest} ->
            json:decode(Payload);
        {ok, _Other, Rest} ->
            tls_recv_json(S, Rest);
        {more, _Need} ->
            case ssl:recv(S, 0, 5000) of
                {ok, Data} -> tls_recv_json(S, <<Buf/binary, Data/binary>>);
                Other -> exit({tls_recv_failed, Other, Buf})
            end
    end.

%%%_* TLS configuration ------------------------------------------------------

enable_tls(Config) ->
    application:set_env(broker_security, tls,
                        #{enabled => true,
                          certfile => ?config(certfile, Config),
                          keyfile => ?config(keyfile, Config),
                          verify => verify_none}).

saved_tls() ->
    application:get_env(broker_security, tls, undefined).

restore_tls(undefined) ->
    application:unset_env(broker_security, tls);
restore_tls(Value) ->
    application:set_env(broker_security, tls, Value).

%% Generated per run so nothing in the repo is a checked-in secret; the openssl
%% shape matches `mqtt_tls_SUITE'.
self_signed() ->
    Dir = filename:join(["/tmp/opencode", "ws_conn_tls_test"]),
    _ = file:del_dir_r(Dir),
    ok = filelib:ensure_dir(filename:join(Dir, "x")),
    Cert = filename:join(Dir, "cert.pem"),
    Key = filename:join(Dir, "key.pem"),
    Cmd = io_lib:format(
            "openssl req -x509 -newkey rsa:2048 -nodes -days 1 "
            "-subj /CN=localhost -addext subjectAltName=DNS:localhost "
            "-addext extendedKeyUsage=serverAuth "
            "-keyout ~s -out ~s 2>/dev/null",
            [Key, Cert]),
    _ = os:cmd(lists:flatten(Cmd)),
    case {filelib:is_regular(Cert), filelib:is_regular(Key)} of
        {true, true} -> {Cert, Key};
        _ -> exit({openssl_failed, Cert, Key})
    end.

wait_until(Fun) -> wait_until(Fun, ?POLL_BUDGET_MS).

wait_until(Fun, 0) -> ?assert(Fun());
wait_until(Fun, Left) ->
    case Fun() of
        true -> ok;
        false -> timer:sleep(?POLL_MS), wait_until(Fun, Left - ?POLL_MS)
    end.
