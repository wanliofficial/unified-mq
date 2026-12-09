%% @doc S5 NATS core adapter: the wire protocol (INFO/CONNECT/PING/PONG,
%% PUB/SUB/UNSUB, MSG, queue groups, request/reply) over real sockets.
%%
%% The suite's client is intentionally byte-level: it speaks the documented
%% NATS text protocol directly. The Gate S5 evidence for a third-party client
%% comes from `test/protocol-compatibility/nats/' (nats.go).
-module(nats_conn_SUITE).

-compile([export_all, nowarn_export_all]).

-include_lib("common_test/include/ct.hrl").
-include_lib("stdlib/include/assert.hrl").

-define(N, 2).
-define(REF, {nats, 0}).
-define(VALID_PARENT,
        <<"00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01">>).

-record(c, {s :: gen_tcp:socket(), buf = <<>> :: binary()}).

all() ->
    [info_is_sent_first,
     connect_and_ping_pong,
     pubsub_roundtrip,
     wildcard_star_matches_one_token,
     queue_group_delivers_once,
     request_reply,
     new_subscription_does_not_replay_history,
     unsubscribe_stops_delivery,
     unsub_max_auto_unsubscribes,
     echo_false_suppresses_own_messages,
     cloudevent_headers_roundtrip,
     invalid_subject_is_refused,
     oversized_payload_is_refused,
     auth_failure_is_refused,
     unknown_operation_is_refused,
     verbose_sends_ok,
     a_valid_credential_is_accepted,
     a_wrong_credential_is_refused,
     tenant_isolation_scopes_subscriptions,
     acl_denies_a_publish_outside_the_rule,
     acl_denies_a_subscribe_outside_the_rule,
     acl_anonymous_is_unaffected_under_a_rule_list,
     require_auth_refuses_an_anonymous_connect,
     a_revoked_principal_live_nats_session_is_evicted,
     a_revoked_principal_anonymous_nats_session_survives,
     trace_context_roundtrips_through_hmsg,
     connections_current_tracks_the_connection_lifecycle,
     %% S12-B (ADR-032 D7): the node-level admission gate.
     over_capacity_is_refused_with_server_is_full,
     a_released_slot_is_usable_again].

suite() -> [{timetrap, {seconds, 60}}].

init_per_suite(Config) ->
    %% Same posture as the other protocol suites: load, never start, so a CT
    %% node running all suites in one VM cannot inherit a previous listener.
    _ = application:load(broker_storage),
    _ = application:load(broker_router),
    _ = application:load(broker_queue),
    _ = application:load(broker_subscription),
    _ = application:load(broker_event),
    _ = application:load(broker_security),
    _ = application:load(broker_proto_nats),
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
    ok = application:set_env(broker_event, policy, pass_through),
    %% README §10.2: trace propagation is opt-in; keep every other case on the
    %% default (off) even if a previous case enabled it.
    ok = application:set_env(broker_event, trace_context, off),
    %% S7: the CONNECT's user/pass resolves against the shared
    %% broker_security identity table, so the suite needs a user to
    %% authenticate as.
    ok = application:set_env(broker_security, users,
                             [{<<"alice">>, #{password => <<"pw">>, tenant_id => <<"t1">>}},
                              {<<"bob">>, #{password => <<"pw">>, tenant_id => <<"t2">>}}]),
    ok = application:set_env(broker_security, acl, allow),
    %% S12-B: the admission gate's budget. Written in every case so a case that
    %% pushes it down to one cannot starve the next one.
    ok = application:set_env(broker_security, limits,
                             #{max_connections => infinity}),
    ok = application:set_env(broker_security, require_auth, []),
    ok = application:set_env(broker_proto_nats, listeners,
                             [#{port => 0, ref => ?REF,
                                num_acceptors => 4, max_connections => 128}]),
    ok = application:set_env(broker_proto_nats, max_payload, 64),
    ok = application:set_env(broker_proto_nats, shared_poll_ms, 50),
    ok = application:set_env(broker_proto_nats, auth_token, undefined),
    {ok, _} = application:ensure_all_started(broker_storage),
    ok = create_partitions(),
    {ok, _} = application:ensure_all_started(broker_proto_nats),
    [{data_dir, DataDir}, {port, listener_port()} | Config].

end_per_testcase(_Case, _Config) ->
    stop_all(),
    %% S12-B: the admission budget is node state, not case state. A case that
    %% pushed it down to one must hand it back, or every later suite in this
    %% shared CT node inherits "capacity 1" and its second connection is refused.
    ok = application:set_env(broker_security, limits,
                             #{max_connections => infinity}),
    %% Same class of leak: init_per_testcase pins `max_payload' to 64 for this
    %% suite's small frames. Left behind, it makes every later suite on this
    %% node (alphabetically: nats_jetstream) publish past the limit and get
    %% its connection closed with "Maximum Payload Violation".
    ok = application:set_env(broker_proto_nats, max_payload, 1048576),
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
    _ = application:stop(broker_proto_nats),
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

%% One slot, held by the first connection: the second must be told so. NATS has
%% no "server busy" reply to CONNECT (CONNECT is answered by PONG, and PONG has no
%% error form), so the refusal is the `-ERR` line the client library surfaces --
%% this is the `-ERR 'Server is full'` that nats-server itself uses.
over_capacity_is_refused_with_server_is_full(Config) ->
    %% `limit/0' reads the config on every call, so this takes effect on the next
    %% admission without restarting the listener.
    ok = application:set_env(broker_security, limits, #{max_connections => 1}),
    First = open(Config),
    %% The INFO line arrives before CONNECT is even parsed, so the gate cannot
    %% refuse at accept time; a client that is over capacity learns it here.
    Port = ?config(port, Config),
    {ok, S} = gen_tcp:connect({127, 0, 0, 1}, Port,
                              [binary, {active, false}, {nodelay, true}]),
    C = #c{s = S},
    {<<"INFO ">>, _, C1} = recv_prefixed(C, <<"INFO ">>),
    C2 = connect_raw(C1, #{}),
    {<<"-ERR 'Server is full'">>, _C3} = recv_line(C2),
    %% The holder is still served, so the gate is not refusing everybody.
    {<<"PONG">>, _} = ping(First),
    close(First),
    ok.

%% The slot comes back with the connection, or a node would ratchet down to zero
%% capacity over its lifetime.
a_released_slot_is_usable_again(Config) ->
    ok = application:set_env(broker_security, limits, #{max_connections => 1}),
    First = open(Config),
    Port = ?config(port, Config),
    {ok, S} = gen_tcp:connect({127, 0, 0, 1}, Port,
                              [binary, {active, false}, {nodelay, true}]),
    {<<"INFO ">>, _, C1} = recv_prefixed(#c{s = S}, <<"INFO ">>),
    {<<"-ERR 'Server is full'">>, _} = recv_line(connect_raw(C1, #{})),
    close(First),
    ok = wait_admission_released(),
    Again = open(Config),
    {<<"PONG">>, _} = ping(Again),
    close(Again),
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
    C = open(Config),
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

info_is_sent_first(Config) ->
    Port = ?config(port, Config),
    {ok, S} = gen_tcp:connect({127, 0, 0, 1}, Port,
                              [binary, {active, false}, {nodelay, true}]),
    C = #c{s = S},
    {Line, _C1} = recv_line(C),
    <<"INFO ", Json/binary>> = Line,
    #{<<"server_id">> := _, <<"proto">> := 1, <<"max_payload">> := 64,
      <<"headers">> := true} = json:decode(Json),
    close(C),
    ok.

connect_and_ping_pong(Config) ->
    C0 = open(Config),
    {<<"PONG">>, C1} = ping(C0),
    close(C1),
    ok.

pubsub_roundtrip(Config) ->
    Sub = open(Config),
    Pub = open(Config),
    {<<"PONG">>, Sub1} = sub(Sub, <<"foo.bar">>, undefined, <<"1">>),
    {<<"PONG">>, Pub1} = pub(Pub, <<"foo.bar">>, undefined, <<"hello">>),
    {<<"foo.bar">>, <<"1">>, undefined, <<"hello">>, _} = recv_msg(Sub1),
    close(Sub1),
    close(Pub1),
    ok.

wildcard_star_matches_one_token(Config) ->
    Sub = open(Config),
    Pub = open(Config),
    {_, Sub1} = sub(Sub, <<"a.*">>, undefined, <<"1">>),
    {_, Pub1} = pub(Pub, <<"a.b">>, undefined, <<"in">>),
    {<<"a.b">>, <<"1">>, undefined, <<"in">>, Sub2} = recv_msg(Sub1),
    {_, Pub2} = pub(Pub1, <<"a.b.c">>, undefined, <<"out">>),
    assert_no_msg(Sub2, 300),
    close(Sub2),
    close(Pub2),
    ok.

queue_group_delivers_once(Config) ->
    A = open(Config),
    B = open(Config),
    Pub = open(Config),
    {_, A1} = sub(A, <<"jobs">>, <<"workers">>, <<"1">>),
    {_, B1} = sub(B, <<"jobs">>, <<"workers">>, <<"1">>),
    Pub1 = lists:foldl(
             fun(I, Acc) ->
                     {_, Acc1} = pub(Acc, <<"jobs">>, undefined,
                                     integer_to_binary(I)),
                     Acc1
             end, Pub, lists:seq(1, 10)),
    Seen = collect_queue([A1, B1], 10, [], 5000),
    ?assertEqual(lists:sort([integer_to_binary(I) || I <- lists:seq(1, 10)]),
                 lists:sort(Seen)),
    close(A1), close(B1), close(Pub1),
    ok.

request_reply(Config) ->
    Requester = open(Config),
    Responder = open(Config),
    {_, R1} = sub(Requester, <<"reply.to">>, undefined, <<"r1">>),
    {_, S1} = sub(Responder, <<"svc">>, undefined, <<"s1">>),
    {_, R2} = pub(R1, <<"svc">>, <<"reply.to">>, <<"ping">>),
    {<<"svc">>, <<"s1">>, <<"reply.to">>, <<"ping">>, S2} = recv_msg(S1),
    {_, S3} = pub(S2, <<"reply.to">>, undefined, <<"pong">>),
    {<<"reply.to">>, <<"r1">>, undefined, <<"pong">>, R3} = recv_msg(R2),
    close(R3), close(S3),
    ok.

new_subscription_does_not_replay_history(Config) ->
    Pub = open(Config),
    {_, Pub1} = pub(Pub, <<"fresh">>, undefined, <<"old">>),
    Sub = open(Config),
    {_, Sub1} = sub(Sub, <<"fresh">>, undefined, <<"1">>),
    assert_no_msg(Sub1, 300),
    {_, Pub2} = pub(Pub1, <<"fresh">>, undefined, <<"new">>),
    {<<"fresh">>, <<"1">>, undefined, <<"new">>, Sub2} = recv_msg(Sub1),
    close(Sub2), close(Pub2),
    ok.

unsubscribe_stops_delivery(Config) ->
    Sub = open(Config),
    Pub = open(Config),
    {_, Sub1} = sub(Sub, <<"u.a">>, undefined, <<"7">>),
    {_, Pub1} = pub(Pub, <<"u.a">>, undefined, <<"one">>),
    {<<"u.a">>, <<"7">>, undefined, <<"one">>, Sub2} = recv_msg(Sub1),
    Sub3 = unsub(Sub2, <<"7">>),
    {_, Pub2} = pub(Pub1, <<"u.a">>, undefined, <<"two">>),
    assert_no_msg(Sub3, 300),
    close(Sub3), close(Pub2),
    ok.

unsub_max_auto_unsubscribes(Config) ->
    Sub = open(Config),
    Pub = open(Config),
    {_, Sub1} = sub(Sub, <<"m.a">>, undefined, <<"9">>),
    Sub2 = unsub(Sub1, <<"9">>, 1),
    {_, Pub1} = pub(Pub, <<"m.a">>, undefined, <<"first">>),
    {<<"m.a">>, <<"9">>, undefined, <<"first">>, Sub3} = recv_msg(Sub2),
    {_, Pub2} = pub(Pub1, <<"m.a">>, undefined, <<"second">>),
    assert_no_msg(Sub3, 300),
    close(Sub3), close(Pub2),
    ok.

echo_false_suppresses_own_messages(Config) ->
    Self = open(Config, #{<<"echo">> => false}),
    Other = open(Config),
    {_, Self1} = sub(Self, <<"e.a">>, undefined, <<"1">>),
    {_, Other1} = sub(Other, <<"e.a">>, undefined, <<"2">>),
    %% The publisher is Self: it must not get its own message; Other must.
    {_, Self2} = pub(Self1, <<"e.a">>, undefined, <<"mine">>),
    {<<"e.a">>, <<"2">>, undefined, <<"mine">>, Other2} = recv_msg(Other1),
    assert_no_msg(Self2, 300),
    close(Self2), close(Other2),
    ok.

%% NATS 2.2 headers: HPUB carries the CE context, and HMSG returns it only
%% when the client negotiated `headers' in CONNECT (project binding §4.10).
cloudevent_headers_roundtrip(Config) ->
    %% The header block counts against `max_payload'; this case needs room for
    %% the CE attributes, while `oversized_payload_is_refused' keeps the
    %% fixture's 64-byte limit.
    ok = application:set_env(broker_proto_nats, max_payload, 1024),
    Sub = open(Config, #{<<"headers">> => true}),
    Pub = open(Config, #{<<"headers">> => true}),
    {_, Sub1} = sub(Sub, <<"ce.a">>, undefined, <<"1">>),
    {_, Pub1} = pub_headers(Pub, <<"ce.a">>, undefined,
                            #{<<"ce-specversion">> => <<"1.0">>,
                              <<"ce-id">> => <<"e1">>,
                              <<"ce-source">> => <<"/s5">>,
                              <<"ce-type">> => <<"demo">>,
                              <<"content-type">> => <<"text/plain">>},
                            <<"binary-data">>),
    {<<"ce.a">>, <<"1">>, undefined, Headers, <<"binary-data">>, Sub2} =
        recv_hmsg(Sub1),
    <<"e1">> = maps:get(<<"ce-id">>, Headers),
    <<"1.0">> = maps:get(<<"ce-specversion">>, Headers),
    <<"text/plain">> = maps:get(<<"content-type">>, Headers),
    %% A client that did not negotiate headers gets a plain MSG: the binding
    %% is lost, which is the documented NATS limitation.
    Plain = open(Config),
    {_, Plain1} = sub(Plain, <<"ce.b">>, undefined, <<"2">>),
    {_, Pub2} = pub_headers(Pub1, <<"ce.b">>, undefined,
                            #{<<"ce-id">> => <<"e2">>}, <<"x">>),
    {<<"ce.b">>, <<"2">>, undefined, <<"x">>, Plain2} = recv_msg(Plain1),
    close(Sub2), close(Pub2), close(Plain2),
    ok.

invalid_subject_is_refused(Config) ->
    C0 = open(Config),
    C1 = send_raw(C0, <<"SUB foo..bar 1\r\n">>),
    {Line, _C2} = recv_line(C1),
    <<"-ERR ", _/binary>> = Line,
    ok.

oversized_payload_is_refused(Config) ->
    C0 = open(Config),
    C1 = send_raw(C0, <<"PUB big 65\r\n">>),
    {Line, _C2} = recv_line(C1),
    <<"-ERR 'Maximum Payload Violation'", _/binary>> = Line,
    ok.

auth_failure_is_refused(Config) ->
    ok = application:set_env(broker_proto_nats, auth_token, <<"secret">>),
    C0 = raw_open(Config),
    C1 = connect_raw(C0, #{}),
    {Line, _C2} = recv_line(C1),
    <<"-ERR 'Authorization Violation'", _/binary>> = Line,
    ok.

unknown_operation_is_refused(Config) ->
    C0 = open(Config),
    C1 = send_raw(C0, <<"BOGUS x\r\n">>),
    {Line, _C2} = recv_line(C1),
    <<"-ERR 'Unknown Protocol Operation'", _/binary>> = Line,
    ok.

verbose_sends_ok(Config) ->
    C0 = raw_open(Config),
    C1 = connect_raw(C0, #{<<"verbose">> => true}),
    {<<"+OK">>, C2} = recv_line(C1),
    {<<"+OK">>, C3} = sub_verbose(C2, <<"v.a">>, <<"1">>),
    close(C3),
    ok.

%%%_* S7: the shared identity table -----------------------------------------

a_valid_credential_is_accepted(Config) ->
    %% Requiring a credential makes this a real assertion: without the valid
    %% one the connection would be refused rather than falling through to the
    %% anonymous path.
    application:set_env(broker_security, require_auth, [<<"nats">>]),
    C0 = raw_open(Config),
    C1 = connect_raw(C0, #{<<"user">> => <<"alice">>, <<"pass">> => <<"pw">>}),
    %% A CONNECT that succeeds produces no error line; the PING/PONG that
    %% follows proves the connection is alive rather than half-open.
    {<<"PONG">>, C2} = ping(C1),
    close(C2),
    ok.

a_wrong_credential_is_refused(Config) ->
    C0 = raw_open(Config),
    C1 = connect_raw(C0, #{<<"user">> => <<"alice">>, <<"pass">> => <<"wrong">>}),
    {Line, _C2} = recv_line(C1),
    <<"-ERR 'Authorization Violation'", _/binary>> = Line,
    ok.

%% MQ-17 #10: a revocation must act on the sessions that are live *now*, not
%% only refuse the next CONNECT. NATS registers each authenticated session under
%% its principal and evicts it on revoke -- the same `-ERR` a failed auth gets.
a_revoked_principal_live_nats_session_is_evicted(Config) ->
    ok = broker_security:clear_revocation(<<"alice">>),
    C = open(Config, #{<<"user">> => <<"alice">>, <<"pass">> => <<"pw">>}),
    ok = broker_security:revoke(<<"alice">>, undefined),
    {Line, _} = recv_line(C),
    <<"-ERR 'Authorization Violation'", _/binary>> = Line,
    close(C),
    ok = broker_security:clear_revocation(<<"alice">>).

%% The negative control: an anonymous session carries no principal, is never
%% indexed, and therefore must survive a revocation of some other identity.
a_revoked_principal_anonymous_nats_session_survives(Config) ->
    ok = broker_security:clear_revocation(<<"alice">>),
    C = open(Config),
    ok = broker_security:revoke(<<"alice">>, undefined),
    {<<"PONG">>, C1} = ping(C),
    close(C1),
    ok = broker_security:clear_revocation(<<"alice">>).

%% The data layer scopes routing by tenant (docs/security.md §3), so a
%% subscription must be registered under the connection's tenant.
%% `subscribe/3' and `join/5' register `<<"*">>' ("visible to every tenant"),
%% which let bob (t2) receive what alice (t1) published to the same subject --
%% the read-side half of tenant isolation never ran for NATS.  Alice's own
%% subscription on the same subject does receive it, so "bob got nothing" is
%% isolation, not a broken route.
tenant_isolation_scopes_subscriptions(Config) ->
    Alice = open(Config, #{<<"user">> => <<"alice">>, <<"pass">> => <<"pw">>}),
    AliceSub = open(Config, #{<<"user">> => <<"alice">>, <<"pass">> => <<"pw">>}),
    Bob = open(Config, #{<<"user">> => <<"bob">>, <<"pass">> => <<"pw">>}),
    {<<"PONG">>, AliceSub1} = sub(AliceSub, <<"iso.>">>, undefined, <<"1">>),
    {<<"PONG">>, Bob1} = sub(Bob, <<"iso.>">>, undefined, <<"1">>),
    {<<"PONG">>, Alice1} = pub(Alice, <<"iso.x">>, undefined, <<"t1-only">>),
    {<<"iso.x">>, <<"1">>, undefined, <<"t1-only">>, AliceSub2} =
        recv_msg(AliceSub1),
    {timeout, Bob2, _} = recv_msg_any(Bob1, AliceSub2, 300),
    %% Same for a queue group: `join/5' used to default the tenant to `*'.
    {<<"PONG">>, Bob3} = sub(Bob2, <<"isq.>">>, <<"g1">>, <<"2">>),
    {<<"PONG">>, Alice2} = pub(Alice1, <<"isq.x">>, undefined, <<"t1-only">>),
    {timeout, Bob4, _} = recv_msg_any(Bob3, Alice2, 300),
    close(Bob4),
    close(Alice2),
    ok.

%% ACL (docs/security.md §4): a named principal may only publish/subscribe the
%% subjects an allow rule grants. NATS authenticated against the shared identity
%% table but, before this, never consulted `broker_security:authorize/2' on its
%% publish or subscribe path -- so an explicit deny rule was silently ignored
%% and alice could publish anywhere. The refusal uses the same `-ERR` line the
%% CONNECT path already uses for an authorization failure.
acl_denies_a_publish_outside_the_rule(Config) ->
    %% alice may only publish `t1/#'; a publish to `secret/#' matches no allow
    %% rule and, under a rule list, no-match is deny.
    ok = application:set_env(broker_security, acl,
                             [#{effect => allow,
                                principal => <<"alice">>,
                                action => publish,
                                pattern => <<"t1/#">>}]),
    Alice = open(Config, #{<<"user">> => <<"alice">>, <<"pass">> => <<"pw">>}),
    Size = integer_to_binary(byte_size(<<"x">>)),
    Alice1 = send_raw(Alice, [<<"PUB secret/x ">>, Size, <<"\r\n">>, <<"x">>, <<"\r\n">>]),
    {Line, _Alice2} = recv_line(Alice1),
    <<"-ERR 'Authorization Violation'", _/binary>> = Line,
    ok.

%% The read side: alice may subscribe `t1/#' but not `secret/#'. A denied
%% subscription is refused with the same `-ERR` line and never registers a
%% sid, so a later matching publish cannot reach her through it.
acl_denies_a_subscribe_outside_the_rule(Config) ->
    ok = application:set_env(broker_security, acl,
                             [#{effect => allow,
                                principal => <<"alice">>,
                                action => subscribe,
                                pattern => <<"t1/#">>}]),
    Alice = open(Config, #{<<"user">> => <<"alice">>, <<"pass">> => <<"pw">>}),
    Alice1 = send_raw(Alice, [<<"SUB secret.> 1\r\n">>]),
    {Line, _Alice2} = recv_line(Alice1),
    <<"-ERR 'Authorization Violation'", _/binary>> = Line,
    ok.

%% ADR-031 / docs/security.md §4: an anonymous channel (no principal) is out of
%% the ACL under a rule list -- it is allowed, not refused. This pins that the
%% NATS gate did not accidentally pull an anonymous datagram/connection into the
%% rule list the way `deny' would: anonymous NATS keeps the pre-S6 allow-all
%% posture, exactly as plain-UDP CoAP does.
acl_anonymous_is_unaffected_under_a_rule_list(Config) ->
    ok = application:set_env(broker_security, acl,
                             [#{effect => allow,
                                principal => <<"alice">>,
                                action => publish,
                                pattern => <<"t1/#">>}]),
    %% No user/pass: anonymous CONNECT (require_auth is [] in this suite).
    Anon = open(Config),
    {<<"PONG">>, _} = pub(Anon, <<"anything.x">>, undefined, <<"x">>),
    ok.

require_auth_refuses_an_anonymous_connect(Config) ->
    application:set_env(broker_security, require_auth, [<<"nats">>]),
    C0 = raw_open(Config),
    C1 = connect_raw(C0, #{}),
    {Line, _C2} = recv_line(C1),
    <<"-ERR 'Authorization Violation'", _/binary>> = Line,
    ok.

%%%_* README §10.2: trace context over the HPUB/HMSG channel --------------

trace_context_roundtrips_through_hmsg(Config) ->
    ok = application:set_env(broker_event, trace_context, on),
    %% The header block counts against `max_payload'; the trace headers need
    %% room, while the fixture default stays at 64 bytes for other cases.
    ok = application:set_env(broker_proto_nats, max_payload, 1024),
    try
        Sub = open(Config, #{<<"headers">> => true}),
        Pub = open(Config, #{<<"headers">> => true}),
        {_, Sub1} = sub(Sub, <<"tr.a">>, undefined, <<"1">>),
        {_, Pub1} = pub_headers(Pub, <<"tr.a">>, undefined,
                                #{<<"traceparent">> => ?VALID_PARENT,
                                  <<"tracestate">> => <<"vendor=v">>},
                                <<"body">>),
        {<<"tr.a">>, <<"1">>, undefined, Headers, <<"body">>, Sub2} =
            recv_hmsg(Sub1),
        ?assertEqual(?VALID_PARENT, maps:get(<<"traceparent">>, Headers)),
        ?assertEqual(<<"vendor=v">>, maps:get(<<"tracestate">>, Headers)),
        close(Sub2), close(Pub1)
    after
        application:set_env(broker_event, trace_context, off)
    end,
    ok.

sub_verbose(C, Subject, Sid) ->
    C1 = send_raw(C, <<"SUB ", Subject/binary, " ", Sid/binary, "\r\n">>),
    recv_line(C1).

%%%_* Queue collection -----------------------------------------------------

collect_queue(_Conns, 0, Seen, _Timeout) ->
    Seen;
collect_queue([A, B], N, Seen, Timeout) ->
    %% Both updated connections must be threaded through: a poll can read from
    %% both sockets, and dropping the one we did not take a message from would
    %% throw those already-delivered bytes away (the kernel has no copy).
    case recv_msg_any(A, B, Timeout) of
        {msg, a, _Subject, _Sid, _Reply, Payload, A1, B1} ->
            collect_queue([A1, B1], N - 1, [Payload | Seen], Timeout);
        {msg, b, _Subject, _Sid, _Reply, Payload, A1, B1} ->
            collect_queue([A1, B1], N - 1, [Payload | Seen], Timeout);
        {timeout, _A1, _B1} ->
            ct:fail({queue_group_lost_messages, N, lists:sort(Seen)})
    end.

recv_msg_any(A, B, Timeout) ->
    Deadline = erlang:monotonic_time(millisecond) + Timeout,
    recv_msg_any2(A, B, Deadline).

recv_msg_any2(A, B, Deadline) ->
    Left = Deadline - erlang:monotonic_time(millisecond),
    case Left =< 0 of
        true ->
            {timeout, A, B};
        false ->
            case has_complete_msg(A) of
                true ->
                    {Subject, Sid, Reply, Payload, A1} = recv_msg(A),
                    {msg, a, Subject, Sid, Reply, Payload, A1, B};
                false ->
                    case has_complete_msg(B) of
                        true ->
                            {Subject, Sid, Reply, Payload, B1} = recv_msg(B),
                            {msg, b, Subject, Sid, Reply, Payload, A, B1};
                        false ->
                            %% Nudge both sockets by reading with a short timeout.
                            A1 = fill(A, 50),
                            B1 = fill(B, 50),
                            recv_msg_any2(A1, B1, Deadline)
                    end
            end
    end.

has_complete_msg(#c{buf = Buf}) ->
    case binary:split(Buf, <<"\r\n">>) of
        [Line, Rest] ->
            case binary:split(Line, <<" ">>, [global]) of
                [<<"MSG">>, _Subject, _Sid, SizeBin] ->
                    byte_size(Rest) >= binary_to_integer(SizeBin) + 2;
                [<<"MSG">>, _Subject, _Sid, _Reply, SizeBin] ->
                    byte_size(Rest) >= binary_to_integer(SizeBin) + 2;
                _ ->
                    false
            end;
        _ ->
            false
    end.

%%%_* Client ---------------------------------------------------------------

open(Config) ->
    open(Config, #{}).

open(Config, Opts) ->
    C0 = raw_open(Config),
    C1 = connect_raw(C0, Opts),
    {<<"PONG">>, C2} = ping(C1),
    C2.

raw_open(Config) ->
    Port = ?config(port, Config),
    {ok, S} = gen_tcp:connect({127, 0, 0, 1}, Port,
                              [binary, {active, false}, {nodelay, true}]),
    C = #c{s = S},
    {<<"INFO ">>, InfoJson, C1} = recv_prefixed(C, <<"INFO ">>),
    _ = InfoJson,
    C1.

connect_raw(C, Opts) ->
    Map = maps:merge(#{<<"verbose">> => false, <<"pedantic">> => false,
                       <<"echo">> => true, <<"protocol">> => 1}, Opts),
    send_raw(C, [<<"CONNECT ">>, json:encode(Map), <<"\r\n">>]).

ping(C) ->
    C1 = send_raw(C, <<"PING\r\n">>),
    recv_line(C1).

sub(C, Subject, undefined, Sid) ->
    C1 = send_raw(C, [<<"SUB ">>, Subject, <<" ">>, Sid, <<"\r\n">>]),
    ping(C1);
sub(C, Subject, Queue, Sid) ->
    C1 = send_raw(C, [<<"SUB ">>, Subject, <<" ">>, Queue, <<" ">>, Sid, <<"\r\n">>]),
    ping(C1).

unsub(C, Sid) ->
    send_raw(C, [<<"UNSUB ">>, Sid, <<"\r\n">>]).

unsub(C, Sid, Max) ->
    send_raw(C, [<<"UNSUB ">>, Sid, <<" ">>, integer_to_binary(Max), <<"\r\n">>]).

pub(C, Subject, Reply, Payload) ->
    Size = integer_to_binary(byte_size(Payload)),
    Line = case Reply of
               undefined -> [<<"PUB ">>, Subject, <<" ">>, Size, <<"\r\n">>];
               _ -> [<<"PUB ">>, Subject, <<" ">>, Reply, <<" ">>, Size, <<"\r\n">>]
           end,
    C1 = send_raw(C, [Line, Payload, <<"\r\n">>]),
    ping(C1).

%% HPUB <subject> [reply] <hdr_len> <total_len>\r\n<NATS/1.0 header block><payload>\r\n
pub_headers(C, Subject, Reply, Headers, Payload) ->
    Block = iolist_to_binary(
              [<<"NATS/1.0\r\n">>,
               [[K, <<": ">>, V, <<"\r\n">>]
                || {K, V} <- maps:to_list(Headers)], <<"\r\n">>]),
    Total = integer_to_binary(byte_size(Block) + byte_size(Payload)),
    Hdr = integer_to_binary(byte_size(Block)),
    Line = case Reply of
               undefined -> [<<"HPUB ">>, Subject, <<" ">>, Hdr, <<" ">>, Total, <<"\r\n">>];
               _ -> [<<"HPUB ">>, Subject, <<" ">>, Reply, <<" ">>, Hdr, <<" ">>,
                     Total, <<"\r\n">>]
           end,
    C1 = send_raw(C, [Line, Block, Payload, <<"\r\n">>]),
    ping(C1).

close(#c{s = S}) ->
    gen_tcp:close(S).

send_raw(#c{s = S} = C, IoData) ->
    ok = gen_tcp:send(S, IoData),
    C.

recv_line(C) ->
    {Line, C1} = recv_until(C, <<"\r\n">>),
    {Line, C1}.

recv_prefixed(C, Prefix) ->
    {Line, C1} = recv_line(C),
    case Line of
        <<Prefix:(byte_size(Prefix))/binary, Rest/binary>> -> {Prefix, Rest, C1};
        _ -> ct:fail({unexpected_line, Line})
    end.

recv_until(#c{buf = Buf} = C, Sep) ->
    case binary:split(Buf, Sep) of
        [Line, Rest] ->
            {Line, C#c{buf = Rest}};
        [_] ->
            {ok, Data} = gen_tcp:recv(C#c.s, 0, 5000),
            recv_until(C#c{buf = <<Buf/binary, Data/binary>>}, Sep)
    end.

recv_msg(C) ->
    {Line, C1} = recv_line(C),
    case binary:split(Line, <<" ">>, [global]) of
        [<<"MSG">>, Subject, Sid, SizeBin] ->
            {Payload, C2} = recv_payload(C1, binary_to_integer(SizeBin)),
            {Subject, Sid, undefined, Payload, C2};
        [<<"MSG">>, Subject, Sid, Reply, SizeBin] ->
            {Payload, C2} = recv_payload(C1, binary_to_integer(SizeBin)),
            {Subject, Sid, Reply, Payload, C2};
        _ ->
            ct:fail({unexpected_line, Line})
    end.

recv_payload(C, Size) ->
    {Buf, C1} = recv_exact(C, Size + 2),
    <<Payload:Size/binary, "\r\n">> = Buf,
    {Payload, C1}.

%% HMSG <subject> <sid> [reply] <hdr_len> <total_len>\r\n<header block><payload>\r\n
recv_hmsg(C) ->
    {Line, C1} = recv_line(C),
    case binary:split(Line, <<" ">>, [global]) of
        [<<"HMSG">>, Subject, Sid, HdrBin, TotalBin] ->
            recv_hmsg_body(C1, Subject, Sid, undefined, HdrBin, TotalBin);
        [<<"HMSG">>, Subject, Sid, Reply, HdrBin, TotalBin] ->
            recv_hmsg_body(C1, Subject, Sid, Reply, HdrBin, TotalBin);
        _ ->
            ct:fail({unexpected_line, Line})
    end.

recv_hmsg_body(C, Subject, Sid, Reply, HdrBin, TotalBin) ->
    HdrSize = binary_to_integer(HdrBin),
    Total = binary_to_integer(TotalBin),
    {Buf, C1} = recv_exact(C, Total + 2),
    <<Block:HdrSize/binary, Payload:(Total - HdrSize)/binary, "\r\n">> = Buf,
    {Subject, Sid, Reply, parse_header_block(Block), Payload, C1}.

parse_header_block(Block) ->
    case binary:split(Block, <<"\r\n">>) of
        [_Status, Rest] -> parse_header_lines(Rest, #{});
        _ -> #{}
    end.

parse_header_lines(<<>>, Acc) ->
    Acc;
parse_header_lines(Bin, Acc) ->
    case binary:split(Bin, <<"\r\n">>) of
        [<<>>, _] -> Acc;
        [Line, Rest] ->
            case binary:split(Line, <<": ">>) of
                [K, V] -> parse_header_lines(Rest, Acc#{K => V});
                _ -> parse_header_lines(Rest, Acc)
            end;
        [_] -> Acc
    end.

recv_exact(#c{buf = Buf} = C, N) when byte_size(Buf) >= N ->
    <<Take:N/binary, Rest/binary>> = Buf,
    {Take, C#c{buf = Rest}};
recv_exact(#c{buf = Buf} = C, N) ->
    {ok, Data} = gen_tcp:recv(C#c.s, 0, 5000),
    recv_exact(C#c{buf = <<Buf/binary, Data/binary>>}, N).

fill(#c{buf = Buf} = C, Timeout) ->
    case gen_tcp:recv(C#c.s, 0, Timeout) of
        {ok, Data} ->
            C#c{buf = <<Buf/binary, Data/binary>>};
        {error, timeout} -> C;
        {error, closed} -> C
    end.

assert_no_msg(C, Timeout) ->
    C1 = fill(C, Timeout),
    case C1#c.buf of
        <<>> -> ok;
        Buf -> ct:fail({unexpected_bytes, Buf})
    end.
