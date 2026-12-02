%% @doc OSCORE on the real listener: protected datagrams through a real UDP
%% socket, with the posture taken from the listener spec.
%%
%% The suite plays the device: `coap_oscore:seal/2' is the client side of the
%% same code the broker uses, with the Sender/Recipient IDs swapped. Everything
%% asserted is server behaviour -- the outer Code and option, the plaintext the
%% client recovers, or the refusal an unauthenticated datagram earns.
%%
%% The cases are the spec §9.3 surface: each posture, the two plaintext paths a
%% `required' listener must refuse (including discovery), replay separated from
%% RFC 7252 retransmission, the principled identity, revocation, and every
%% non-goal that has wire behaviour (Inner/Outer Block-wise, Observe, proxy).
-module(coap_oscore_listener_SUITE).

-compile([export_all, nowarn_export_all]).
-compile({no_auto_import, [put/2]}).

-include_lib("common_test/include/ct.hrl").
-include_lib("stdlib/include/assert.hrl").

-define(N, 2).
-define(POLL_MS, 20).
-define(POLL_BUDGET_MS, 5000).
-define(HOST, {127, 0, 0, 1}).

-define(USER, <<"dev-a">>).
-define(OTHER, <<"dev-b">>).

-define(MASTER, "0102030405060708090a0b0c0d0e0f10").
-define(SALT, "9e7ca92223786340").

%% The broker is `01', the device `02'. A client config swaps them, which is the
%% one thing easy to get backwards (coap_oscore_context's C.1 vectors pin it).
-define(SERVER_CTX, #{master_secret => ?MASTER, master_salt => ?SALT,
                      id_context => "", local_id => "01", peer_id => "02",
                      replay_window => 32, name => ?USER}).
-define(CLIENT_CTX, #{master_secret => ?MASTER, master_salt => ?SALT,
                      id_context => "", local_id => "02", peer_id => "01",
                      replay_window => 32}).
-define(SECOND_SERVER_CTX,
        #{master_secret => "0f0e0d0c0b0a09080706050403020100",
          master_salt => ?SALT, id_context => "", local_id => "01",
          peer_id => "03", replay_window => 32, name => ?OTHER}).

all() ->
    [required_serves_a_protected_request,
     required_rejects_plaintext,
     required_rejects_plain_well_known_core,
     optional_accepts_both,
     disabled_answers_bad_option,
     duplicate_con_gets_identical_protected_reply,
     replayed_piv_with_new_mid_is_unauthorized,
     identity_and_acl_apply,
     revoked_principal_is_refused,
     tampered_tag_is_unauthorized,
     forged_piv_does_not_advance_the_window,
     inner_block2_is_bad_option,
     inner_observe_is_ignored,
     outer_proxy_uri_is_bad_option].

%%%_* Fixtures --------------------------------------------------------------

init_per_suite(Config) ->
    _ = application:load(broker_storage),
    _ = application:load(broker_router),
    _ = application:load(broker_queue),
    _ = application:load(broker_subscription),
    _ = application:load(broker_retain),
    _ = application:load(broker_event),
    _ = application:load(broker_security),
    _ = application:load(broker_proto_coap),
    Config.

end_per_suite(_Config) ->
    ok.

init_per_testcase(Case, Config0) ->
    stop_all(),
    DataDir = filename:join([?config(priv_dir, Config0), atom_to_list(Case)]),
    ok = filelib:ensure_dir(filename:join([DataDir, "x"])),
    ok = application:set_env(broker_storage, backend, broker_storage_wal),
    ok = application:set_env(broker_storage, data_dir, DataDir),
    ok = application:set_env(broker_storage, wal, #{require_durable_fs => false}),
    ok = application:set_env(broker_queue, partitions, ?N),
    ok = application:set_env(broker_router, partitions, ?N),
    ok = application:set_env(broker_subscription, data_dir, DataDir),
    ok = application:set_env(broker_retain, data_dir, DataDir),
    ok = application:set_env(broker_security, users, users()),
    ok = application:set_env(broker_security, acl, allow),
    ok = application:set_env(broker_security, require_auth, []),
    ok = application:set_env(broker_event, policy, pass_through),
    ok = application:set_env(broker_event, policies, []),
    ok = application:set_env(broker_event, quarantine, []),
    ok = application:set_env(broker_event, trace_context, off),
    ok = application:set_env(broker_proto_coap, enabled, true),
    %% Memory windows keep the suite from touching disk; durability itself is
    %% covered by `coap_oscore_replay_SUITE'.
    ok = application:set_env(broker_proto_coap, oscore_replay_mode, memory),
    ok = application:set_env(broker_proto_coap, data_dir, DataDir),
    ok = application:set_env(broker_proto_coap, resources, []),
    ok = application:set_env(broker_proto_coap, listeners, posture(Case)),
    {ok, _} = application:ensure_all_started(broker_storage),
    ok = create_partitions(),
    {ok, _} = application:ensure_all_started(broker_proto_coap),
    [{port, listener_port()} | Config0].

end_per_testcase(_Case, _Config) ->
    stop_all(),
    ok.

posture(disabled_answers_bad_option) -> [#{port => 0}];
posture(optional_accepts_both) -> [#{port => 0, oscore => optional}];
posture(_) -> [#{port => 0, oscore => required}].

users() ->
    [{?USER, #{oscore => maps:without([name], ?SERVER_CTX)}},
     {?OTHER, #{oscore => maps:without([name], ?SECOND_SERVER_CTX)}}].

%%%_* Cases -----------------------------------------------------------------

required_serves_a_protected_request(Config) ->
    Piv = <<1>>,
    Outer = seal_get(0, Piv, [{uri_path, <<".well-known/core">>}]),
    Response = exchange(Config, Outer),
    %% The outer message is Class U only: Code 2.04 and an empty OSCORE option.
    ?assertEqual({response, 2, 4}, coap_codec:code(Response)),
    ?assertEqual(<<>>, coap_codec:option(oscore, Response)),
    Inner = open_response(Response, Piv),
    ?assertEqual({response, 2, 5}, maps:get(code, Inner)),
    ?assertNotEqual(<<>>, maps:get(payload, Inner)).

required_rejects_plaintext(Config) ->
    Response = exchange(Config, plain_get(0, [], <<"x">>)),
    ?assertEqual({response, 4, 1}, coap_codec:code(Response)),
    ?assertEqual(undefined, coap_codec:option(oscore, Response)),
    ?assertEqual(<<>>, coap_codec:payload(Response)),
    ?assertEqual(0, coap_codec:option(max_age, Response)).

%% The discovery document is not an exception: `required' means every request
%% on this listener is protected (ADR-037 D4).
required_rejects_plain_well_known_core(Config) ->
    Response = exchange(Config, plain_get(0,
                                          [{uri_path, <<".well-known/core">>}],
                                          <<>>)),
    ?assertEqual({response, 4, 1}, coap_codec:code(Response)),
    ?assertEqual(<<>>, coap_codec:payload(Response)).

optional_accepts_both(Config) ->
    Plain = exchange(Config, plain_get(1, [{uri_path, <<"x">>}], <<>>)),
    ?assertEqual({response, 4, 4}, coap_codec:code(Plain)),
    Piv = <<1>>,
    Protected = exchange(Config, seal_get(2, Piv,
                                           [{uri_path, <<"x">>}])),
    ?assertEqual({response, 2, 4}, coap_codec:code(Protected)),
    ?assertEqual({response, 4, 4}, maps:get(code, open_response(Protected, Piv))).

disabled_answers_bad_option(Config) ->
    %% A listener that never enabled OSCORE must not silently treat option 9 as
    %% plaintext: option 9 is critical (ADR-037 D4).
    Outer = seal_get(3, <<1>>, [{uri_path, <<"x">>}]),
    Response = exchange(Config, Outer),
    ?assertEqual({response, 4, 2}, coap_codec:code(Response)),
    ?assertEqual(undefined, coap_codec:option(oscore, Response)).

%% A retransmitted CON is answered from the dedup cache *before* the replay
%% window sees it, so the client gets the original protected bytes verbatim
%% (spec §9.3-16). Replay would reject the second copy with 4.01.
duplicate_con_gets_identical_protected_reply(Config) ->
    Port = ?config(port, Config),
    S = open(),
    Outer = seal_get(7, <<9>>, [{uri_path, <<".well-known/core">>}]),
    Bin = coap_codec:encode(Outer),
    ok = gen_udp:send(S, ?HOST, Port, Bin),
    {ok, First} = recv_raw(S),
    ok = gen_udp:send(S, ?HOST, Port, Bin),
    {ok, Second} = recv_raw(S),
    close(S),
    ?assertEqual(First, Second),
    {ok, Msg} = coap_codec:decode(First),
    ?assertEqual({response, 2, 4}, coap_codec:code(Msg)).

replayed_piv_with_new_mid_is_unauthorized(Config) ->
    Piv = <<11>>,
    _ = exchange(Config, seal_get(20, Piv, [{uri_path, <<"x">>}])),
    %% Same PIV, new Message ID: not a retransmission, a replay.
    Response = exchange(Config, seal_get(21, Piv, [{uri_path, <<"x">>}])),
    ?assertEqual({response, 4, 1}, coap_codec:code(Response)),
    ?assertEqual(<<>>, coap_codec:payload(Response)).

identity_and_acl_apply(Config) ->
    %% Retain a value under the device's own tenant, then deny that principal
    %% subscribe. The read is a plaintext 4.03 but it is the *principal from the
    %% OSCORE context* that the ACL matched: without D7 this would be anonymous
    %% and allowed.
    PivPut = <<30>>,
    Write = exchange(Config, seal_put(30, PivPut, [{uri_path, <<"acl/x">>}],
                                      <<"v">>)),
    ?assertEqual({response, 2, 4}, coap_codec:code(Write)),
    ok = application:set_env(broker_security, acl,
                             [#{effect => deny, principal => ?USER,
                                action => subscribe, pattern => <<"acl/#">>}]),
    Piv = <<31>>,
    Denied = exchange(Config, seal_get(31, Piv, [{uri_path, <<"acl/x">>}])),
    %% The reply is protected (the context is verified), so the 4.03 is Inner.
    ?assertEqual({response, 4, 3}, maps:get(code, open_response(Denied, Piv))).

revoked_principal_is_refused(Config) ->
    ok = broker_security:revoke(?USER, undefined),
    try
        Response = exchange(Config, seal_get(40, <<40>>,
                                             [{uri_path, <<"x">>}])),
        ?assertEqual({response, 4, 1}, coap_codec:code(Response)),
        ?assertEqual(<<>>, coap_codec:payload(Response))
    after
        ok = broker_security:clear_revocation(?USER)
    end.

tampered_tag_is_unauthorized(Config) ->
    Outer = seal_get(50, <<50>>, [{uri_path, <<"x">>}]),
    Ct = coap_codec:payload(Outer),
    <<Head:(byte_size(Ct) - 1)/binary, Last>> = Ct,
    Broken = Outer#{payload => <<Head/binary, (Last bxor 16#ff)>>},
    Response = exchange(Config, Broken),
    ?assertEqual({response, 4, 1}, coap_codec:code(Response)).

%% A forged datagram with a huge PIV must not move the replay window. If the
%% window advanced before the tag was checked, anyone able to guess the kid
%% could push the high-water mark towards 2^40 with one packet and every real
%% request would then be "outside the window" -- a permanent lockout. After the
%% failed forgery, a small, never-seen PIV must still be accepted.
forged_piv_does_not_advance_the_window(Config) ->
    Forged = seal_get(51, <<16#0f, 16#ff, 16#ff, 16#ff>>, [{uri_path, <<"x">>}]),
    Ct = coap_codec:payload(Forged),
    <<Head:(byte_size(Ct) - 1)/binary, Last>> = Ct,
    Broken = Forged#{payload => <<Head/binary, (Last bxor 16#ff)>>},
    ?assertEqual({response, 4, 1}, coap_codec:code(exchange(Config, Broken))),
    %% PIV 3 is far below the forged 268M: only an unchanged window accepts it.
    Response = exchange(Config, seal_get(52, <<3>>, [{uri_path, <<"x">>}])),
    ?assertEqual({response, 2, 4}, coap_codec:code(Response)).

%% Inner Block-wise is a critical option: this v1 cannot honour it, so it must
%% say 4.02 rather than silently read the whole body (spec §7).
inner_block2_is_bad_option(Config) ->
    Response = exchange(Config, seal_get(60, <<60>>,
                                         [{uri_path, <<"x">>},
                                          {block2, coap_codec:block_value(0, false, 64)}])),
    ?assertEqual({response, 4, 2}, coap_codec:code(Response)).

%% Observe is elective, so it is ignored instead of refused: the reply is a
%% normal protected 2.05 with no Observe option, and no relationship is minted
%% (ADR-037 D3).
inner_observe_is_ignored(Config) ->
    Piv = <<70>>,
    Outer = seal_get(70, Piv, [{uri_path, <<".well-known/core">>},
                                      {observe, 0}]),
    Response = exchange(Config, Outer),
    ?assertEqual({response, 2, 4}, coap_codec:code(Response)),
    Inner = open_response(Response, Piv),
    ?assertEqual({response, 2, 5}, maps:get(code, Inner)),
    ?assertEqual(undefined, option_value(observe, maps:get(options, Inner))).

%% Proxying is a v1 non-goal. `Proxy-Uri' is Class U, so it rides in the outer
%% message beside the OSCORE option; the listener must refuse it.
outer_proxy_uri_is_bad_option(Config) ->
    Response = exchange(Config, seal_get(80, <<80>>,
                                         [{proxy_uri, <<"coap://example/x">>}])),
    ?assertEqual({response, 4, 2}, coap_codec:code(Response)).

%%%_* Client ----------------------------------------------------------------

server_ctx() ->
    {ok, Ctx} = coap_oscore_context:from_map(?SERVER_CTX),
    Ctx.

%% The client's key schedule is the server's with Sender/Recipient swapped.
client_ctx() ->
    {ok, Ctx} = coap_oscore_context:from_map(?CLIENT_CTX),
    Ctx.

seal_get(Id, Piv, Options) ->
    seal_request(con, get, Id, Piv, Options, <<>>).

seal_put(Id, Piv, Options, Payload) ->
    seal_request(con, put, Id, Piv, Options, Payload).

seal_request(Type, Method, Id, Piv, Options, Payload) ->
    Req = (coap_codec:request(Type, Method, Id, Options))#{payload => Payload},
    coap_oscore:seal(Req, maps:put(piv, Piv, client_ctx())).

%% A response is protected iff the OSCORE option is present (empty on a
%% response). Opening needs the request's (kid, PIV), which the client owns.
open_response(#{payload := Ct} = Response, Piv) ->
    case coap_codec:option(oscore, Response) of
        undefined ->
            #{code => coap_codec:code(Response),
              options => coap_codec:options(Response),
              payload => Ct};
        <<>> ->
            Client = client_ctx(),
            Params = #{piv => Piv, kid => coap_oscore_context:local_id(Client)},
            {ok, Inner} = coap_oscore:unprotect(Response, Params, Client),
            Inner
    end.

option_value(Name, Options) ->
    case [V || {N, V} <- Options, N =:= Name] of
        [V | _] -> V;
        [] -> undefined
    end.

plain_get(Id, Options, Payload) ->
    (coap_codec:request(con, get, Id, Options))#{payload => Payload}.

exchange(Config, Msg) ->
    Port = ?config(port, Config),
    S = open(),
    ok = gen_udp:send(S, ?HOST, Port, coap_codec:encode(Msg)),
    Result = recv(S),
    close(S),
    Result.

open() ->
    {ok, S} = gen_udp:open(0, [binary, {active, false}]),
    S.

close(S) ->
    gen_udp:close(S).

recv(S) ->
    case recv_raw(S) of
        {ok, Bin} ->
            {ok, Msg} = coap_codec:decode(Bin),
            Msg;
        {error, _} = Error ->
            Error
    end.

recv_raw(S) ->
    case gen_udp:recv(S, 0, ?POLL_BUDGET_MS) of
        {ok, {_IP, _Port, Bin}} -> {ok, Bin};
        {error, timeout} -> {error, timeout}
    end.

%%%_* Boilerplate -----------------------------------------------------------

listener_port() ->
    case [Pid || {Id, Pid, worker, _} <- supervisor:which_children(
                                                 broker_proto_coap_sup),
                  element(1, Id) =:= coap_listener] of
        [Pid | _] -> {ok, Port} = coap_listener:port(Pid), Port;
        [] -> exit(no_listener)
    end.

stop_all() ->
    _ = application:stop(broker_proto_coap),
    _ = application:stop(broker_retain),
    _ = application:stop(broker_security),
    _ = application:stop(broker_event),
    _ = application:stop(broker_subscription),
    _ = application:stop(broker_queue),
    _ = application:stop(broker_router),
    _ = application:stop(broker_storage),
    cleanup_writers(),
    ok.

cleanup_writers() ->
    case whereis(broker_storage_wal_sup) of
        undefined ->
            ok;
        _Sup ->
            lists:foreach(
              fun({Id, _Child, _Type, _Modules}) ->
                      _ = supervisor:terminate_child(broker_storage_wal_sup, Id),
                      ok = supervisor:delete_child(broker_storage_wal_sup, Id)
              end, supervisor:which_children(broker_storage_wal_sup))
    end.

create_partitions() ->
    lists:foreach(
      fun(P) ->
              case broker_queue:create_partition(P) of
                  ok -> ok;
                  {error, {already_exists, P}} -> ok;
                  {error, Other} -> exit({create_partition, P, Other})
              end
      end, broker_queue:partition_ids()).