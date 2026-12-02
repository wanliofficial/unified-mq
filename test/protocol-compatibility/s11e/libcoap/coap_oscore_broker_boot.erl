%% @doc Boot a UnifiedMQ node whose only listener is a plain UDP CoAP port in
%% `oscore => required' posture, on an ephemeral port, print the port, then block
%% until killed.
%%
%% `libcoap_oscore_compat.py' launches this via `erl -pa <app ebins> -noshell -s',
%% reads the `PORT' line, drives libcoap's real `coap-client' (built with
%% `-DENABLE_OSCORE=ON') against it, then terminates the node. This mirrors
%% `coap_oscore_listener_SUITE init_per_suite' -- same env, same `port => 0'
%% ephemeral binding, same `oscore_replay_mode => memory' -- so the third-party
%% run exercises the identical boot path the CT suite does. Only
%% `broker_proto_coap' starts: no MQTT/DTLS/HTTP listener, so a passing case
%% cannot have gone over another protocol.
%%
%% There is no secret to print. Unlike DTLS-PSK (S11-C), where the key is derived
%% from a password at boot, OSCORE's `master_secret'/`master_salt' are configured
%% explicitly in both this node's `users' table and the harness's `oscore.conf'.
%% They are the same literals in both files; the harness writes the conf and this
%% module holds the matching context, so the key path under test is the shipped
%% `coap_oscore' codec fed by `broker_security', not a test shortcut.
-module(coap_oscore_broker_boot).
-export([run/0]).

%% The device identity and its OSCORE context. These MUST stay byte-identical to
%% the `oscore.conf' the harness writes (see libcoap_oscore_compat.py). The RIDs
%% are the RFC 8613 Appendix C.2 test vectors: the client sends as 02, the broker
%% (this context's `local_id') is 01.
-define(USER, <<"oscore-dev">>).
-define(CTX, #{master_secret => "0102030405060708090a0b0c0d0e0f10",
               master_salt => "9e7ca92223786340",
               id_context => "",
               local_id => "01",
               peer_id => "02",
               replay_window => 32}).

run() ->
    DataDir = os:getenv("BROKER_DATA_DIR", default_data_dir()),
    ok = filelib:ensure_dir(filename:join([DataDir, "x"])),
    lists:foreach(fun(A) -> _ = application:load(A) end,
                  [broker_storage, broker_router, broker_queue,
                   broker_subscription, broker_retain, broker_event,
                   broker_security, broker_proto_coap]),
    ok = application:set_env(broker_storage, backend, broker_storage_wal),
    ok = application:set_env(broker_storage, data_dir, DataDir),
    ok = application:set_env(broker_storage, wal, #{require_durable_fs => false}),
    ok = application:set_env(broker_queue, partitions, 2),
    ok = application:set_env(broker_router, partitions, 2),
    ok = application:set_env(broker_subscription, data_dir, DataDir),
    ok = application:set_env(broker_retain, data_dir, DataDir),
    ok = application:set_env(broker_event, policy, pass_through),
    %% One device with an explicit OSCORE context (ADR-037 D2): the same
    %% `users' table entry every other credential lives in. The empty ACL means
    %% the only thing standing between the wire and the resource is OSCORE.
    ok = application:set_env(broker_security, users,
                             [{?USER, #{oscore => ?CTX}}]),
    ok = application:set_env(broker_security, acl, allow),
    ok = application:set_env(broker_security, require_auth, []),
    ok = application:set_env(broker_proto_coap, enabled, true),
    ok = application:set_env(broker_proto_coap, oscore_replay_mode, memory),
    ok = application:set_env(broker_proto_coap, data_dir, DataDir),
    ok = application:set_env(broker_proto_coap, resources, []),
    ok = application:set_env(broker_proto_coap, listeners,
                             [#{port => 0, oscore => required}]),
    %% Storage first (its WAL wants the data dir), then partitions, then CoAP:
    %% the queue workers want pre-created partitions, and the listener wants the
    %% kernel up. `port => 0' keeps the OSCORE store in `memory' too (D5), so no
    %% durable window file is created for this harness run.
    {ok, _} = application:ensure_all_started(broker_storage),
    create_partitions(),
    {ok, _} = application:ensure_all_started(broker_proto_coap),
    Port = listener_port(),
    ok = io:format("PORT ~p~n", [Port]),
    ok = io:format("USER ~s~n", [?USER]),
    ok = io:format("READY~n", []),
    block_forever().

create_partitions() ->
    lists:foreach(
      fun(P) ->
              case broker_queue:create_partition(P) of
                  ok -> ok;
                  {error, {already_exists, P}} -> ok;
                  {error, Other} -> halt({create_partition, P, Other})
              end
      end, broker_queue:partition_ids()).

%% The single OSCORE-required listener this node starts.
listener_port() ->
    [Pid | _] = [P || {_, P, _, _} <- supervisor:which_children(
                                    broker_proto_coap_sup), is_pid(P)],
    {ok, Port} = coap_listener:port(Pid),
    Port.

default_data_dir() ->
    filename:join(["/tmp", "unifiedmq-coap-oscore-compat"]).

block_forever() ->
    receive
        stop -> ok
    after infinity ->
            ok
    end.
