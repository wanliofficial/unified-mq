%% @doc Boot a UnifiedMQ node whose only listener is CoAP over DTLS in
%% certificate / mTLS mode, on an ephemeral UDP port, print the real port, then
%% block until killed.
%%
%% `libcoap_cert_compat.py' generates a throwaway CA, a server certificate and
%% several client certificates, starts this node with `TLS_CERT' / `TLS_KEY' /
%% `TLS_CA' pointing at them, reads the `PORT' line, drives libcoap's real
%% `coap-client' binary against it, then terminates the node.
%%
%% This mirrors `coap_dtls_cert_SUITE init_per_testcase' -- same env, same
%% `port => 0' ephemeral binding, same `coap_listener:port/1' readback -- so the
%% third-party run exercises the identical boot path the CT suite does. Only
%% `broker_proto_coap' starts: there is no MQTT/WS/HTTP listener, so a passing
%% case cannot have accidentally gone over another protocol.
%%
%% The certificate material is the shared `broker_security.tls' block (the same
%% one MQTT/WSS read), not a CoAP-only setting: that reuse is the point of
%% S11-D. `verify => verify_peer' + `fail_if_no_peer_cert => true' is the
%% forced-mTLS posture an operator gets by writing those two knobs.
-module(coap_dtls_cert_broker_boot).
-export([run/0]).

-define(USER, <<"lc-dev">>).

run() ->
    DataDir = os:getenv("BROKER_DATA_DIR", default_data_dir()),
    Cert = os:getenv("TLS_CERT"),
    Key = os:getenv("TLS_KEY"),
    Ca = os:getenv("TLS_CA"),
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
    %% The TLS block is the MQTT/WSS one: one certificate, one CA, one posture.
    ok = application:set_env(broker_security, tls,
                             #{enabled => true,
                               certfile => Cert,
                               keyfile => Key,
                               cacertfile => Ca,
                               verify => verify_peer,
                               fail_if_no_peer_cert => true}),
    %% One device whose username is the subject CN its client cert carries; the
    %% empty ACL means the only thing between the wire and the resource is the
    %% handshake, which is what this harness measures.
    ok = application:set_env(broker_security, users,
                             [{?USER, #{password => <<"unused">>,
                                        tenant_id => <<"lc">>}}]),
    ok = application:set_env(broker_security, acl, allow),
    ok = application:set_env(broker_security, require_auth, []),
    %% auto = the default: certificate material present -> cert/mTLS.
    ok = application:set_env(broker_security, coaps, #{credential_mode => auto}),
    ok = application:set_env(broker_proto_coap, enabled, true),
    ok = application:set_env(broker_proto_coap, listeners,
                             [#{port => 0, transport => dtls}]),
    ok = application:set_env(broker_proto_coap, resources, []),
    case application:ensure_all_started(broker_storage) of
        {ok, _} -> ok;
        {error, StartErr} ->
            io:format("START-ERROR ~p~n", [StartErr]),
            halt(1)
    end,
    create_partitions(),
    case application:ensure_all_started(broker_proto_coap) of
        {ok, _} -> ok;
        {error, CoapErr} ->
            io:format("START-ERROR ~p~n", [CoapErr]),
            halt(1)
    end,
    Port = listener_port(),
    ok = io:format("PORT ~p~n", [Port]),
    ok = io:format("CN ~s~n", [?USER]),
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

%% The single DTLS listener this node starts.
listener_port() ->
    [Pid | _] = [P || {_, P, _, _} <- supervisor:which_children(
                                    broker_proto_coap_sup), is_pid(P)],
    {ok, Port} = coap_listener:port(Pid),
    Port.

default_data_dir() ->
    filename:join(["/tmp", "unifiedmq-coap-dtls-cert-compat"]).

block_forever() ->
    receive
        stop -> ok
    after infinity ->
            ok
    end.
