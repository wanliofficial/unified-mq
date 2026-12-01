%% @doc CoAP over DTLS certificate / mTLS (S11-D).
%%
%% Real DTLS 1.2 handshakes with real X.509 certificates generated at suite
%% start (openssl, into /tmp; nothing checked in, no self-signed shipped
%% config). Proves the cert path: the verified client certificate's subject CN
%% is the principal, looked up in the same `users' table PSK uses, so ACL and
%% tenant isolation behave identically.
%%
%% The suite runs true mutual TLS: the server verifies the client chain
%% (`verify_peer' + `cacertfile'), and the client verifies the server
%% (`verify_peer' + SNI). The fixture therefore writes explicit SAN/EKU
%% extension files -- `openssl x509 -req' does NOT copy CSR extensions, so
%% leaving them implicit would make the client's hostname check fail.
-module(coap_dtls_cert_SUITE).

-compile([export_all, nowarn_export_all]).

-include_lib("common_test/include/ct.hrl").
-include_lib("stdlib/include/assert.hrl").

-define(N, 2).
-define(HOST, {127, 0, 0, 1}).
-define(POLL_BUDGET_MS, 5000).
-define(OK, {response, 2, 4}).
-define(CONTENT, {response, 2, 5}).
-define(PSK_LABEL, <<"unifiedmq-coaps-psk">>).
-define(DEFAULT_REALM, <<"unifiedmq">>).

all() ->
    [mtls_accept_cn_is_principal,
     mtls_rejects_client_without_cert,
     mtls_rejects_unknown_cn,
     acl_denies_on_cert,
     acl_allows_on_cert,
     tenant_isolation_on_cert,
     verify_none_is_encryption_only,
     psk_still_works_when_cert_disabled].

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
    {ok, _} = application:ensure_all_started(ssl),
    Certs = make_certs(),
    [{certs, Certs} | Config].

end_per_suite(Config) ->
    _ = file:del_dir_r(filename:join(["/tmp/opencode", "coap_dtls_cert"])),
    Config.

init_per_testcase(Case, Config0) ->
    stop_all(),
    Saved = #{tls => env(broker_security, tls),
              acl => env(broker_security, acl),
              users => env(broker_security, users),
              coaps => env(broker_security, coaps)},
    Certs = ?config(certs, Config0),
    DataDir = filename:join([?config(priv_dir, Config0), atom_to_list(Case), "data"]),
    ok = filelib:ensure_dir(filename:join([DataDir, "x"])),
    ok = application:set_env(broker_storage, backend, broker_storage_wal),
    ok = application:set_env(broker_storage, data_dir, DataDir),
    ok = application:set_env(broker_storage, wal, #{require_durable_fs => false}),
    ok = application:set_env(broker_queue, partitions, ?N),
    ok = application:set_env(broker_router, partitions, ?N),
    ok = application:set_env(broker_subscription, data_dir, DataDir),
    ok = application:set_env(broker_retain, data_dir, DataDir),
    %% Two devices with distinct tenants, so the ACL and tenant cases have real
    %% principals to distinguish. The password is the ONLY secret: the PSK is
    %% derived from it (the cert cases ignore it).
    ok = application:set_env(broker_security, users,
                             [{<<"device-01">>, #{password => <<"secret-01">>,
                                                  tenant_id => <<"t1">>}},
                              {<<"tenant-b">>, #{password => <<"secret-b">>,
                                                 tenant_id => <<"t2">>}}]),
    ok = application:set_env(broker_security, acl, allow),
    ok = application:set_env(broker_security, require_auth, []),
    ok = application:set_env(broker_security, coaps,
                             #{realm => ?DEFAULT_REALM, credential_mode => auto}),
    ok = application:set_env(broker_security, limits,
                             #{max_connections => infinity}),
    ok = application:set_env(broker_proto_coap, enabled, true),
    ok = application:set_env(broker_proto_coap, listeners,
                             [#{port => 0, transport => dtls}]),
    ok = application:set_env(broker_proto_coap, resources, []),
    ok = case_env(Case, Certs),
    {ok, _} = application:ensure_all_started(broker_storage),
    ok = create_partitions(),
    {ok, _} = application:ensure_all_started(broker_proto_coap),
    [{port, listener_port()}, {saved_env, Saved} | Config0].

end_per_testcase(_Case, Config) ->
    stop_all(),
    restore_env(?config(saved_env, Config)),
    ok.

%% Per-case TLS config. The default is mTLS (verify_peer + require a client
%% cert); the encryption-only and PSK cases override.
case_env(verify_none_is_encryption_only, #{server_cert := C, server_key := K}) ->
    application:set_env(broker_security, tls,
                        #{enabled => true, certfile => C, keyfile => K,
                          verify => verify_none});
case_env(psk_still_works_when_cert_disabled, _Certs) ->
    application:set_env(broker_security, tls, #{enabled => false});
case_env(_Case, #{server_cert := C, server_key := K, ca := Ca}) ->
    application:set_env(broker_security, tls,
                        #{enabled => true, certfile => C, keyfile => K,
                          cacertfile => Ca, verify => verify_peer,
                          fail_if_no_peer_cert => true}).

env(App, Key) -> application:get_env(App, Key, undefined).

restore_env(#{tls := Tls, acl := Acl, users := Users, coaps := Coaps}) ->
    set_or_unset(broker_security, tls, Tls),
    set_or_unset(broker_security, acl, Acl),
    set_or_unset(broker_security, users, Users),
    set_or_unset(broker_security, coaps, Coaps),
    ok.

%% Restoring has to UNSET keys that were not set before, not skip them. This
%% suite is the only one that puts a `tls' map in `broker_security''s env, and
%% that map names certificate files in a directory `end_per_suite' deletes --
%% leaving it behind makes every later app fail to start with
%% `{tls_missing_file, ...}' (measured: a full `rebar3 ct' run collapsed to
%% hundreds of failures/skips when this helper swallowed `undefined').
set_or_unset(App, Key, undefined) -> application:unset_env(App, Key);
set_or_unset(App, Key, Value) -> application:set_env(App, Key, Value).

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

%%%_* Certificate fixture (openssl, ephemeral) -------------------------------

make_certs() ->
    Dir = filename:join(["/tmp/opencode", "coap_dtls_cert"]),
    _ = file:del_dir_r(Dir),
    ok = filelib:ensure_dir(filename:join(Dir, "x")),
    Ca = filename:join(Dir, "ca.crt"),
    CaKey = filename:join(Dir, "ca.key"),
    SrvCrt = filename:join(Dir, "server.crt"),
    SrvKey = filename:join(Dir, "server.key"),
    SrvCsr = filename:join(Dir, "server.csr"),
    SrvExt = filename:join(Dir, "server.ext"),
    ok = file:write_file(SrvExt,
                         "basicConstraints=CA:FALSE\n"
                         "subjectAltName=DNS:localhost,IP:127.0.0.1\n"
                         "extendedKeyUsage=serverAuth\n"),
    %% CA.
    run_openssl(["req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1",
                 "-subj", "/CN=UnifiedMQ CoAP Cert Test CA",
                 "-addext", "basicConstraints=critical,CA:TRUE",
                 "-keyout", CaKey, "-out", Ca]),
    %% Server cert: localhost SANs + serverAuth EKU, signed by the CA. The
    %% explicit `-extfile' is what guarantees the SAN is present.
    run_openssl(["req", "-newkey", "rsa:2048", "-nodes", "-subj", "/CN=localhost",
                 "-keyout", SrvKey, "-out", SrvCsr]),
    run_openssl(["x509", "-req", "-in", SrvCsr, "-CA", Ca, "-CAkey", CaKey,
                 "-CAcreateserial", "-days", "1", "-extfile", SrvExt,
                 "-out", SrvCrt]),
    Clients = maps:from_list(
                [{CN, client_cert(Dir, CN, Ca, CaKey)}
                 || CN <- [<<"device-01">>, <<"tenant-b">>, <<"unknown">>]]),
    #{ca => Ca, server_cert => SrvCrt, server_key => SrvKey, clients => Clients}.

client_cert(Dir, CN, Ca, CaKey) ->
    Base = integer_to_list(erlang:phash2(CN)),
    Crt = filename:join(Dir, Base ++ ".crt"),
    Key = filename:join(Dir, Base ++ ".key"),
    Csr = filename:join(Dir, Base ++ ".csr"),
    Ext = filename:join(Dir, Base ++ ".ext"),
    ok = file:write_file(Ext,
                         "basicConstraints=CA:FALSE\n"
                         "extendedKeyUsage=clientAuth\n"),
    run_openssl(["req", "-newkey", "rsa:2048", "-nodes",
                 "-subj", "/CN=" ++ binary_to_list(CN),
                 "-keyout", Key, "-out", Csr]),
    run_openssl(["x509", "-req", "-in", Csr, "-CA", Ca, "-CAkey", CaKey,
                 "-CAcreateserial", "-days", "1", "-extfile", Ext,
                 "-out", Crt]),
    {Crt, Key}.

run_openssl(Args) ->
    Cmd = "openssl " ++ lists:flatten(
            string:join(lists:map(fun quote/1, Args), " ") ++ " 2>/dev/null"),
    _ = os:cmd(Cmd),
    ok.

quote(A) -> "\"" ++ A ++ "\"".

%%%_* Clients ----------------------------------------------------------------

connect_cert(CN, #{ca := Ca, clients := Clients}, Port) ->
    {Crt, Key} = maps:get(CN, Clients),
    Opts = [{protocol, dtls},
            {certfile, Crt}, {keyfile, Key},
            {cacertfile, Ca},
            {verify, verify_peer},
            {server_name_indication, "localhost"},
            {ciphers, cert_client_suites()},
            {reuseaddr, true}, {mode, binary}, {active, false}],
    ssl:connect(?HOST, Port, Opts, ?POLL_BUDGET_MS).

connect_nocert(Port) ->
    Opts = [{protocol, dtls},
            {verify, verify_none},
            {ciphers, cert_client_suites()},
            {reuseaddr, true}, {mode, binary}, {active, false}],
    ssl:connect(?HOST, Port, Opts, ?POLL_BUDGET_MS).

connect_psk(Identity, Password, Port) ->
    Psk = crypto:hash(sha256, [?PSK_LABEL, 0, Identity, 0, ?DEFAULT_REALM, 0,
                               Password]),
    Opts = [{protocol, dtls},
            {psk_identity, binary_to_list(Identity)},
            {ciphers, psk_suites()},
            {user_lookup_fun, {fun(_, _, _) -> {ok, Psk} end, undefined}},
            {verify, verify_none},
            {reuseaddr, true}, {mode, binary}, {active, false}],
    ssl:connect(?HOST, Port, Opts, ?POLL_BUDGET_MS).

cert_client_suites() ->
    [S || S <- ssl:cipher_suites(all, 'dtlsv1.2'),
          lists:member(maps:get(key_exchange, S, none), [ecdhe_ecdsa, ecdhe_rsa]),
          lists:member(maps:get(cipher, S, none),
                       [aes_128_gcm, aes_256_gcm, chacha20_poly1305])].

psk_suites() ->
    [S || S <- ssl:cipher_suites(anonymous, 'dtlsv1.2'),
          lists:member(maps:get(key_exchange, S, none), [psk, dhe_psk, ecdhe_psk]),
          lists:member(maps:get(cipher, S, none),
                       [aes_128_gcm, aes_256_gcm, aes_128_ccm, aes_256_ccm,
                        aes_128_ccm_8, aes_256_ccm_8])].

close(S) ->
    _ = ssl:close(S),
    ok.

send(S, Msg) ->
    ok = ssl:send(S, coap_codec:encode(Msg)).

%% A probe for a socket that is expected to be CLOSED: admission is refused
%% after the TLS handshake and the acceptor then closes the socket, so the close
%% races our next `ssl:send' -- either the write or the read observing it proves
%% the peer was refused; data coming back proves it was not.
probe_closed(S) ->
    case ssl:send(S, <<>>) of
        ok -> recv(S, ?POLL_BUDGET_MS);
        {error, closed} -> closed;
        {error, _Other} -> closed
    end.

recv(S) ->
    recv(S, ?POLL_BUDGET_MS).

recv(S, Timeout) ->
    case ssl:recv(S, 0, Timeout) of
        {ok, Bin} ->
            {ok, Msg} = coap_codec:decode(Bin),
            Msg;
        {error, timeout} ->
            timeout;
        {error, closed} ->
            closed
    end.

expect(S, Type, Code) ->
    Deadline = erlang:monotonic_time(millisecond) + ?POLL_BUDGET_MS,
    expect(S, Type, Code, Deadline).

expect(S, Type, Code, Deadline) ->
    Left = Deadline - erlang:monotonic_time(millisecond),
    case Left > 0 andalso recv(S, Left) of
        timeout -> exit({timeout_waiting_for, Type, Code});
        closed -> exit({socket_closed_waiting_for, Type, Code});
        false -> exit({timeout_waiting_for, Type, Code});
        #{type := Type, code := Code} = Msg -> Msg;
        _Other -> expect(S, Type, Code, Deadline)
    end.

request(Type, Method, Id, Options) ->
    coap_codec:request(Type, Method, Id, Options).

request(Type, Method, Id, Options, Payload) ->
    (coap_codec:request(Type, Method, Id, Options))#{payload => Payload}.

rule(Effect, Principal, Action, Pattern) ->
    #{effect => Effect, principal => Principal,
      action => Action, pattern => Pattern}.

retained_tenant(Destination) ->
    {ok, Msg} = broker_retain:lookup(Destination),
    %% `#broker_message.tenant_id' (element 3: tag, message_id, tenant_id).
    element(3, Msg).

%%%_* Cases ------------------------------------------------------------------

%% The base capability: a client with a CA-signed certificate whose CN is in the
%% users table completes the handshake, and the write is stamped with that CN's
%% tenant (t1) -- proving the CN became the principal exactly as the PSK identity
%% does.
mtls_accept_cn_is_principal(Config) ->
    Port = ?config(port, Config),
    Certs = ?config(certs, Config),
    {ok, S} = connect_cert(<<"device-01">>, Certs, Port),
    send(S, request(con, put, 1, [{uri_path, <<"mtls/a">>}], <<"v">>)),
    #{code := ?OK} = expect(S, ack, ?OK),
    send(S, request(con, get, 2, [{uri_path, <<"mtls/a">>}])),
    #{code := ?CONTENT, payload := <<"v">>} = expect(S, ack, ?CONTENT),
    ?assertEqual(<<"t1">>, retained_tenant(<<"mtls/a">>)),
    close(S).

%% fail_if_no_peer_cert => true: a client that presents no certificate is
%% refused at the TLS layer, so connect itself fails.
mtls_rejects_client_without_cert(Config) ->
    Port = ?config(port, Config),
    ?assertMatch({error, _}, connect_nocert(Port)).

%% The certificate chains to the CA, so the handshake completes -- but the CN is
%% not a username, so admission refuses it and the acceptor closes the socket.
mtls_rejects_unknown_cn(Config) ->
    Port = ?config(port, Config),
    Certs = ?config(certs, Config),
    {ok, S} = connect_cert(<<"unknown">>, Certs, Port),
    ?assertEqual(closed, probe_closed(S)),
    close(S).

acl_denies_on_cert(Config) ->
    Port = ?config(port, Config),
    Certs = ?config(certs, Config),
    ok = application:set_env(broker_security, acl,
                             [rule(deny, <<"device-01">>, <<"*">>, <<"secret/#">>)]),
    {ok, S} = connect_cert(<<"device-01">>, Certs, Port),
    send(S, request(con, get, 30, [{uri_path, <<"secret/plans">>}])),
    #{code := {response, 4, 3}} = expect(S, ack, {response, 4, 3}),
    close(S).

%% The positive control for the case above: without it, a listener that refused
%% every request would pass the deny case and look correct.
acl_allows_on_cert(Config) ->
    Port = ?config(port, Config),
    Certs = ?config(certs, Config),
    ok = application:set_env(broker_security, acl,
                             [rule(allow, <<"device-01">>, <<"*">>, <<"pub/#">>)]),
    {ok, S} = connect_cert(<<"device-01">>, Certs, Port),
    send(S, request(con, put, 31, [{uri_path, <<"pub/x">>}], <<"v">>)),
    #{code := ?OK} = expect(S, ack, ?OK),
    send(S, request(con, get, 32, [{uri_path, <<"pub/x">>}])),
    #{code := ?CONTENT, payload := <<"v">>} = expect(S, ack, ?CONTENT),
    %% And a destination outside the grant is still forbidden.
    send(S, request(con, get, 33, [{uri_path, <<"other/x">>}])),
    #{code := {response, 4, 3}} = expect(S, ack, {response, 4, 3}),
    close(S).

%% Each write is stamped with its own cert's tenant, as recorded by the retain
%% store -- the ACL/tenant story is identical to PSK.
tenant_isolation_on_cert(Config) ->
    Port = ?config(port, Config),
    Certs = ?config(certs, Config),
    ok = application:set_env(broker_security, acl, allow),
    {ok, A} = connect_cert(<<"device-01">>, Certs, Port),
    send(A, request(con, put, 40, [{uri_path, <<"shared/x">>}], <<"from-t1">>)),
    #{code := ?OK} = expect(A, ack, ?OK),
    {ok, B} = connect_cert(<<"tenant-b">>, Certs, Port),
    send(B, request(con, put, 41, [{uri_path, <<"shared/y">>}], <<"from-t2">>)),
    #{code := ?OK} = expect(B, ack, ?OK),
    ?assertEqual(<<"t1">>, retained_tenant(<<"shared/x">>)),
    ?assertEqual(<<"t2">>, retained_tenant(<<"shared/y">>)),
    close(A),
    close(B).

%% verify_none is encryption-only: no client certificate is requested, so the
%% session has no identity and the write lands in the default tenant (t0) exactly
%% like plain UDP.
verify_none_is_encryption_only(Config) ->
    Port = ?config(port, Config),
    {ok, S} = connect_nocert(Port),
    send(S, request(con, put, 50, [{uri_path, <<"vnone/x">>}], <<"v">>)),
    #{code := ?OK} = expect(S, ack, ?OK),
    ?assertEqual(<<"t0">>, retained_tenant(<<"vnone/x">>)),
    close(S).

%% tls disabled -> PSK path, unchanged. This is the backward-compatibility
%% guarantee: an operator who never enabled TLS gets exactly the S11-C behaviour.
psk_still_works_when_cert_disabled(Config) ->
    Port = ?config(port, Config),
    {ok, S} = connect_psk(<<"device-01">>, <<"secret-01">>, Port),
    send(S, request(con, put, 60, [{uri_path, <<"psk/a">>}], <<"v">>)),
    #{code := ?OK} = expect(S, ack, ?OK),
    ?assertEqual(<<"t1">>, retained_tenant(<<"psk/a">>)),
    close(S).
