%% @doc ADR-049 D5: JWKS fetch, caching, rotation, rate limiting and the
%% end-to-end `authenticate_conn({token, JWT})' path.
%%
%% A tiny in-suite HTTP/1.1 server stands in for the IdP: every case can
%% switch the response (body / status / content-type) and observe how many
%% times the cache actually fetched. The end-to-end cases push a real token
%% through `broker_security', so the static-token-first rule, revocation and
%% the "disabled means no network" guarantee are exercised on the real code
%% path rather than a stub.
-module(broker_security_jwks_SUITE).

-compile([export_all, nowarn_export_all]).

-include_lib("stdlib/include/assert.hrl").
-include_lib("public_key/include/public_key.hrl").

-define(ISS, <<"https://idp.example">>).
-define(AUD, <<"unifiedmq">>).
-define(TAB, broker_security_jwks_test).

%%%_* CT plumbing ----------------------------------------------------------

all() ->
    [fetch_then_cache_hit,
     ttl_zero_refetches_every_call,
     unknown_kid_triggers_one_refresh,
     refresh_min_interval_blocks_rapid_refresh,
     reset_clears_cache,
     allow_http_default_is_closed,
     invalid_scheme_is_rejected,
     unknown_issuer_never_fetches,
     non_200_is_unavailable,
     bad_json_is_unavailable,
     bad_content_type_is_unavailable,
     oversize_body_is_unavailable,
     stale_grace_keeps_old_keys,
     beyond_grace_fails_closed,
     authenticate_accepts_valid_jwt,
     authenticate_rejects_revoked_sub,
     authenticate_disabled_touches_no_network,
     authenticate_rejects_missing_tenant].

init_per_suite(Config) ->
    Priv = public_key:generate_key({rsa, 2048, 65537}),
    [{rsa_priv, Priv} | Config].

end_per_suite(_Config) ->
    ok.

init_per_testcase(_Case, Config) ->
    Saved = #{jwt => application:get_env(broker_security, jwt),
              jwks => application:get_env(broker_security, jwks)},
    _ = application:ensure_all_started(inets),
    {ok, LSock} = gen_tcp:listen(
                    0, [binary, {active, false}, {reuseaddr, true},
                        {ip, {127, 0, 0, 1}}, {packet, raw}]),
    {ok, Port} = inet:port(LSock),
    _ = ets:whereis(?TAB) =/= undefined andalso ets:delete(?TAB),
    _ = ets:new(?TAB, [named_table, public, set]),
    ets:insert(?TAB, [{requests, 0}, {mode, {body, <<"{\"keys\":[]}">>}}]),
    Srv = spawn_link(fun() -> accept_loop(LSock) end),
    Jwks = start_jwks(),
    _ = broker_security_jwks:reset(),
    [{saved_env, Saved}, {lsock, LSock}, {port, Port}, {srv, Srv},
     {jwks, Jwks} | Config].

end_per_testcase(_Case, Config) ->
    stop_server(Config),
    stop_jwks(proplists:get_value(jwks, Config)),
    restore_env(proplists:get_value(saved_env, Config)),
    ok.

%%%_* Cache behaviour -----------------------------------------------------

fetch_then_cache_hit(Config) ->
    serve_jwks(Config, [jwk(<<"k1">>, priv(Config))]),
    configure(Config, #{}),
    ?assertMatch({ok, [_]}, keys(<<"k1">>)),
    ?assertEqual(1, requests()),
    ?assertMatch({ok, [_]}, keys(<<"k1">>)),
    ?assertEqual(1, requests()).

ttl_zero_refetches_every_call(Config) ->
    serve_jwks(Config, [jwk(<<"k1">>, priv(Config))]),
    configure(Config, #{ttl_s => 0}),
    ?assertMatch({ok, [_]}, keys(<<"k1">>)),
    ?assertMatch({ok, [_]}, keys(<<"k1">>)),
    ?assertEqual(2, requests()).

unknown_kid_triggers_one_refresh(Config) ->
    Priv = priv(Config),
    K1 = jwk(<<"k1">>, Priv),
    K2 = jwk(<<"k2">>, Priv),
    serve_jwks(Config, [K1]),
    configure(Config, #{refresh_min_interval_s => 0}),
    ?assertMatch({ok, [_]}, keys(<<"k1">>)),
    ?assertEqual(1, requests()),
    %% Rotate: k2 appears. The first lookup for it must refetch, the next must
    %% hit the refreshed cache.
    serve_jwks(Config, [K1, K2]),
    ?assertMatch({ok, [_]}, keys(<<"k2">>)),
    ?assertEqual(2, requests()),
    ?assertMatch({ok, [_]}, keys(<<"k2">>)),
    ?assertEqual(2, requests()).

refresh_min_interval_blocks_rapid_refresh(Config) ->
    Priv = priv(Config),
    K1 = jwk(<<"k1">>, Priv),
    K2 = jwk(<<"k2">>, Priv),
    serve_jwks(Config, [K1]),
    configure(Config, #{refresh_min_interval_s => 60}),
    ?assertMatch({ok, [_]}, keys(<<"k1">>)),
    ?assertEqual(1, requests()),
    serve_jwks(Config, [K1, K2]),
    ?assertEqual({error, jwt_unknown_kid}, keys(<<"k2">>)),
    ?assertEqual(1, requests()).

reset_clears_cache(Config) ->
    serve_jwks(Config, [jwk(<<"k1">>, priv(Config))]),
    configure(Config, #{}),
    ?assertMatch({ok, [_]}, keys(<<"k1">>)),
    ?assertEqual(1, requests()),
    ok = broker_security_jwks:reset(),
    ?assertMatch({ok, [_]}, keys(<<"k1">>)),
    ?assertEqual(2, requests()).

%%%_* Fetch failure modes -------------------------------------------------

allow_http_default_is_closed(Config) ->
    serve_jwks(Config, [jwk(<<"k1">>, priv(Config))]),
    %% allow_http is false by default; the fetch must be refused before any
    %% connection is made.
    application:set_env(broker_security, jwt, jwt_config(Config, #{})),
    application:set_env(broker_security, jwks, #{}),
    ?assertEqual({error, jwks_unavailable}, keys(<<"k1">>)),
    ?assertEqual(0, requests()).

invalid_scheme_is_rejected(_Config) ->
    application:set_env(broker_security, jwt,
                        #{enabled => true,
                          issuers => [#{issuer => ?ISS,
                                        jwks_uri => <<"ftp://127.0.0.1/jwks">>,
                                        audience => ?AUD,
                                        algorithms => [<<"RS256">>]}]}),
    application:set_env(broker_security, jwks, #{allow_http => true}),
    ?assertEqual({error, jwks_unavailable}, keys(<<"k1">>)),
    ?assertEqual(0, requests()).

unknown_issuer_never_fetches(Config) ->
    serve_jwks(Config, [jwk(<<"k1">>, priv(Config))]),
    configure(Config, #{}),
    ?assertEqual({error, jwks_unavailable}, keys(<<"k1">>, <<"https://none.example">>)),
    ?assertEqual(0, requests()).

non_200_is_unavailable(Config) ->
    set_mode({status, 500}),
    configure(Config, #{}),
    ?assertEqual({error, jwks_unavailable}, keys(<<"k1">>)).

bad_json_is_unavailable(Config) ->
    set_mode({body, <<"not json at all">>}),
    configure(Config, #{}),
    ?assertEqual({error, jwks_unavailable}, keys(<<"k1">>)).

bad_content_type_is_unavailable(Config) ->
    Body = jwks_body([jwk(<<"k1">>, priv(Config))]),
    set_mode({raw, 200, "text/plain", Body}),
    configure(Config, #{}),
    ?assertEqual({error, jwks_unavailable}, keys(<<"k1">>)).

oversize_body_is_unavailable(Config) ->
    set_mode({body, binary:copy(<<"a">>, 200)}),
    configure(Config, #{max_bytes => 50}),
    ?assertEqual({error, jwks_unavailable}, keys(<<"k1">>)).

stale_grace_keeps_old_keys(Config) ->
    serve_jwks(Config, [jwk(<<"k1">>, priv(Config))]),
    configure(Config, #{ttl_s => 0, stale_grace_s => 60}),
    ?assertMatch({ok, [_]}, keys(<<"k1">>)),
    set_mode({status, 500}),
    ?assertMatch({ok, [_]}, keys(<<"k1">>)).

beyond_grace_fails_closed(Config) ->
    serve_jwks(Config, [jwk(<<"k1">>, priv(Config))]),
    configure(Config, #{ttl_s => 0, stale_grace_s => 0}),
    ?assertMatch({ok, [_]}, keys(<<"k1">>)),
    set_mode({status, 500}),
    timer:sleep(5),
    ?assertEqual({error, jwks_unavailable}, keys(<<"k1">>)).

%%%_* End-to-end through broker_security ----------------------------------

authenticate_accepts_valid_jwt(Config) ->
    Priv = priv(Config),
    serve_jwks(Config, [jwk(<<"k1">>, Priv)]),
    configure(Config, #{}),
    Token = token(valid_claims(), Priv),
    ?assertMatch({ok, #{principal := <<"alice">>, tenant_id := <<"t1">>}},
                 broker_security:authenticate_conn({token, Token})).

authenticate_rejects_revoked_sub(Config) ->
    Priv = priv(Config),
    serve_jwks(Config, [jwk(<<"k1">>, Priv)]),
    configure(Config, #{}),
    ok = broker_revocation:init(),
    ok = broker_revocation:revoke(<<"alice">>, undefined),
    try
        Token = token(valid_claims(), Priv),
        ?assertEqual({error, bad_username_or_password},
                     broker_security:authenticate_conn({token, Token}))
    after
        ok = broker_revocation:clear(<<"alice">>)
    end.

authenticate_disabled_touches_no_network(Config) ->
    Priv = priv(Config),
    serve_jwks(Config, [jwk(<<"k1">>, Priv)]),
    Cfg = jwt_config(Config, #{}),
    application:set_env(broker_security, jwt, Cfg#{enabled => false}),
    application:set_env(broker_security, jwks, #{allow_http => true}),
    Token = token(valid_claims(), Priv),
    ?assertEqual({error, bad_username_or_password},
                 broker_security:authenticate_conn({token, Token})),
    ?assertEqual(0, requests()).

authenticate_rejects_missing_tenant(Config) ->
    Priv = priv(Config),
    serve_jwks(Config, [jwk(<<"k1">>, Priv)]),
    configure(Config, #{}),
    Claims = maps:remove(<<"tenant_id">>, valid_claims()),
    ?assertEqual({error, bad_username_or_password},
                 broker_security:authenticate_conn({token, token(Claims, Priv)})).

%%%_* Token / key helpers -------------------------------------------------

valid_claims() ->
    #{<<"iss">> => ?ISS,
      <<"aud">> => ?AUD,
      <<"sub">> => <<"alice">>,
      <<"tenant_id">> => <<"t1">>,
      <<"exp">> => erlang:system_time(second) + 3600}.

token(Claims, Priv) ->
    Header = #{<<"alg">> => <<"RS256">>, <<"kid">> => <<"k1">>},
    H64 = b64u(iolist_to_binary(json:encode(Header))),
    P64 = b64u(iolist_to_binary(json:encode(Claims))),
    Input = <<H64/binary, ".", P64/binary>>,
    Sig = public_key:sign(Input, sha256, Priv),
    <<Input/binary, ".", (b64u(Sig))/binary>>.

jwk(Kid, Priv) ->
    #'RSAPrivateKey'{modulus = N, publicExponent = E} = Priv,
    #{<<"kty">> => <<"RSA">>, <<"n">> => b64u(binary:encode_unsigned(N)),
      <<"e">> => b64u(binary:encode_unsigned(E)), <<"kid">> => Kid,
      <<"use">> => <<"sig">>, <<"alg">> => <<"RS256">>}.

jwks_body(Jwks) ->
    iolist_to_binary(json:encode(#{<<"keys">> => Jwks})).

serve_jwks(Config, Jwks) ->
    set_mode({body, jwks_body(Jwks)}),
    _ = Config,
    ok.

priv(Config) ->
    proplists:get_value(rsa_priv, Config).

%%%_* Config --------------------------------------------------------------

configure(Config, JwksOpts) ->
    application:set_env(broker_security, jwt, jwt_config(Config, JwksOpts)),
    application:set_env(broker_security, jwks, maps:merge(#{allow_http => true}, JwksOpts)).

jwt_config(Config, _JwksOpts) ->
    Port = proplists:get_value(port, Config),
    Uri = list_to_binary("http://127.0.0.1:" ++ integer_to_list(Port) ++ "/jwks"),
    #{enabled => true,
      issuers => [#{issuer => ?ISS,
                    jwks_uri => Uri,
                    audience => ?AUD,
                    tenant_claim => <<"tenant_id">>,
                    algorithms => [<<"RS256">>]}]}.

keys(Kid) ->
    broker_security_jwks:keys(?ISS, Kid, <<"RS256">>).

keys(Kid, Issuer) ->
    broker_security_jwks:keys(Issuer, Kid, <<"RS256">>).

%%%_* HTTP stub server ----------------------------------------------------

accept_loop(LSock) ->
    case gen_tcp:accept(LSock) of
        {ok, Sock} ->
            _ = gen_tcp:recv(Sock, 0, 2000),
            ets:update_counter(?TAB, requests, 1),
            respond(Sock),
            _ = gen_tcp:close(Sock),
            accept_loop(LSock);
        {error, _} ->
            ok
    end.

respond(Sock) ->
    case mode() of
        {body, Body} -> send(Sock, 200, "application/json", Body);
        {status, Code} -> send(Sock, Code, "text/plain", <<"error">>);
        {raw, Code, CT, Body} -> send(Sock, Code, CT, Body)
    end.

send(Sock, Code, CT, Body) when is_binary(Body) ->
    Resp = ["HTTP/1.1 ", integer_to_list(Code), " ", reason(Code), "\r\n",
            "Content-Type: ", CT, "\r\n",
            "Content-Length: ", integer_to_list(byte_size(Body)), "\r\n",
            "Connection: close\r\n\r\n", Body],
    _ = gen_tcp:send(Sock, Resp),
    ok.

reason(200) -> "OK";
reason(500) -> "Internal Server Error";
reason(_) -> "Error".

mode() ->
    case ets:lookup(?TAB, mode) of
        [{mode, M}] -> M;
        [] -> {body, <<"{}">>}
    end.

set_mode(M) ->
    ets:insert(?TAB, {mode, M}),
    ok.

requests() ->
    case ets:lookup(?TAB, requests) of
        [{requests, N}] -> N;
        [] -> 0
    end.

stop_server(Config) ->
    case proplists:get_value(lsock, Config) of
        undefined -> ok;
        LSock ->
            _ = gen_tcp:close(LSock),
            case proplists:get_value(srv, Config) of
                undefined -> ok;
                Pid -> unlink(Pid)
            end
    end.

%%%_* Lifecycle helpers ---------------------------------------------------

start_jwks() ->
    case whereis(broker_security_jwks) of
        undefined ->
            {ok, Pid} = broker_security_jwks:start_link(),
            {started, Pid};
        Pid ->
            {existing, Pid}
    end.

stop_jwks({started, Pid}) ->
    unlink(Pid),
    _ = try gen_server:stop(Pid) of ok -> ok
        catch exit:_ -> ok
        end,
    ok;
stop_jwks(_) ->
    ok.

restore_env(Saved) when is_map(Saved) ->
    restore_one(jwt, maps:get(jwt, Saved)),
    restore_one(jwks, maps:get(jwks, Saved)),
    ok;
restore_env(_) ->
    ok.

restore_one(Key, undefined) ->
    application:unset_env(broker_security, Key),
    ok;
restore_one(Key, {ok, Value}) ->
    application:set_env(broker_security, Key, Value),
    ok.

b64u(Bin) ->
    Enc = base64:encode(Bin),
    NoPad = binary:replace(Enc, <<"=">>, <<>>, [global]),
    binary:replace(binary:replace(NoPad, <<"+">>, <<"-">>, [global]),
                   <<"/">>, <<"_">>, [global]).
