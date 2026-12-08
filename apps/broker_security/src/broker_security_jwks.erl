%% @doc JWKS fetch, cache, rotation and single-flight for JWT verification
%% (ADR-049 D5/D8).
%%
%% One gen_server per node, started only when `broker_security.jwt.enabled'
%% is true. Keys are held in memory only: no ra, no disk, no cross-node
%% sharing -- each node fetches for itself, matching the node-local posture of
%% `broker_revocation'. The server serialises `handle_call', so a refresh is a
%% natural single-flight: concurrent callers queue on the mailbox and then see
%% the fresh key set.
%%
%% Rotation rules (ADR-049 D5): a key set is replaced only on a successful
%% fetch; an unknown `kid' triggers one on-demand refresh, rate limited by
%% `refresh_min_interval_s'; after a failed refresh the previous keys stay
%% usable for `ttl_s + stale_grace_s', then the issuer fails closed.
-module(broker_security_jwks).

-behaviour(gen_server).

-export([start_link/0, keys/3, refresh/1, reset/0]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2,
         terminate/2, code_change/3]).

-define(SERVER, ?MODULE).

-define(DEF_TTL_S, 300).
-define(DEF_REFRESH_MIN_INTERVAL_S, 30).
-define(DEF_STALE_GRACE_S, 0).
-define(DEF_TIMEOUT_MS, 3000).
-define(DEF_MAX_BYTES, 262144).

%%%_* API -----------------------------------------------------------------

-spec start_link() -> {ok, pid()} | {error, term()}.
start_link() ->
    gen_server:start_link({local, ?SERVER}, ?MODULE, [], []).

%% @doc Candidate keys for `Issuer' usable with `Alg' (and `Kid' when given).
%%
%% A missing server (JWT disabled or boot not finished) is reported as
%% `jwks_unavailable' rather than crashing the authenticating connection.
-spec keys(binary(), binary() | undefined, binary()) ->
          {ok, [map()]} | {error, jwt_unknown_kid | jwks_unavailable}.
keys(Issuer, Kid, Alg)
  when is_binary(Issuer), is_binary(Alg),
       (Kid =:= undefined orelse is_binary(Kid)) ->
    try gen_server:call(?SERVER, {keys, Issuer, Kid, Alg}, call_timeout())
    catch
        exit:_ -> {error, jwks_unavailable}
    end.

%% @doc Force a fetch for `Issuer', ignoring TTL and the rate limit. Used by
%% operators/tests to warm or rotate without waiting for a token.
-spec refresh(binary()) -> ok | {error, term()}.
refresh(Issuer) when is_binary(Issuer) ->
    try gen_server:call(?SERVER, {refresh, Issuer}, call_timeout())
    catch
        exit:_ -> {error, jwks_unavailable}
    end.

%% @doc Drop every cached key set. Test/ops helper; the next lookup refetches.
-spec reset() -> ok.
reset() ->
    try gen_server:call(?SERVER, reset, call_timeout())
    catch
        exit:_ -> ok
    end.

%%%_* gen_server ----------------------------------------------------------

init([]) ->
    {ok, #{issuers => #{}}}.

handle_call({keys, Issuer, Kid, Alg}, _From, St) ->
    Opts = opts(),
    Now = now_ms(),
    E0 = entry(St, Issuer),
    {E1, Fresh1} = refresh_if_stale(Issuer, E0, Now, Opts),
    Usable1 = usable_keys(E1, Now, Opts, Fresh1),
    Cand1 = broker_security_jwt:candidates(Usable1, Alg, Kid),
    {EFinal, UsableFinal, CandFinal} =
        case {Kid, Cand1} of
            {undefined, _} ->
                {E1, Usable1, Cand1};
            {_Kid, []} ->
                case should_refresh_kid(E1, Now, Opts) of
                    true ->
                        {E2, Fresh2} = do_refresh(Issuer, E1, Now, Opts),
                        U2 = usable_keys(E2, Now, Opts, Fresh2),
                        {E2, U2, broker_security_jwt:candidates(U2, Alg, Kid)};
                    false ->
                        {E1, Usable1, Cand1}
                end;
            {_Kid, _} ->
                {E1, Usable1, Cand1}
        end,
    Reply = keys_reply(CandFinal, UsableFinal, Kid),
    {reply, Reply, put_entry(St, Issuer, EFinal)};
handle_call({refresh, Issuer}, _From, St) ->
    Opts = opts(),
    Now = now_ms(),
    {E1, Fresh} = do_refresh(Issuer, entry(St, Issuer), Now, Opts),
    Reply = case Fresh of
                ok -> ok;
                {error, Reason} -> {error, Reason}
            end,
    {reply, Reply, put_entry(St, Issuer, E1)};
handle_call(reset, _From, St) ->
    {reply, ok, St#{issuers => #{}}};
handle_call(_Request, _From, St) ->
    {reply, {error, jwks_unavailable}, St}.

handle_cast(_Msg, St) ->
    {noreply, St}.

handle_info(_Info, St) ->
    {noreply, St}.

terminate(_Reason, _State) ->
    ok.

code_change(_OldVsn, St, _Extra) ->
    {ok, St}.

%%%_* Cache logic ---------------------------------------------------------

keys_reply([_ | _] = Cand, _Usable, _Kid) ->
    {ok, Cand};
keys_reply([], [], _Kid) ->
    {error, jwks_unavailable};
keys_reply([], _Usable, undefined) ->
    %% Keys exist but none is compatible with the requested algorithm.
    {error, jwks_unavailable};
keys_reply([], _Usable, _Kid) ->
    {error, jwt_unknown_kid}.

entry(St, Issuer) ->
    maps:get(Issuer, maps:get(issuers, St), #{}).

put_entry(St, Issuer, Entry) ->
    St#{issuers => (maps:get(issuers, St))#{Issuer => Entry}}.

refresh_if_stale(Issuer, Entry, Now, Opts) ->
    TtlMs = maps:get(ttl_s, Opts) * 1000,
    case maps:get(jwks, Entry, []) of
        [] ->
            do_refresh(Issuer, Entry, Now, Opts);
        _ ->
            case maps:get(fetched_at, Entry, undefined) of
                undefined ->
                    do_refresh(Issuer, Entry, Now, Opts);
                FetchedAt when Now - FetchedAt >= TtlMs ->
                    do_refresh(Issuer, Entry, Now, Opts);
                _ ->
                    {Entry, maps:get(last_result, Entry, ok)}
            end
    end.

do_refresh(Issuer, Entry, Now, Opts) ->
    case fetch(Issuer, Opts) of
        {ok, Jwks} ->
            E1 = Entry#{jwks => Jwks, fetched_at => Now,
                        last_attempt => Now, last_result => ok},
            {E1, ok};
        {error, Reason} ->
            %% Keep the old key set and timestamp; only the attempt is recorded.
            E1 = Entry#{last_attempt => Now, last_result => {error, Reason}},
            {E1, {error, Reason}}
    end.

%% A failed refresh may keep serving the previous keys only inside the
%% `ttl_s + stale_grace_s' window; past it the issuer fails closed.
usable_keys(Entry, Now, Opts, Fresh) ->
    case maps:get(jwks, Entry, []) of
        [] ->
            [];
        Keys ->
            case Fresh of
                ok ->
                    Keys;
                {error, _Reason} ->
                    WindowMs = (maps:get(ttl_s, Opts)
                                + maps:get(stale_grace_s, Opts)) * 1000,
                    case maps:get(fetched_at, Entry, undefined) of
                        undefined -> [];
                        FetchedAt when Now - FetchedAt =< WindowMs -> Keys;
                        _ -> []
                    end
            end
    end.

%% Skip the extra unknown-kid refresh when this same call already attempted a
%% fetch (last_attempt == Now), since a second immediate fetch cannot differ.
should_refresh_kid(Entry, Now, Opts) ->
    case maps:get(last_attempt, Entry, undefined) of
        Now -> false;
        undefined -> true;
        LastAttempt -> Now - LastAttempt >= maps:get(refresh_min_interval_s, Opts) * 1000
    end.

%%%_* Fetch --------------------------------------------------------------

fetch(Issuer, Opts) ->
    case issuer_cfg(Issuer) of
        #{jwks_uri := Uri0} ->
            Uri = to_list(Uri0),
            case scheme_allowed(Uri, maps:get(allow_http, Opts)) of
                true -> http_get(Uri, Opts);
                false -> {error, http_not_allowed}
            end;
        _ ->
            {error, no_jwks_uri}
    end.

http_get(Uri, Opts) ->
    Timeout = maps:get(timeout_ms, Opts),
    MaxBytes = maps:get(max_bytes, Opts),
    HttpOpts = [{timeout, Timeout},
                {connect_timeout, Timeout},
                {autoredirect, false},
                {ssl, ssl_opts(Opts)}],
    ReqOpts = [{body_format, binary}],
    try httpc:request(get, {Uri, []}, HttpOpts, ReqOpts) of
        {ok, {{_, 200, _}, Headers, Body}} when is_binary(Body) ->
            case content_type_ok(Headers) of
                false ->
                    {error, bad_content_type};
                true ->
                    case byte_size(Body) =< MaxBytes of
                        true -> parse_jwks(Body);
                        false -> {error, response_too_large}
                    end
            end;
        {ok, {{_, Status, _}, _Headers, _Body}} ->
            {error, {http_status, Status}};
        {error, Reason} ->
            {error, Reason}
    catch
        _:Reason -> {error, Reason}
    end.

ssl_opts(Opts) ->
    Cacerts = case maps:get(cacerts, Opts, undefined) of
                  Certs when is_list(Certs), Certs =/= [] -> [{cacerts, Certs}];
                  _ -> default_cacerts()
              end,
    [{verify, verify_peer},
     {depth, 3},
     {customize_hostname_check,
      [{match_fun, public_key:pkix_verify_hostname_match_fun(https)}]}
     | Cacerts].

default_cacerts() ->
    try public_key:cacerts_get() of
        Certs when is_list(Certs), Certs =/= [] -> [{cacerts, Certs}];
        _ -> []
    catch
        _:_ -> []
    end.

content_type_ok(Headers) ->
    case lists:keyfind("content-type", 1, Headers) of
        false -> true;
        {_, Value} -> json_content_type(to_list(Value))
    end.

json_content_type(Value) ->
    [Type | _] = string:split(string:lowercase(Value), ";"),
    Trimmed = string:trim(Type),
    Trimmed =:= "application/json" orelse Trimmed =:= "application/jwk-set+json".

parse_jwks(Body) ->
    try json:decode(Body) of
        #{<<"keys">> := Keys} when is_list(Keys) ->
            Jwks = [K || K <- Keys, is_map(K)],
            case Jwks of
                [] -> {error, no_keys};
                _ -> {ok, Jwks}
            end;
        _ ->
            {error, bad_jwks}
    catch
        _:_ -> {error, bad_json}
    end.

scheme_allowed("https://" ++ _, _AllowHttp) ->
    true;
scheme_allowed("http://" ++ _, AllowHttp) ->
    AllowHttp =:= true;
scheme_allowed(_Other, _AllowHttp) ->
    false.

%%%_* Config ---------------------------------------------------------------

issuer_cfg(Issuer) ->
    Cfgs = case jwt_env() of
               #{issuers := List} when is_list(List) -> List;
               _ -> []
           end,
    case [C || C <- Cfgs, is_map(C),
               maps:get(issuer, C, undefined) =:= Issuer] of
        [Cfg | _] -> Cfg;
        [] -> undefined
    end.

jwt_env() ->
    case application:get_env(broker_security, jwt, #{}) of
        M when is_map(M) -> M;
        _ -> #{}
    end.

opts() ->
    Base = #{ttl_s => ?DEF_TTL_S,
             refresh_min_interval_s => ?DEF_REFRESH_MIN_INTERVAL_S,
             stale_grace_s => ?DEF_STALE_GRACE_S,
             timeout_ms => ?DEF_TIMEOUT_MS,
             max_bytes => ?DEF_MAX_BYTES,
             allow_http => false},
    Raw = case application:get_env(broker_security, jwks, #{}) of
              M when is_map(M) -> M;
              _ -> #{}
          end,
    #{ttl_s => non_neg_int(Raw, ttl_s, maps:get(ttl_s, Base)),
      refresh_min_interval_s =>
          non_neg_int(Raw, refresh_min_interval_s, maps:get(refresh_min_interval_s, Base)),
      stale_grace_s => non_neg_int(Raw, stale_grace_s, maps:get(stale_grace_s, Base)),
      timeout_ms => pos_int(Raw, timeout_ms, maps:get(timeout_ms, Base)),
      max_bytes => pos_int(Raw, max_bytes, maps:get(max_bytes, Base)),
      allow_http => maps:get(allow_http, Raw, false) =:= true,
      cacerts => maps:get(cacerts, Raw, undefined)}.

non_neg_int(Map, Key, Default) ->
    case maps:get(Key, Map, Default) of
        V when is_integer(V), V >= 0 -> V;
        _ -> Default
    end.

pos_int(Map, Key, Default) ->
    case maps:get(Key, Map, Default) of
        V when is_integer(V), V > 0 -> V;
        _ -> Default
    end.

call_timeout() ->
    max(5000, 2 * maps:get(timeout_ms, opts())).

now_ms() ->
    erlang:monotonic_time(millisecond).

to_list(B) when is_binary(B) -> binary_to_list(B);
to_list(L) when is_list(L) -> L;
to_list(_Other) -> "".
