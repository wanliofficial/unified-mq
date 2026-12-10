%% @doc Admin API router (S6, roadmap §8.2).
%%
%% Pure request -> response mapping; it never owns a socket. The listener does
%% the HTTP framing and calls `handle/4' in a short-lived process, so a slow
%% endpoint (a backup, for example) cannot block the acceptor.
%%
%% Endpoints:
%%
%%   GET  /healthz             liveness  -- process alive, always 200
%%   GET  /readyz              readiness -- drain state, then required apps
%%   GET  /metrics             Prometheus text exposition (closed key set)
%%   GET  /api/v1/status       node, partitions, cluster, retention
%%   GET  /api/v1/node         node view for an external LB (state, weight, conns)
%%   POST /api/v1/drain        stop accepting new connections (S12-A, ADR-032 D2)
%%   POST /api/v1/undrain      resume accepting
%%   POST /api/v1/cluster/members   online join/leave (ADR-033 D2)
%%   POST /api/v1/revoke       吊销 principal（body: principal, ttl_ms?）
%%   DELETE /api/v1/revoke/:p  解除吊销
%%   GET  /api/v1/config       redacted config audit snapshot + sha256
%%   GET  /api/v1/version      release / OTP / data-format versions
%%   GET  /api/v1/backups      backup inventory
%%   POST /api/v1/backup       create a backup
%%   POST /api/v1/tls/reload   clear the ssl PEM cache (cert rotation)
%%
%% Authentication: when `broker_admin.token' is a non-empty binary, every
%% endpoint except `/healthz' and `/readyz' requires `Authorization: Bearer
%% <token>' (or `X-Admin-Token'). An empty token means "no auth" and is only
%% acceptable on the default loopback bind; `docs/operations.md' calls that out.
-module(broker_admin_http).

-export([handle/4, metrics_text/0, node_view/0, json_safe/1]).

-define(PROTECTED_ALWAYS, [<<"/api/">>]).

%% @doc Map one parsed request to `{Status, ContentType, Body}'.
-spec handle(get | post | put | delete | atom() | binary(),
             binary(), map(), binary()) ->
          {non_neg_integer(), binary(), iodata()}.
handle(Method, Path0, Headers, Body) ->
    Path = strip_query(Path0),
    case authorize(Path, Headers) of
        ok ->
            route(Method, Path, Headers, Body);
        deny ->
            json(401, #{error => unauthorized})
    end.

%%%_* Routing --------------------------------------------------------------

route(get, <<"/healthz">>, _H, _B) ->
    %% Liveness: the process is alive. Drain does not change this -- a draining
    %% node is still healthy, it is just not accepting new traffic (D2).
    json(200, #{status => ok});
route(get, <<"/readyz">>, _H, _B) ->
    %% Readiness: may this node be handed traffic? Drain state first, then the
    %% required apps. `draining'/`down' must be 503 so an LB retires the node
    %% *before* connections start failing, which is the whole point of a
    %% voluntary drain (R-HA1, D2).
    case broker_drain:status() of
        up ->
            case missing_apps() of
                [] -> json(200, #{status => ready});
                Missing -> json(503, #{status => not_ready, missing => Missing})
            end;
        DrainState ->
            json(503, #{status => DrainState})
    end;
route(get, <<"/metrics">>, _H, _B) ->
    {200, <<"text/plain; version=0.0.4">>, metrics_text()};
route(get, <<"/api/v1/status">>, _H, _B) ->
    json(200, status());
route(get, <<"/api/v1/node">>, _H, _B) ->
    json(200, node_view());
route(post, <<"/api/v1/drain">>, _H, Body) ->
    drain(Body);
route(post, <<"/api/v1/undrain">>, _H, _B) ->
    %% `undrain/0' only fails for an unsupported message, so it has no error
    %% branch: the drain process always answers `{ok, up}'.
    {ok, State} = broker_drain:undrain(),
    audit_admin('drain.undrain', #{state => State}),
    json(200, node_view(State));
route(get, <<"/api/v1/config">>, _H, _B) ->
    json(200, #{hash => broker_config_audit:hash(),
                config => broker_config_audit:snapshot()});
route(get, <<"/api/v1/audit/pubkey">>, _H, _B) ->
    %% The auditor's Ed25519 public key (base64). An offline verifier needs
    %% only this -- never the private key -- to check every signature in the
    %% trail. `null' means auditing has no key (module not started).
    json(200, #{pubkey => broker_audit:pubkey()});
route(get, <<"/api/v1/audit/verify">>, _H, _B) ->
    %% Walk the whole chain: check every prev-link, every hash and every
    %% signature against the *anchored* (trusted) key set -- the live retained
    %% keys plus every `*.key' under the data directory. Anchoring, not the bare
    %% in-memory `verify/0', is what stops a swapped live trail file signed by a
    %% key the node never held from passing (see `broker_audit:anchored_keys/0').
    %% 200 with `ok => true' when intact; 409 with `ok => false' and the first
    %% `tampered_at' seq + `reason'; `no_trusted_key' (409) when nothing is trusted.
    case broker_audit:verify_anchored() of
        #{ok := true} = Ok -> json(200, Ok);
        #{ok := false} = Bad -> json(409, Bad)
    end;
route(get, <<"/api/v1/audit/pubkeys">>, _H, _B) ->
    %% Every retained auditor key (base64, oldest-to-newest). A trail that spans
    %% a rotation needs all of them for offline verification.
    json(200, #{pubkeys => broker_audit:pubkeys()});
route(post, <<"/api/v1/audit/rotate">>, _H, _B) ->
    %% Rotate the auditor key: new entries are signed with a fresh key while the
    %% existing chain stays verifiable under the retained keys. Refused (409)
    %% when the key is pinned by config or persistence is off; other failures
    %% are 500.
    case broker_audit:rotate_key() of
        {ok, Pub} ->
            audit_admin('audit.rotate', #{result => ok}),
            json(200, #{rotated => true, pubkey => Pub});
        {error, {not_rotatable, _} = Reason} ->
            audit_admin('audit.rotate', #{result => error,
                                          reason => to_bin(io_lib:format("~p", [Reason]))}),
            json(409, #{error => to_bin(io_lib:format("~p", [Reason]))});
        {error, Reason} ->
            audit_admin('audit.rotate', #{result => error,
                                          reason => to_bin(io_lib:format("~p", [Reason]))}),
            json(500, #{error => to_bin(io_lib:format("~p", [Reason]))})
    end;
route(get, <<"/api/v1/version">>, _H, _B) ->
    json(200, broker_version:info());
route(get, <<"/api/v1/sbom">>, _H, _B) ->
    %% CycloneDX 1.5 SBOM of the running release (gap #8). Enumeration only --
    %% no hashes, licenses or transitive C deps (see broker_sbom's module doc).
    json(200, broker_sbom:bom());
route(get, <<"/api/v1/grafana-dashboard">>, _H, _B) ->
    %% The shipped Grafana dashboard as raw JSON (gap #3 remainder), so an
    %% operator can `curl > dashboard.json` and import it. Served byte-for-byte
    %% from priv; the suite keeps every query aligned with the metric key set.
    case broker_grafana:json() of
        {ok, Bin} ->
            {200, <<"application/json">>, Bin};
        {error, Reason} ->
            json(500, #{error => <<"grafana_dashboard_unavailable">>,
                        reason => to_bin(io_lib:format("~p", [Reason]))})
    end;
route(get, <<"/api/v1/backups">>, _H, _B) ->
    json(200, #{backups => broker_backup:list()});
route(post, <<"/api/v1/backup">>, _H, _B) ->
    case broker_backup:create() of
        {ok, Name} ->
            audit_admin('backup.create', #{name => to_bin(Name)}),
            json(201, #{backup => to_bin(Name)});
        {error, Reason} ->
            audit_admin('backup.create', #{result => error,
                                               reason => to_bin(io_lib:format("~p", [Reason]))}),
            json(500, #{error => to_bin(io_lib:format("~p", [Reason]))})
    end;
route(post, <<"/api/v1/tls/reload">>, _H, _B) ->
    try broker_security_tls:reload() of
        ok ->
            audit_admin('tls.reload', #{result => ok}),
            json(200, #{reloaded => true})
    catch
        Class:Reason ->
            audit_admin('tls.reload', #{result => error,
                                            reason => to_bin(io_lib:format("~p:~p", [Class, Reason]))}),
            json(500, #{error => to_bin(io_lib:format("~p:~p", [Class, Reason]))})
    end;
route(post, <<"/api/v1/cluster/members">>, _H, Body) ->
    cluster_members(Body);
route(post, <<"/api/v1/revoke">>, _H, Body) ->
    revoke_principal(Body);
route(delete, <<"/api/v1/revoke/", Enc/binary>>, _H, _B) when Enc =/= <<>> ->
    %% The admin listener hands us the raw request target, so a principal with
    %% `@', `/', a space or any other escapable byte arrives percent-encoded.
    %% Decode before touching the registry, or we clear a key nobody wrote.
    %% `percent_decode/1' throws on a malformed escape, so a client typo must
    %% become a 400 (closed error term), not a 500 from the listener's catch.
    case percent_decode(Enc) of
        {ok, Principal} ->
            ok = broker_security:clear_revocation(Principal),
            json(200, #{status => cleared, principal => Principal});
        error ->
            json(400, #{error => invalid_principal_encoding})
    end;
route(_Method, <<"/healthz">>, _H, _B) ->
    json(405, #{error => method_not_allowed});
route(_Method, <<"/readyz">>, _H, _B) ->
    json(405, #{error => method_not_allowed});
route(_Method, <<"/metrics">>, _H, _B) ->
    json(405, #{error => method_not_allowed});
route(_Method, <<"/api/v1/cluster/members">>, _H, _B) ->
    json(405, #{error => method_not_allowed});
route(_Method, <<"/api/v1/revoke">>, _H, _B) ->
    json(405, #{error => method_not_allowed});
route(_Method, <<"/api/v1/sbom">>, _H, _B) ->
    json(405, #{error => method_not_allowed});
route(_Method, <<"/api/v1/grafana-dashboard">>, _H, _B) ->
    json(405, #{error => method_not_allowed});
route(_Method, <<"/api/v1/audit/pubkey">>, _H, _B) ->
    json(405, #{error => method_not_allowed});
route(_Method, <<"/api/v1/audit/verify">>, _H, _B) ->
    json(405, #{error => method_not_allowed});
route(_Method, <<"/api/v1/audit/pubkeys">>, _H, _B) ->
    json(405, #{error => method_not_allowed});
route(_Method, <<"/api/v1/audit/rotate">>, _H, _B) ->
    json(405, #{error => method_not_allowed});
route(_Method, _Path, _H, _B) ->
    json(404, #{error => not_found}).

%%%_* Status ---------------------------------------------------------------

status() ->
    #{node => to_bin(atom_to_binary(node(), utf8)),
      uptime_seconds => uptime_seconds(),
      version => broker_version:info(),
      partitions => safe_partitions(),
      retention => retention(),
      cluster => cluster(),
      metrics => safe_snapshot()}.

%% broker_queue may not be running (the admin API is deliberately bootable
%% before the data plane), and a misconfigured partition count raises from
%% `partition_ids/0'. A status endpoint must always answer.
safe_partitions() ->
    try broker_queue:partition_ids() of
        Ps -> Ps
    catch
        _:_ -> []
    end.

retention() ->
    [ #{partition => P, oldest => O, bytes => B, reason => to_bin(atom_to_binary(R, utf8))}
      || {P, O, B, R} <- broker_queue:retention_status() ].

cluster() ->
    try broker_cluster:snapshot() of
        Nodes -> Nodes
    catch
        _:_ -> []
    end.

%%%_* Cluster membership change (ADR-033 D2) --------------------------------

%% Admin-driven, explicit online membership change. The body names an action
%% (`join' / `leave') and a node; the handler delegates to `broker_cluster',
%% which wraps the ra membership change. Synchronous: `ok' means the membership
%% command was accepted by the leader's log -- not that the node is ready to
%% serve (ADR-033 D4/D5 poll `/api/v1/node' for readiness).
cluster_members(Body) ->
    case parse_members_body(Body) of
        {ok, Action, Node} ->
            apply_membership(Action, Node);
        {error, Error} ->
            json(400, Error)
    end.

parse_members_body(<<>>) ->
    {error, #{error => body_required}};
parse_members_body(Body) ->
    try json:decode(Body) of
        #{<<"action">> := Action, <<"node">> := NodeBin} ->
            case {parse_action(Action), node_atom(NodeBin)} of
                {{ok, A}, {ok, N}} -> {ok, A, N};
                {{error, _}, _} -> {error, #{error => invalid_action}};
                {_, {error, unknown_node}} ->
                    {error, #{error => unknown_node}};
                {_, {error, _}} -> {error, #{error => invalid_node}}
            end;
        _ ->
            {error, #{error => body_must_have_action_and_node}}
    catch
        _:_ -> {error, #{error => invalid_json}}
    end.

parse_action(<<"join">>) -> {ok, join};
parse_action(<<"leave">>) -> {ok, leave};
parse_action(_) -> {error, invalid}.

%% A node name is an atom the VM already knows -- a reachable cluster member is
%% up in the distribution -- so `binary_to_existing_atom' cannot mint atoms from
%% attacker input. An unknown name is a 400, never a new atom.
node_atom(NodeBin) when is_binary(NodeBin) ->
    try binary_to_existing_atom(NodeBin, utf8) of
        Node when is_atom(Node) -> {ok, Node}
    catch
        _:_ -> {error, unknown_node}
    end;
node_atom(_) ->
    {error, invalid_node}.

apply_membership(Action, Node) ->
    case started(broker_cluster) of
        false ->
            audit_admin(cluster_action_type(Action),
                        #{node => to_bin(io_lib:format("~p", [Node])),
                          result => error, reason => cluster_not_running}),
            json(503, #{error => cluster_not_running,
                        action => Action, node => Node});
        true ->
            call_cluster(Action, Node)
    end.

cluster_action_type(join) -> <<"cluster.join">>;
cluster_action_type(leave) -> <<"cluster.leave">>.

%% `broker_cluster' is started but the metadata group may still refuse the
%% change (no quorum, already a member, ...). Map its replies onto HTTP: a
%% committed `ok' is 200, a no-quorum is 503 so an LB/operator backs off, and
%% anything unexpected is a 503 rather than a 500 crash of the listener.
call_cluster(join, Node) ->
    reply_cluster(join, broker_cluster:join(Node));
call_cluster(leave, Node) ->
    reply_cluster(leave, broker_cluster:leave(Node)).

reply_cluster(Action, Result) ->
    case Result of
        ok ->
            audit_admin(cluster_action_type(Action),
                        #{node_action => Action, result => ok}),
            json(200, #{status => ok, action => Action});
        {ok, already_member} ->
            audit_admin(cluster_action_type(Action),
                        #{node_action => Action, result => already_member}),
            json(200, #{status => already_member, action => Action});
        {ok, not_member} ->
            audit_admin(cluster_action_type(Action),
                        #{node_action => Action, result => not_member}),
            json(200, #{status => not_member, action => Action});
        {error, no_quorum} ->
            audit_admin(cluster_action_type(Action),
                        #{node_action => Action, result => error,
                          reason => no_quorum}),
            json(503, #{error => no_quorum, action => Action});
        {error, Reason} ->
            audit_admin(cluster_action_type(Action),
                        #{node_action => Action, result => error,
                          reason => to_bin(io_lib:format("~p", [Reason]))}),
            json(503, #{error => cluster_membership_failed,
                        reason => to_bin(io_lib:format("~p", [Reason])),
                        action => Action})
    end.

%%%_* 吊销（MQ-17 #10）-------------------------------------------------------

revoke_principal(Body) ->
    case parse_revoke_body(Body) of
        {ok, Principal, TTL} ->
            ok = broker_security:revoke(Principal, TTL),
            json(200, #{status => revoked, principal => Principal});
        {error, Error} ->
            json(400, Error)
    end.

parse_revoke_body(<<>>) ->
    {error, #{error => body_required}};
parse_revoke_body(Body) ->
    try json:decode(Body) of
        #{<<"principal">> := P} = M ->
            case {is_binary(P), maps:get(<<"ttl_ms">>, M, undefined)} of
                {true, undefined} -> {ok, P, undefined};
                {true, T} when is_integer(T), T >= 0 -> {ok, P, T};
                {true, _} -> {error, #{error => invalid_ttl_ms}};
                {false, _} -> {error, #{error => principal_must_be_a_string}}
            end;
        _ ->
            {error, #{error => body_must_have_principal}}
    catch
        _:_ -> {error, #{error => invalid_json}}
    end.

safe_snapshot() ->
    try broker_metrics:snapshot() of
        S -> S
    catch
        _:_ -> #{}
    end.

uptime_seconds() ->
    {Up, _SinceLast} = erlang:statistics(wall_clock),
    Up div 1000.

%%%_* Readiness -------------------------------------------------------------

%% The apps whose absence means "do not send me traffic". Metrics and admin
%% itself are deliberately excluded: a missing metrics reporter must not take
%% the broker out of a load balancer.
missing_apps() ->
    Required = [broker_storage, broker_router, broker_queue,
                broker_subscription, broker_event, broker_security],
    [A || A <- Required, not started(A)].

%% A required app counts as "ready" only when it has actually started,
%% not merely when it has been loaded. `application:get_application/1'
%% with an app name resolves to the module -> application mapping, which
%% is populated as soon as `application:load/1' runs: an app that crashed
%% without unloading still answers `{ok, App}', so gating on it would keep
%% `/readyz' at 200 while the data plane is down (S12-A, ADR-032 D2).
%% `which_applications/0' lists only started applications, which is the
%% readiness question we are asking.
started(App) ->
    lists:keymember(App, 1, application:which_applications()).

%%%_* Prometheus text exposition -------------------------------------------

%% @doc Render `broker_metrics:snapshot/0' as Prometheus text. The key set is
%% closed (ADR-016), so no attacker-controlled `source'/`subject'/`id' can ever
%% become a label -- that is the high-cardinality guard README §10.1 asks for.
-spec metrics_text() -> binary().
metrics_text() ->
    Snapshot = safe_snapshot(),
    Types = metric_types(),
    Lines =
        lists:flatmap(
          fun(Key) ->
                  case maps:get(Key, Snapshot, undefined) of
                      undefined -> [];
                      Value -> render_metric(Key, maps:get(Key, Types, gauge), Value)
                  end
          end, lists:sort(maps:keys(Snapshot))),
    iolist_to_binary(Lines).

metric_types() ->
    broker_metrics:key_types().

render_metric(Key, counter, Value) when is_integer(Value) ->
    [name(Key), <<" ">>, integer_to_binary(Value), <<"\n">>];
render_metric(Key, gauge, Value) when is_integer(Value) ->
    [name(Key), <<" ">>, integer_to_binary(Value), <<"\n">>];
render_metric(Key, histogram, #{count := Count, sum := Sum, buckets := Buckets}) ->
    Base = [name(Key), <<"_count ">>, integer_to_binary(Count), <<"\n">>,
            name(Key), <<"_sum ">>, integer_to_binary(Sum), <<"\n">>],
    Cum = cumulative(Buckets),
    BucketLines =
        [[name(Key), <<"_bucket{le=\"">>, bound(B), <<"\">} ">>,
          integer_to_binary(C), <<"\n">>]
         || {B, C} <- Cum],
    [Base, BucketLines];
render_metric(Key, _Type, Value) ->
    [name(Key), <<" ">>, to_bin(io_lib:format("~p", [Value])), <<"\n">>].

cumulative(Buckets) ->
    {Out, _} =
        lists:foldl(
          fun({B, C}, {Acc, Running}) ->
                  R = Running + C,
                  {[{B, R} | Acc], R}
          end, {[], 0}, Buckets),
    lists:reverse(Out).

bound(infinity) -> <<"+Inf">>;
bound(B) when is_integer(B) -> integer_to_binary(B).

name(Key) ->
    atom_to_binary(Key, utf8).

%%%_* Audit -----------------------------------------------------------------

%% Record a control-plane action in the tamper-evident security-event trail.
%% Total and cheap: `broker_audit:emit/1' never blocks and is a no-op when
%% auditing is off, so it cannot break an admin response. The principal is the
%% admin caller when a token is configured, `<<"admin">>' otherwise -- enough to
%% attribute the change without threading the credential into the trail.
%%
%% `Detail' may carry a `result' (ok | error | ...) and a `reason'. We hoist the
%% result to the record's top-level `result' field so a failed action is not
%% recorded as `ok'; the whole Detail still lands under `detail' for the context.
audit_admin(Type, Detail) ->
    Result = maps:get(result, Detail, ok),
    broker_audit:emit(#{type => 'admin.action', action => Type,
                        principal => admin_principal(),
                        tenant => admin, result => Result, detail => Detail}).

admin_principal() ->
    case configured_token() of
        <<>> -> <<"admin">>;
        _ -> <<"admin-token">>
    end.

%%%_* Auth ----------------------------------------------------------------

authorize(<<"/healthz">>, _Headers) -> ok;
authorize(<<"/readyz">>, _Headers) -> ok;
authorize(_Path, Headers) ->
    case configured_token() of
        <<>> -> ok;
        Token -> token_ok(Headers, Token)
    end.

token_ok(Headers, Token) ->
    case header(Headers, <<"authorization">>) of
        <<"Bearer ", T/binary>> -> decision(T, Token);
        _ ->
            case header(Headers, <<"x-admin-token">>) of
                undefined -> deny;
                T -> decision(T, Token)
            end
    end.

decision(Provided, Expected) ->
    case secure_equal(Provided, Expected) of
        true -> ok;
        false -> deny
    end.

%% Constant-time comparison so a token cannot be guessed byte by byte by
%% timing the admin API.
secure_equal(A, B) when is_binary(A), is_binary(B) ->
    case byte_size(A) =:= byte_size(B) of
        false -> false;
        true -> secure_equal(A, B, 0) =:= 0
    end;
secure_equal(_, _) ->
    false.

secure_equal(<<>>, <<>>, Acc) -> Acc;
secure_equal(<<A, RestA/binary>>, <<B, RestB/binary>>, Acc) ->
    secure_equal(RestA, RestB, Acc bor (A bxor B));
secure_equal(_, _, _) -> 1.

configured_token() ->
    case application:get_env(broker_admin, token, <<>>) of
        T when is_binary(T) -> T;
        T when is_list(T) -> list_to_binary(T);
        _ -> <<>>
    end.

header(Headers, Name) ->
    maps:get(Name, Headers, undefined).

%%%_* Node view (D3: the contract an external LB consumes) ------------------

%% Everything an operator or LB needs to decide whether, and how much, to send
%% this node traffic. Deliberately limited to what exists today: weight and role
%% arrive with S12-C's rebalancer, and inventing a constant here would be a lie
%% the LB could act on.
node_view() ->
    node_view(broker_drain:status()).

node_view(DrainState) ->
    #{node => to_bin(atom_to_binary(node(), utf8)),
      state => DrainState,
      ready => DrainState =:= up,
      uptime_seconds => uptime_seconds(),
      connections => connections_view(),
      partitions => partitions_view(),
      dist_tls => dist_tls_view()}.

%% ADR-035: the feature is a boot-time property of the node, so an operator (or
%% an LB dashboard) needs to see whether this node's inter-node traffic is
%% actually encrypted. Tolerated call like `cluster/0' above: `broker_cluster'
%% is not a declared dependency of this app, and the admin API must answer even
%% when the cluster app is down -- in which case the honest answer is "off".
dist_tls_view() ->
    try broker_cluster_dist_tls:redacted_config() of
        Map when is_map(Map) -> Map
    catch
        _:_ -> #{enabled => false}
    end.

%% Aggregate connection counts straight from ranch, so they describe the
%% listeners that actually exist on this node rather than a counter maintained
%% separately. A node with no ranch listeners (admin-only boot) reports zeros.
connections_view() ->
    Infos = [ranch_info(Ref) || Ref <- ranch_refs()],
    #{active => sum_key(active_connections, Infos),
      total => sum_key(all_connections, Infos),
      max => sum_key(max_connections, Infos)}.

sum_key(Key, Infos) ->
    lists:sum([maps:get(Key, I, 0) || I <- Infos, is_map(I)]).

ranch_refs() ->
    case code:ensure_loaded(ranch) of
        {module, ranch} ->
            try maps:keys(ranch:info()) catch _:_ -> [] end;
        _ ->
            []
    end.

ranch_info(Ref) ->
    try ranch:info(Ref) catch _:_ -> #{} end.

%% Partitions this node currently owns, with their epochs. Read from the local
%% mirror via `broker_cluster:owner/1' / `epoch/1' (D1): the node view must never
%% block on ra, and every read here degrades to "not owned" when the cluster
%% layer is absent.
partitions_view() ->
    Owned =
        [ #{partition => P, epoch => safe_epoch(P)}
          || P <- safe_partition_ids(),
             safe_owner(P) =:= {ok, node()} ],
    #{count => length(Owned), partitions => Owned}.

safe_partition_ids() ->
    try broker_queue:partition_ids() catch _:_ -> [] end.

safe_owner(Partition) ->
    try broker_cluster:owner(Partition) catch _:_ -> not_found end.

safe_epoch(Partition) ->
    try broker_cluster:epoch(Partition) of
        {ok, E} -> E;
        _ -> 0
    catch
        _:_ -> 0
    end.

%%%_* Drain ---------------------------------------------------------------

%% R-LB8: strict input validation. The body is optional (`{}' or empty means
%% "use the configured grace period"), but anything we do not understand is a
%% 400 rather than a silently ignored typo.
drain(Body) ->
    case parse_drain_body(Body) of
        {ok, Timeout} ->
            case apply_drain(Timeout) of
                {ok, State, Suspended} ->
                    audit_admin('drain.begin',
                                #{timeout => Timeout,
                                  suspended_listeners => Suspended}),
                    json(200, (node_view(State))#{suspended_listeners => Suspended});
                {error, down} ->
                    audit_admin('drain.begin', #{result => error,
                                                     reason => already_down}),
                    json(409, #{error => already_down, node => node_view()})
            end;
        {error, Error} ->
            json(400, Error)
    end.

apply_drain(configured) -> broker_drain:drain();
apply_drain(Timeout) -> broker_drain:drain(Timeout).

parse_drain_body(<<>>) ->
    {ok, configured};
parse_drain_body(Body) ->
    try json:decode(Body) of
        #{} = Map ->
            case maps:to_list(Map) of
                [] -> {ok, configured};
                [{<<"timeout_ms">>, infinity}] -> {ok, infinity};
                [{<<"timeout_ms">>, T}] when is_integer(T), T >= 0 -> {ok, T};
                [{<<"timeout_ms">>, _}] -> {error, #{error => invalid_timeout_ms}};
                [{Other, _}] ->
                    {error, #{error => unknown_field, field => Other}};
                _ -> {error, #{error => unknown_fields}}
            end;
        _ ->
            {error, #{error => body_must_be_object}}
    catch
        _:_ -> {error, #{error => invalid_json}}
    end.

%%%_* Utilities ------------------------------------------------------------

strip_query(Path) ->
    case binary:split(Path, <<"?">>) of
        [P | _] -> P;
        [] -> Path
    end.

%% `uri_string:percent_decode/1' throws on a malformed escape (e.g. `"%ZZ"') or
%% on a `%XX' that decodes to invalid UTF-8, so catch and map both to a closed
%% `error' term the DELETE clause turns into a 400 rather than a listener 500.
percent_decode(Bin) ->
    try uri_string:percent_decode(Bin) of
        Decoded -> {ok, Decoded}
    catch
        _:_ -> error
    end.

json(Status, Map) ->
    {Status, <<"application/json">>, json:encode(json_safe(Map))}.

%% JSON has no tuples, pids or refs. Every admin response goes through this so a
%% single un-encodable field (a cluster metadata tuple, a pid) degrades to a
%% string instead of a 500.
json_safe(M) when is_map(M) ->
    maps:from_list([{json_key(K), json_safe(V)} || {K, V} <- maps:to_list(M)]);
json_safe(L) when is_list(L) ->
    [json_safe(V) || V <- L];
json_safe(T) when is_tuple(T) ->
    json_safe(tuple_to_list(T));
%% Booleans are JSON literals, not strings. Without these clauses the generic
%% atom clause below turns `true' into `"true"', which an LB comparing against a
%% boolean would silently misread.
json_safe(true) -> true;
json_safe(false) -> false;
json_safe(B) when is_binary(B) -> B;
json_safe(A) when is_atom(A) -> atom_to_binary(A, utf8);
json_safe(I) when is_integer(I) -> I;
json_safe(F) when is_float(F) -> F;
json_safe(P) when is_pid(P) -> list_to_binary(pid_to_list(P));
json_safe(R) when is_reference(R) -> list_to_binary(ref_to_list(R));
json_safe(Other) -> to_bin(io_lib:format("~p", [Other])).

json_key(K) when is_binary(K) -> K;
json_key(K) when is_atom(K) -> atom_to_binary(K, utf8);
json_key(K) when is_integer(K) -> integer_to_binary(K);
json_key(K) -> to_bin(io_lib:format("~p", [K])).

to_bin(B) when is_binary(B) -> B;
to_bin(L) when is_list(L) -> iolist_to_binary(L).
