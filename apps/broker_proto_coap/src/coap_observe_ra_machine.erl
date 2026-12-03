%% @doc ra state machine for the CoAP Observe registry (S11-F Task 8).
%%
%% The replicated state is exactly the pure registry map from
%% {@link coap_observe_registry}: `#{Key => Record}'. Commands are the small,
%% infrequent registry mutations -- register (put), deregister (delete) and the
%% amortised seq checkpoint. Data-plane notifications never enter this log.
%%
%% ADR-008/010: reads must not pay a consensus round. Every `apply/3' mirrors the
%% committed change into a node-local ETS table (`coap_observe_ra_mirror'), and
%% the facade ({@link coap_observe_ra}) serves `lookup/1' / `all/0' from that
%% table. The table is owned by the facade's control process, not by whichever
%% ra process happened to apply first, so an ra restart cannot take the mirror
%% with it.
%%
%% The mirror writes are deliberately tolerant of a missing table: another node
%% may start this node's ra server over rpc before the local facade has created
%% the table (the same lazy-attach shape broker_cluster_meta uses). In that
%% window the state machine still folds the op into its own state; the facade
%% hydrates the mirror from the committed state when it does start.
-module(coap_observe_ra_machine).

-behaviour(ra_machine).

%% ra_machine callbacks.
-export([init/1, apply/3, snapshot_installed/4, overview/1]).

%% Local mirror helpers (called by the facade and by apply/3).
-export([ensure_mirror/0, clear_mirror/0, mirror_put/2, mirror_delete/1,
         mirror_lookup/1, mirror_all/0]).

-type state() :: #{coap_observe_registry:key() =>
                       coap_observe_registry:observe_record()}.
-export_type([state/0]).

-define(TAB, coap_observe_ra_mirror).

%% @doc The registry starts empty. ra persists the log and snapshots, so a
%% restarted node recovers the map without this being called.
-spec init(map()) -> state().
init(_Config) ->
    #{}.

%% @doc Fold one replicated registry op over the state and mirror it locally.
%%
%% `get' is a pure read through the log (used only for diagnostics); `snapshot'
%% replaces the whole map (used by an operator/import path, and by tests).
-spec apply(map(), term(), state()) -> {state(), term()}.
apply(_Meta, Op, State) ->
    case Op of
        {put, Key, Rec} when is_map(Rec) ->
            mirror_put(Key, Rec),
            {State#{Key => Rec}, ok};
        {delete, Key} ->
            mirror_delete(Key),
            {maps:remove(Key, State), ok};
        {checkpoint, Key, Seq, Rec} when is_integer(Seq), is_map(Rec) ->
            %% Fold through the pure registry so a stale/duplicate seq is
            %% ignored exactly as it is on the single-node store path.
            Existing = maps:get(Key, State, Rec),
            NowMs = maps:get(last_notified, Rec, 0),
            NewRec = coap_observe_registry:checkpoint(Key, Seq, Existing, NowMs),
            mirror_put(Key, NewRec),
            {State#{Key => NewRec}, ok};
        {snapshot, All} when is_map(All) ->
            clear_mirror(),
            maps:foreach(fun(K, R) -> mirror_put(K, R) end, All),
            {All, ok};
        get ->
            {State, {ok, State}};
        Other ->
            {State, {error, {unknown_op, Other}}}
    end.

%% @doc A snapshot install skips replay of the covered log entries, so the
%% mirror must be rebuilt from the snapshot state or a restarted follower would
%% serve an empty registry until the next write.
snapshot_installed(_Meta, State, _OldMeta, _OldState) ->
    clear_mirror(),
    maps:foreach(fun(K, R) -> mirror_put(K, R) end, State),
    [].

-spec overview(state()) -> map().
overview(State) ->
    #{observes => map_size(State)}.

%%%_* Local mirror ---------------------------------------------------------

%% @doc Create the named public ETS mirror if it does not exist. Called by the
%% facade's `init/1' before the ra group starts, so the owner is the facade
%% (a long-lived control process) rather than a ra server.
-spec ensure_mirror() -> ok.
ensure_mirror() ->
    case ets:info(?TAB, name) of
        undefined ->
            try
                _ = ets:new(?TAB, [named_table, public, set,
                                   {read_concurrency, true}]),
                ok
            catch
                %% Another process created it between the lookup and here.
                error:badarg -> ok
            end;
        _ ->
            ok
    end.

-spec clear_mirror() -> ok.
clear_mirror() ->
    try ets:delete_all_objects(?TAB), ok
    catch _:_ -> ok
    end.

-spec mirror_put(coap_observe_registry:key(),
                 coap_observe_registry:observe_record()) -> ok.
mirror_put(Key, Rec) ->
    try ets:insert(?TAB, {Key, Rec}), ok
    catch _:_ -> ok
    end.

-spec mirror_delete(coap_observe_registry:key()) -> ok.
mirror_delete(Key) ->
    try ets:delete(?TAB, Key), ok
    catch _:_ -> ok
    end.

-spec mirror_lookup(coap_observe_registry:key()) ->
          {ok, coap_observe_registry:observe_record()} | error.
mirror_lookup(Key) ->
    try ets:lookup(?TAB, Key) of
        [{Key, Rec}] -> {ok, Rec};
        [] -> error
    catch _:_ -> error
    end.

-spec mirror_all() -> map().
mirror_all() ->
    try maps:from_list(ets:tab2list(?TAB))
    catch _:_ -> #{}
    end.
