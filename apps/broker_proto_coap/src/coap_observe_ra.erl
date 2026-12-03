%% @doc ra-backed, cluster-wide CoAP Observe registry (S11-F Task 8).
%%
%% Phase 1 ({@link coap_observe_store}) persists observations on ONE node. This
%% module replicates the same registry across a ra group so an observation
%% written on node A is readable on node B.
%%
%% Shape (mirrors `broker_cluster_meta'):
%%
%%   * a ra server id `{coap_observe_ra, Node}' carries {@link
%%     coap_observe_ra_machine}, whose state is the pure registry map;
%%   * a control gen_server registers locally as `coap_observe_ra_ctl' (it can
%%     NOT register as `coap_observe_ra': that name belongs to the ra server it
%%     starts) and owns the local ETS mirror;
%%   * writes go through `ra:process_command/3' on this node's server (ra follows
%%     a redirect to the leader), so they need quorum;
%%   * reads (`lookup/1', `all/0') read the LOCAL mirror only -- no ra round-trip,
%%     per ADR-008/010.
%%
%% ## When is it used?
%%
%% Opt-in and lazy: nothing starts this process unless `ensure_running/0' is
%% called (a clustered deployment, or the dist test). With no facade running the
%% Phase 1 path -- `coap_observe_store' -- is byte-for-byte unchanged, which is
%% the hard constraint for the single-node test gate. This module deliberately
%% does NOT rewire the listener's notification hot path in this task: the
%% replication substrate and its facade are proven independently, and the
%% listener seam can be added without touching the 2385-test baseline.
%%
%% ## Single-node behaviour
%%
%% `members_env/0' defaults to `[node()]'. A lone node therefore forms a
%% 1-voter ra group and the facade round-trips exactly like the store (a 1-voter
%% group commits locally). `ra`'s data dir is the same `<data_dir>/ra` that
%% `broker_cluster_meta' uses; the two groups are distinct server ids in the same
%% ra system.
-module(coap_observe_ra).

-behaviour(gen_server).

-export([start_link/0, ensure_running/0, running/0, stop/0,
         put/2, put/3, delete/1, delete/2,
         checkpoint/3, checkpoint/4,
         lookup/1, all/0]).

-export([init/1, handle_call/3, handle_cast/2, handle_info/2,
         terminate/2, code_change/3]).

%% The ra server id is `{?SERVER, Node}'. ra registers each server under that
%% first element's local name, so the control process MUST use a different
%% local name (?CTL) or it would collide with the ra server it starts.
-define(SERVER, coap_observe_ra).
-define(CTL, coap_observe_ra_ctl).
-define(MACHINE_MOD, coap_observe_ra_machine).
-define(CLUSTER, coap_observe).

%%%_* API ------------------------------------------------------------------

-spec start_link() -> {ok, pid()} | {error, term()}.
start_link() ->
    gen_server:start_link({local, ?CTL}, ?MODULE, [], []).

%% @doc Make sure this node runs the replication facade. Idempotent. Starts the
%% ra system and, if this node is the local head, forms/restarts the group.
-spec ensure_running() -> ok | {error, term()}.
ensure_running() ->
    case whereis(?CTL) of
        Pid when is_pid(Pid) ->
            ok;
        undefined ->
            case gen_server:start({local, ?CTL}, ?MODULE, [], []) of
                {ok, _Pid} -> ok;
                {error, {already_started, _Pid}} -> ok;
                {error, Reason} -> {error, Reason}
            end
    end.

-spec running() -> boolean().
running() ->
    whereis(?CTL) =/= undefined.

%% @doc Stop the local facade (and drop its mirror). The ra server is left to
%% the node/application lifecycle; stopping one voter of a multi-node group is
%% not a cluster shutdown.
-spec stop() -> ok.
stop() ->
    case whereis(?CTL) of
        undefined -> ok;
        Pid -> gen_server:stop(Pid)
    end.

%% @doc Replicate an upsert. Returns `ok' once the command is committed and
%% applied on the leader; followers converge asynchronously.
-spec put(coap_observe_registry:key(),
          coap_observe_registry:observe_record()) -> ok | {error, term()}.
put(Key, Rec) ->
    put(Key, Rec, timeout()).

-spec put(coap_observe_registry:key(),
          coap_observe_registry:observe_record(), timeout()) -> ok | {error, term()}.
put(Key, Rec, Timeout) ->
    command({put, Key, Rec}, Timeout).

-spec delete(coap_observe_registry:key()) -> ok | {error, term()}.
delete(Key) ->
    delete(Key, timeout()).

-spec delete(coap_observe_registry:key(), timeout()) -> ok | {error, term()}.
delete(Key, Timeout) ->
    command({delete, Key}, Timeout).

-spec checkpoint(coap_observe_registry:key(), non_neg_integer(),
                 coap_observe_registry:observe_record()) -> ok | {error, term()}.
checkpoint(Key, Seq, Rec) ->
    checkpoint(Key, Seq, Rec, timeout()).

-spec checkpoint(coap_observe_registry:key(), non_neg_integer(),
                 coap_observe_registry:observe_record(), timeout()) ->
          ok | {error, term()}.
checkpoint(Key, Seq, Rec, Timeout) ->
    command({checkpoint, Key, Seq, Rec}, Timeout).

%% @doc Read the LOCAL mirror. No ra round-trip (ADR-008/010).
-spec lookup(coap_observe_registry:key()) ->
          {ok, coap_observe_registry:observe_record()} | error.
lookup(Key) ->
    coap_observe_ra_machine:mirror_lookup(Key).

%% @doc The whole LOCAL mirror as `#{Key => Record}', matching
%% `coap_observe_store:all/1'.
-spec all() -> map().
all() ->
    coap_observe_ra_machine:mirror_all().

%%%_* gen_server ------------------------------------------------------------

init([]) ->
    {ok, _} = application:ensure_all_started(ra),
    %% ra's own directory; the metadata group already uses it, and ra namespaces
    %% servers by id, so both groups can share the system.
    DataDir = application:get_env(broker_cluster, data_dir, "data/ra"),
    application:set_env(ra, data_dir, filename:absname(DataDir)),
    ok = ensure_ra_system(),
    %% The mirror must exist (owned by us) before the ra server can apply
    %% anything, including when another node starts our server over rpc.
    ok = coap_observe_ra_machine:ensure_mirror(),
    %% Local server first: `start_or_restart_cluster/5' restarts the head of the
    %% list directly and the rest over rpc.
    Ids = local_first([{?SERVER, N} || N <- members_env()]),
    Machine = {module, ?MACHINE_MOD, #{}},
    case ensure_group(Ids, Machine) of
        {ok, _Started, _NotStarted} ->
            %% We may have attached to a group that already holds records (a
            %% follower, or a facade restart): seed the mirror from local state.
            ok = hydrate_mirror(),
            {ok, #{members => members_env()}};
        {error, Reason} ->
            {stop, {observe_ra_not_formed, Reason}}
    end.

handle_call(_Req, _From, St) ->
    {reply, {error, unsupported}, St}.
handle_cast(_Msg, St) ->
    {noreply, St}.
handle_info(_Info, St) ->
    {noreply, St}.
terminate(_Reason, _St) ->
    ok.
code_change(_OldVsn, St, _Extra) ->
    {ok, St}.

%%%_* Internal --------------------------------------------------------------

%% Writes go through this node's ra server; ra redirects to the leader. This is
%% the ONLY consensus round, and it happens only on register/deregister/checkpoint
%% -- never on a read.
command(Op, Timeout) ->
    case whereis(?SERVER) of
        undefined ->
            {error, not_running};
        _Pid ->
            try ra:process_command({?SERVER, node()}, Op, Timeout) of
                {ok, Reply, _Leader} -> Reply;
                {timeout, _} -> {error, no_quorum};
                {error, Reason} -> {error, Reason}
            catch
                Class:Reason ->
                    {error, {observe_ra_unavailable, {Class, Reason}}}
            end
    end.

%% `application:ensure_all_started(ra)' starts the supervisor but not its default
%% system; `ra:start_server/2' needs the system registered. A stale default system
%% is left alone -- it is already using whatever data_dir is configured.
ensure_ra_system() ->
    case ra_system:fetch(default) of
        undefined ->
            case ra_system:start_default() of
                {ok, _} -> ok;
                {error, {already_started, _}} -> ok;
                {error, Reason} -> {error, {ra_system, Reason}}
            end;
        _ ->
            ok
    end.

%% True when this node's ra server is already running. In a multi-node
%% deployment the first node's bootstrap starts every member over rpc, so the
%% other nodes only attach: calling `start_or_restart_cluster/5' there would try
%% to form a *second* cluster and answer `cluster_not_formed'.
ensure_group(Ids, Machine) ->
    case whereis(?SERVER) of
        Pid when is_pid(Pid) ->
            {ok, [], []};
        undefined ->
            try ra:start_or_restart_cluster(default, ?CLUSTER, Machine, Ids) of
                {ok, Started, NotStarted} ->
                    {ok, Started, NotStarted};
                {error, Reason} ->
                    {error, Reason}
            catch
                %% A rejoining node whose peers never went down: the local
                %% server has restarted and will catch up from the leader.
                error:{badmatch, {error, {already_started, _}}} ->
                    case whereis(?SERVER) of
                        Pid when is_pid(Pid) -> {ok, [], []};
                        undefined -> {error, {restart_failed, already_started}}
                    end
            end
    end.

%% Seed the local mirror from the committed machine state WITHOUT a log write:
%% `ra:local_query/2' reads the local ra server's state (it may be stale, which
%% is fine -- the mirror is eventually consistent by construction).
hydrate_mirror() ->
    try ra:local_query({?SERVER, node()}, fun(S) -> S end, timeout()) of
        {ok, {_IdxTerm, State}, _Leader} when is_map(State) ->
            coap_observe_ra_machine:clear_mirror(),
            maps:foreach(fun(K, R) ->
                                 coap_observe_ra_machine:mirror_put(K, R)
                         end, State),
            ok;
        _ ->
            ok
    catch
        _:_ ->
            ok
    end.

local_first(Ids) ->
    {Local, Remote} = lists:partition(
                        fun({_Name, N}) -> N =:= node() end, Ids),
    Local ++ Remote.

members_env() ->
    case application:get_env(broker_cluster, members, []) of
        [] -> [node()];
        Members when is_list(Members) -> Members
    end.

timeout() ->
    application:get_env(broker_cluster, quorum_timeout_ms, 5000).
