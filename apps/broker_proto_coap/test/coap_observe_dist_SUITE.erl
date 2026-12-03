%% @doc S11-F Task 8: the CoAP Observe registry replicated across nodes via ra.
%%
%% Two real peer nodes (OTP `peer:start_link/1', the same machinery the
%% broker_cluster dist suites use) form a 2-voter ra group with the observe
%% registry state machine. The proof is cross-node visibility:
%%
%%   1. node A writes one observe record through `coap_observe_ra:put/2';
%%   2. node B's LOCAL MIRROR converges to that record (eventual consistency --
%%      the read never touches ra);
%%   3. a delete on A removes it from B's mirror too;
%%   4. with no group configured the Phase 1 `coap_observe_store' still
%%      round-trips (single-node semantics unchanged), and a lone node can also
%%      run the facade as a 1-voter group.
%%
%% Every port is ephemeral; no project port is touched. `peer' is OTP stdlib, so
%% the peers are contacted by their real names over the distribution. As in the
%% other dist suites, the cookie is left alone: before distribution starts
%% `erlang:get_cookie()' answers `nocookie', and re-applying that after
%% `net_kernel:start/1' breaks peer authentication.
-module(coap_observe_dist_SUITE).

-compile([export_all, nowarn_export_all]).

-include_lib("common_test/include/ct.hrl").
-include_lib("stdlib/include/assert.hrl").

all() ->
    [cross_node_mirror_converges,
     lone_node_ra_group_round_trips,
     single_node_store_still_round_trips].

%%%_* Fixtures --------------------------------------------------------------

init_per_suite(Config) ->
    case node() of
        nonode@nohost ->
            case net_kernel:start([unifiedmq_s11f_ct, shortnames]) of
                {ok, _} -> [{started_net, true} | Config];
                {error, Reason} ->
                    ct:fail({cannot_start_distribution, check_epmd, Reason})
            end;
        _ ->
            [{started_net, false} | Config]
    end.

end_per_suite(Config) ->
    case ?config(started_net, Config) of
        true -> _ = net_kernel:stop(), ok;
        _ -> ok
    end.

init_per_testcase(Case, Config) ->
    Peers = start_peers(Case, Config),
    Nodes = [maps:get(node, P) || P <- Peers],
    %% Every peer agrees on this group's membership. `coap_observe_ra:init/1'
    %% reads it (default `[node()]' when unset).
    [ok = rpc(N, application, set_env, [broker_cluster, members, Nodes])
     || N <- Nodes],
    case lists:member(Case, group_cases()) of
        true ->
            %% Bootstrap from the first node: ra starts every member over rpc.
            %% The remaining nodes only attach, so call them afterwards.
            ok = rpc(hd(Nodes), coap_observe_ra, ensure_running, []),
            [ok = rpc(N, coap_observe_ra, ensure_running, []) || N <- tl(Nodes)],
            [true = rpc(N, coap_observe_ra, running, []) || N <- Nodes];
        false ->
            ok
    end,
    [{peers, Peers}, {nodes, Nodes} | Config].

end_per_testcase(_Case, Config) ->
    stop_peers(?config(peers, Config)),
    ok.

group_cases() ->
    [cross_node_mirror_converges, lone_node_ra_group_round_trips].

nodes_per_case(Case) ->
    case Case of
        cross_node_mirror_converges -> 2;
        _ -> 1
    end.

%%%_* Cases ----------------------------------------------------------------

%% The acceptance spine: A writes through ra, B reads its own local mirror.
cross_node_mirror_converges(Config) ->
    [A, B] = ?config(nodes, Config),
    Key = {endpoint, {{127, 0, 0, 1}, 5000, <<"tok-a">>}},
    Rec = coap_observe_registry:register(
            Key, #{dest => <<"sensors/temp">>, tenant => <<"t1">>,
                   max_age => 30}, 0, 1111),
    ok = rpc(A, coap_observe_ra, put, [Key, Rec]),
    %% The leader applied it before `put' returned; B is a follower and gets it
    %% asynchronously. Poll the LOCAL mirror (no ra round-trip on the read).
    ok = wait_until(fun() ->
                        rpc(B, coap_observe_ra, lookup, [Key]) =:= {ok, Rec}
                    end),
    ?assertEqual({ok, Rec}, rpc(B, coap_observe_ra, lookup, [Key])),
    ?assertEqual(#{Key => Rec}, rpc(B, coap_observe_ra, all, [])),
    %% A delete is a registry mutation too: B must converge back to empty.
    ok = rpc(A, coap_observe_ra, delete, [Key]),
    ok = wait_until(fun() ->
                        rpc(B, coap_observe_ra, lookup, [Key]) =:= error
                    end),
    ?assertEqual(#{}, rpc(B, coap_observe_ra, all, [])).

%% A lone node (members == [node()]) forms a 1-voter group: writes commit
%% locally and reads round-trip immediately. This is the "facade still works with
%% no cluster" half of the fallback requirement.
lone_node_ra_group_round_trips(Config) ->
    [N] = ?config(nodes, Config),
    Key = {endpoint, {{127, 0, 0, 1}, 5001, <<"tok-solo">>}},
    Rec = coap_observe_registry:register(
            Key, #{dest => <<"sensors/one">>, tenant => <<"t1">>,
                   max_age => 30}, 3, 2222),
    ok = rpc(N, coap_observe_ra, put, [Key, Rec]),
    ?assertEqual({ok, Rec}, rpc(N, coap_observe_ra, lookup, [Key])),
    ?assertEqual(#{Key => Rec}, rpc(N, coap_observe_ra, all, [])),
    ok = rpc(N, coap_observe_ra, delete, [Key]),
    ?assertEqual(error, rpc(N, coap_observe_ra, lookup, [Key])),
    ?assertEqual(#{}, rpc(N, coap_observe_ra, all, [])).

%% With no ra group the Phase 1 store is untouched: the same put/lookup/delete
%% round-trip works against `coap_observe_store'.
single_node_store_still_round_trips(Config) ->
    [N] = ?config(nodes, Config),
    ?assertEqual(false, rpc(N, coap_observe_ra, running, [])),
    Dir = filename:join([?config(priv_dir, Config), "solo-store"]),
    {ok, _Pid} = rpc(N, ?MODULE, start_store, [Dir]),
    Key = {endpoint, {{127, 0, 0, 1}, 5002, <<"tok-store">>}},
    Rec = coap_observe_registry:register(
            Key, #{dest => <<"sensors/two">>, tenant => <<"t1">>,
                   max_age => 30}, 0, 3333),
    ok = rpc(N, coap_observe_store, put, [coap_observe_store, Key, Rec]),
    ?assertEqual({ok, Rec},
                 rpc(N, coap_observe_store, lookup, [coap_observe_store, Key])),
    ?assertEqual(#{Key => Rec},
                 rpc(N, coap_observe_store, all, [coap_observe_store])),
    ok = rpc(N, coap_observe_store, delete, [coap_observe_store, Key]),
    ?assertEqual(error,
                 rpc(N, coap_observe_store, lookup, [coap_observe_store, Key])),
    ?assertEqual(#{}, rpc(N, coap_observe_store, all, [coap_observe_store])).

%%%_* Peers ----------------------------------------------------------------

start_peers(Case, Config) ->
    N = nodes_per_case(Case),
    Names = [peer_name(Case, I) || I <- lists:seq(1, N)],
    SuiteDir = filename:dirname(code:which(?MODULE)),
    CodePaths = lists:usort([SuiteDir | [D || D <- code:get_path(), is_code_dir(D)]]),
    lists:reverse(
      lists:foldl(
        fun({I, Name}, Acc) ->
              DataDir = filename:join([?config(priv_dir, Config),
                                       atom_to_list(Case),
                                       "n" ++ integer_to_list(I), "ra"]),
              try
                  {ok, Pid, Node} = peer:start_link(
                                      #{name => Name,
                                        args => ["-pa" | CodePaths],
                                        wait_boot => 20000}),
                  ok = rpc(Node, prepare_peer, [DataDir]),
                  [#{pid => Pid, node => Node, data_dir => DataDir} | Acc]
              catch
                  Class:Reason:Stack ->
                      stop_peers(Acc),
                      erlang:raise(Class, Reason, Stack)
              end
        end, [], lists:zip(lists:seq(1, N), Names))).

stop_peers(Peers) ->
    lists:foreach(fun(#{pid := Pid}) ->
                          _ = try peer:stop(Pid) catch _:_ -> ok end
                  end, Peers),
    ok.

peer_name(Case, I) ->
    list_to_atom("s11f_" ++ sanitise(atom_to_list(Case)) ++ "_" ++ integer_to_list(I)).

is_code_dir(Dir) ->
    filename:basename(Dir) =:= "ebin".

sanitise(S) ->
    [case C of _ when C >= $a andalso C =< $z -> C;
                 _ when C >= $A andalso C =< $Z -> C;
                 _ when C >= $0 andalso C =< $9 -> C;
                 _ -> $_ end || C <- S].

%%%_* Peer-side setup (runs on the peer) ----------------------------------

prepare_peer(DataDir) ->
    _ = application:load(broker_cluster),
    ok = application:set_env(broker_cluster, data_dir, DataDir),
    ok = filelib:ensure_dir(filename:join(DataDir, "x")),
    %% ra must be up (and pointed at this node's directory) before another node
    %% can start our ra server over rpc during cluster bootstrap.
    {ok, _} = application:ensure_all_started(ra),
    application:set_env(ra, data_dir, filename:absname(DataDir)),
    case ra_system:fetch(default) of
        undefined ->
            case ra_system:start_default() of
                {ok, _} -> ok;
                {error, {already_started, _}} -> ok
            end;
        _ ->
            ok
    end.

%% Start the Phase 1 store for the fallback case, unlinked from the transient
%% rpc worker that runs this function.
start_store(Dir) ->
    {ok, Pid} = coap_observe_store:start_link(#{dir => Dir, mode => memory}),
    unlink(Pid),
    {ok, Pid}.

%%%_* Helpers --------------------------------------------------------------

wait_until(Pred) -> wait_until(Pred, 5000, 50).

wait_until(_Pred, 0, _Step) -> ct:fail({timeout, ?MODULE});
wait_until(Pred, Wait, Step) ->
    try Pred() of
        true -> ok;
        _ -> timer:sleep(Step), wait_until(Pred, Wait - Step, Step)
    catch
        _:_ -> timer:sleep(Step), wait_until(Pred, Wait - Step, Step)
    end.

rpc(Node, F, A) ->
    rpc(Node, ?MODULE, F, A).

rpc(Node, M, F, A) ->
    case rpc:call(Node, M, F, A, 30000) of
        {badrpc, Reason} -> ct:fail({badrpc, Node, M, F, Reason});
        Result -> Result
    end.
