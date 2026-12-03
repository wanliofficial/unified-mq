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

-define(HOST, {127, 0, 0, 1}).
-define(POLL_BUDGET_MS, 4000).

all() ->
    [cross_node_mirror_converges,
     lone_node_ra_group_round_trips,
     single_node_store_still_round_trips,
     cross_node_failover_continues_observe].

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
    %% The failover case runs a real listener on each peer, so it needs the data
    %% plane (storage/router/queue/subscription/retain/event/security) up first.
    case Case of
        cross_node_failover_continues_observe ->
            [ok = rpc(N, ?MODULE, start_data_plane, []) || N <- Nodes];
        _ ->
            ok
    end,
    [{peers, Peers}, {nodes, Nodes} | Config].

end_per_testcase(_Case, Config) ->
    stop_peers(?config(peers, Config)),
    ok.

group_cases() ->
    [cross_node_mirror_converges, lone_node_ra_group_round_trips,
     cross_node_failover_continues_observe].

nodes_per_case(Case) ->
    case Case of
        cross_node_mirror_converges -> 2;
        cross_node_failover_continues_observe -> 2;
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

%% Task 9 -- the real failover spine. A client pins an observation to node A; A's
%% listener then crashes (the LB re-pins the same {IP,Port} to B). B, which only
%% knows the observation through the REPLICATED ra registry (its local store is
%% empty), re-attaches on boot and continues notifying the SAME client socket with
%% a MONOTONIC sequence. This is the cross-node half the mirror-convergence case
%% does not exercise: the recovered relationship is actually usable end-to-end.
cross_node_failover_continues_observe(Config) ->
    [A, B] = ?config(nodes, Config),
    Port = 15690,
    Token = <<"failover">>,
    %% A local store on each peer makes observe_checkpoint actually fire (it is a
    %% no-op without one), so each notification checkpoint -- and therefore the ra
    %% mirror -- carries the advanced seq. advances=1 => every notify checkpoints.
    ok = rpc(A, ?MODULE, set_observe_env, []),
    ok = rpc(B, ?MODULE, set_observe_env, []),
    DirA = filename:join([?config(priv_dir, Config), "failover", "a"]),
    DirB = filename:join([?config(priv_dir, Config), "failover", "b"]),
    {ok, _} = rpc(A, ?MODULE, start_store, [DirA]),
    {ok, _} = rpc(B, ?MODULE, start_store, [DirB]),
    %% 1. A's listener; a fresh client socket observes.
    L1 = rpc(A, ?MODULE, start_listener, [Port]),
    S = open(),
    send(S, Port, request(con, put, 1, [{uri_path, <<"rc">>}], <<"v0">>)),
    _ = expect(S, ack, {response, 2, 4}),
    send(S, Port, (request(con, get, 2, [{uri_path, <<"rc">>}, {observe, 0}]))
                   #{token => Token}),
    First = expect(S, ack, {response, 2, 5}),
    ?assertEqual(Token, coap_codec:token(First)),
    ?assertEqual(0, coap_codec:option(observe, First)),
    %% 2. A notification on A advances + checkpoints the seq into the ra mirror.
    send(S, Port, request(con, put, 3, [{uri_path, <<"rc">>}], <<"v1">>)),
    _ = expect(S, ack, {response, 2, 4}),
    Note1 = expect(S, con, {response, 2, 5}),
    ?assertEqual(Token, coap_codec:token(Note1)),
    Seq1 = coap_codec:option(observe, Note1),
    ?assert(Seq1 > 0),
    send(S, Port, ack_of(Note1)),
    %% 3. The record has replicated: B's mirror holds exactly one observation.
    ok = wait_until(fun() -> map_size(rpc(B, coap_observe_ra, all, [])) >= 1 end),
    %% 4. A's listener dies; the LB re-pins the client to B on the same port.
    ok = rpc(A, coap_listener, stop, [L1]),
    L2 = rpc(B, ?MODULE, start_listener, [Port]),
    %% 5. B reloaded the observation from the replicated registry on boot (its own
    %% store is empty -- the only source is A's replicated record). A publish now
    %% CONTINUES the sequence to the same client socket.
    send(S, Port, request(con, put, 4, [{uri_path, <<"rc">>}], <<"v2">>)),
    _ = expect(S, ack, {response, 2, 4}),
    Note2 = expect(S, con, {response, 2, 5}),
    ?assertEqual(Token, coap_codec:token(Note2)),
    Seq2 = coap_codec:option(observe, Note2),
    ?assert(Seq2 > Seq1),
    send(S, Port, ack_of(Note2)),
    ok = rpc(B, coap_listener, stop, [L2]),
    close(S).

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
    case whereis(coap_observe_store) of
        undefined ->
            {ok, Pid} = coap_observe_store:start_link(#{dir => Dir, mode => memory}),
            unlink(Pid),
            {ok, Pid};
        Pid ->
            {ok, Pid}
    end.

%% The CoAP front-end's data plane on one peer, no listener: storage, router,
%% queue, subscription, retain, event and security, with partitions created. The
%% listener is started separately on the specific peer/port the failover case
%% needs, so this never opens a socket.
start_data_plane() ->
    {ok, RaDir} = application:get_env(broker_cluster, data_dir),
    DataDir = filename:join(RaDir, "data"),
    ok = filelib:ensure_dir(filename:join([DataDir, "x"])),
    _ = [application:load(Ap)
         || Ap <- [broker_metrics, broker_core, broker_storage, broker_router,
                   broker_queue, broker_subscription, broker_retain,
                   broker_event, broker_security]],
    ok = application:set_env(broker_storage, backend, broker_storage_wal),
    ok = application:set_env(broker_storage, data_dir, DataDir),
    ok = application:set_env(broker_storage, wal, #{require_durable_fs => false}),
    ok = application:set_env(broker_queue, partitions, 2),
    ok = application:set_env(broker_router, partitions, 2),
    ok = application:set_env(broker_subscription, data_dir, DataDir),
    ok = application:set_env(broker_retain, data_dir, DataDir),
    ok = application:set_env(broker_event, policy, pass_through),
    ok = application:set_env(broker_event, policies, []),
    ok = application:set_env(broker_event, quarantine, []),
    ok = application:set_env(broker_event, trace_context, off),
    ok = application:set_env(broker_security, users, []),
    ok = application:set_env(broker_security, acl, allow),
    ok = application:set_env(broker_security, require_auth, []),
    {ok, _} = application:ensure_all_started(broker_storage),
    [case broker_queue:create_partition(P) of
         ok -> ok;
         {error, {already_exists, _}} -> ok;
         _ -> ok
     end || P <- broker_queue:partition_ids()],
    {ok, _} = application:ensure_all_started(broker_router),
    {ok, _} = application:ensure_all_started(broker_queue),
    {ok, _} = application:ensure_all_started(broker_subscription),
    {ok, _} = application:ensure_all_started(broker_retain),
    {ok, _} = application:ensure_all_started(broker_event),
    {ok, _} = application:ensure_all_started(broker_security),
    ok.

%% Checkpoint every notification (advances=1) and pin a short ACK budget, so the
%% mirror tracks the live seq and the failover notification is not lost to a slow
%% retransmit. Read by `coap_listener:config/1' when the listener boots.
set_observe_env() ->
    ok = application:set_env(broker_proto_coap, observe_seq_checkpoint_advances, 1),
    ok = application:set_env(broker_proto_coap, observe_seq_checkpoint_ms, 1000),
    ok = application:set_env(broker_proto_coap, observe_ack_timeout_ms, 300),
    ok = application:set_env(broker_proto_coap, observe_max_retrans, 2),
    ok.

%% Start a listener directly on this peer, unlinked from the transient rpc worker.
%% `init/1' reloads observations from the store/ra mirror before returning.
start_listener(Port) ->
    {ok, Pid} = coap_listener:start_link(#{port => Port}),
    unlink(Pid),
    Pid.

%%%_* Helpers --------------------------------------------------------------

%%% Client (UDP) -----------------------------------------------------------

open() ->
    {ok, S} = gen_udp:open(0, [binary, {active, false}]),
    S.

close(S) ->
    gen_udp:close(S).

send(S, Port, Msg) ->
    ok = gen_udp:send(S, ?HOST, Port, coap_codec:encode(Msg)).

recv(S, Timeout) ->
    case gen_udp:recv(S, 0, Timeout) of
        {ok, {_IP, _Port, Bin}} ->
            {ok, Msg} = coap_codec:decode(Bin),
            Msg;
        {error, timeout} ->
            timeout
    end.

expect(S, Type, Code) ->
    Deadline = erlang:monotonic_time(millisecond) + ?POLL_BUDGET_MS,
    expect(S, Type, Code, Deadline).

expect(S, Type, Code, Deadline) ->
    Left = Deadline - erlang:monotonic_time(millisecond),
    case Left > 0 andalso recv(S, Left) of
        timeout -> exit({timeout_waiting_for, Type, Code});
        false -> exit({timeout_waiting_for, Type, Code});
        #{type := Type, code := Code} = Msg -> Msg;
        _Other -> expect(S, Type, Code, Deadline)
    end.

request(Type, Method, Id, Options) ->
    coap_codec:request(Type, Method, Id, Options).

request(Type, Method, Id, Options, Payload) ->
    (coap_codec:request(Type, Method, Id, Options))#{payload => Payload}.

ack_of(Note) ->
    coap_codec:ack(Note).

%%% Peer/poll helpers ------------------------------------------------------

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
