%% @doc Pulsar subscription registry (S5).
%%
%% Pulsar subscriptions are broker-side state: a subscription has a cursor, a
%% set of attached consumers, per-consumer flow permits and per-message
%% acknowledgements. This gen_server owns that state for every
%% `{Tenant, Topic, Subscription}' pair on this node.
%%
%% How delivery works here:
%%   * every topic maps to broker partition 0 with destination `pulsar/<topic>'
%%     (the same trade-off Kafka makes for topic-relative offsets);
%%   * each subscription keeps `scan' (the next broker offset to read),
%%     `index' (how many records of this topic were seen up to `scan') and
%%     `next' (the next topic-relative entry id to deliver);
%%   * a 20 ms sweep reads forward from `scan', filters by destination and
%%     hands records to consumers that still have flow permits;
%%   * an ack removes the entry from `unacked'; entries that are never acked
%%     are re-queued in `redeliver' when their consumer goes away, so a
%%     reconnecting consumer sees them again.
%%
%% Deliberate v1 limits (documented in `docs/protocol-compatibility.md' §4.9):
%%   * cursor state is in memory and reset on broker restart;
%%   * no BookKeeper/ledger storage (ADR-006) -- messages live in
%%     `broker_queue' like every other protocol's;
%%   * no Key_Shared hash ranges, no transaction markers, no compaction.
-module(pulsar_subscriptions).

-behaviour(gen_server).

-export([start_link/0,
         subscribe/9, unsubscribe/5, flow/6, ack/7, negative_ack/6, close_consumer/6,
         seek/7, close/0, stats/0, sweep_now/0]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2,
         code_change/3]).

-include_lib("broker_core/include/broker_message.hrl").

-define(SWEEP_MS, 20).
-define(PARTITION, 0).
-define(EMPTY_PAGE, 32).

-record(st, {subs = #{} :: map(), identity_bytes = 0 :: non_neg_integer(),
             sweep_after :: term() | undefined,
             seek_waits = #{} :: map()}).

%%%_* API ----------------------------------------------------------------

start_link() ->
    gen_server:start_link({local, ?MODULE}, ?MODULE, [], []).

%% @doc Attach `Pid' as consumer `ConsumerId' of `{Topic, Sub}'. InitialPosition
%% is `earliest' or `latest' and only applies to a subscription's first
%% consumer.
%% Registry keys are `{Tenant, Topic, Sub}': cursor, consumer permits, unacked
%% messages, redelivery and seek state never cross an authenticated tenant.
subscribe(Tenant, Topic, Sub, Type, ConsumerId, Pid, Durable, InitialPosition,
          Authorize) ->
    gen_server:call(?MODULE, {subscribe, Tenant, Topic, Sub, Type, ConsumerId, Pid,
                              Durable, InitialPosition, Authorize}, 10000).

unsubscribe(Tenant, Topic, Sub, ConsumerId, ExpectedRegistration) ->
    gen_server:call(?MODULE, {unsubscribe, Tenant, Topic, Sub, ConsumerId,
                              ExpectedRegistration}, 10000).

flow(Tenant, Topic, Sub, ConsumerId, Permits, ExpectedRegistration) ->
    gen_server:call(?MODULE, {flow, Tenant, Topic, Sub, ConsumerId, Permits,
                              ExpectedRegistration}, 10000).

ack(Tenant, Topic, Sub, ConsumerId, AckType, Offsets, ExpectedRegistration) ->
    gen_server:call(?MODULE, {ack, Tenant, Topic, Sub, ConsumerId, AckType, Offsets,
                              ExpectedRegistration}, 10000).

negative_ack(Tenant, Topic, Sub, ConsumerId, Offsets, ExpectedRegistration) ->
    gen_server:call(?MODULE, {negative_ack, Tenant, Topic, Sub, ConsumerId, Offsets,
                              ExpectedRegistration}, 10000).

close_consumer(Tenant, Topic, Sub, ConsumerId, ExpectedRegistration, Owner) ->
    gen_server:call(?MODULE, {close_consumer, Tenant, Topic, Sub, ConsumerId,
                              ExpectedRegistration, Owner}, 10000).

seek(Tenant, Topic, Sub, ConsumerId, EntryId, ExpectedRegistration, CallerPid) ->
    gen_server:call(?MODULE, {seek, Tenant, Topic, Sub, ConsumerId, EntryId,
                              ExpectedRegistration, CallerPid}, 10000).

close() ->
    gen_server:stop(?MODULE).

%% @doc Test/ops view of the registry.
stats() ->
    gen_server:call(?MODULE, stats, 10000).

sweep_now() ->
    gen_server:call(?MODULE, sweep_now, 10000).

%%%_* gen_server ---------------------------------------------------------

init([]) ->
    schedule_sweep(),
    {ok, #st{}}.

handle_call({subscribe, Tenant, Topic, Sub, Type, ConsumerId, Pid, Durable, InitialPos,
             Authorize}, _From, #st{subs = Subs} = St) ->
    %% The connection's precheck may have run before this call was queued.
    %% Authorize again in the registry process, before creating a subscription,
    %% allocating a monitor or attaching a consumer.
    case authorize_allowed(Authorize) of
        false -> {reply, {error, 4}, St};
        true ->
            Key = {Tenant, Topic, Sub},
            case maps:find(Key, Subs) of
                {ok, S} ->
                    case can_join(S, Type) of
                        false ->
                            {reply, {error, 5}, St};        % ConsumerBusy
                        true ->
                            case add_consumer(S, ConsumerId, Pid, Authorize) of
                                {ok, Registration, S1} ->
                                    {reply, {ok, Registration},
                                     St#st{subs = (Subs#{Key := S1})}};
                                {error, Code} -> {reply, {error, Code}, St}
                            end
                    end;
                error ->
                    IdentityBytes = subscription_identity_bytes(Topic, Sub),
                    case map_size(Subs) >= max_subscriptions() orelse
                         St#st.identity_bytes + IdentityBytes >
                             max_subscription_identity_bytes() of
                        true -> {reply, {error, 5}, St};
                        false ->
                            case new_sub(Tenant, Topic, Sub, Type, Durable, InitialPos) of
                                {ok, S0} ->
                                    case add_consumer(S0, ConsumerId, Pid, Authorize) of
                                        {ok, Registration, S1} ->
                                            {reply, {ok, Registration},
                                             St#st{subs = (Subs#{Key => S1}),
                                                    identity_bytes = St#st.identity_bytes + IdentityBytes}};
                                        {error, Code} -> {reply, {error, Code}, St}
                                    end;
                                {error, _Reason} ->
                                    {reply, {error, 0}, St}
                            end
                    end
            end
    end;
handle_call({unsubscribe, Tenant, Topic, Sub, ConsumerId, ExpectedRegistration}, _From,
            #st{subs = Subs, seek_waits = Waits} = St) ->
    Key = {Tenant, Topic, Sub},
    case maps:find(Key, Subs) of
        error ->
            {reply, {error, 12}, St};
        {ok, S} ->
            case current_consumer(S, ConsumerId, ExpectedRegistration) of
                error ->
                    {reply, {error, 13}, St};
                {ok, Info} ->
                    case consumer_allowed(Info) of
                        false -> {reply, {error, 4}, St};
                        true ->
                            Consumers = maps:get(consumers, S),
                            Registrations = maps:map(
                                             fun(_Id, C) ->
                                                     maps:get(registration, C)
                                             end, Consumers),
                            maps:foreach(
                              fun(_Id, C) ->
                                      maps:get(pid, C) !
                                        {pulsar_unsubscribe, Topic, Sub,
                                         Registrations}
                              end, Consumers),
                            _ = lists:foreach(
                                  fun(C) ->
                                          erlang:demonitor(maps:get(ref, C), [flush])
                                  end, maps:values(Consumers)),
                            demonitor_orphans(S),
                            {reply, ok,
                             St#st{subs = maps:remove(Key, Subs),
                                    identity_bytes = St#st.identity_bytes -
                                                      subscription_identity_bytes(Topic, Sub),
                                    seek_waits = cancel_seek_waits(Key, Waits)}}
                    end
            end
    end;
handle_call({close_consumer, Tenant, Topic, Sub, ConsumerId,
             ExpectedRegistration, Owner}, _From, St) ->
    case current_consumer_for(Tenant, Topic, Sub, ConsumerId,
                              ExpectedRegistration, Owner, St) of
        error -> {reply, {error, 13}, St};
        ok -> {reply, ok, do_close_consumer(Tenant, Topic, Sub, ConsumerId, St)}
    end;
handle_call({flow, Tenant, Key0, Sub0, ConsumerId, Permits, ExpectedRegistration}, _From, St) ->
    case pump(Tenant, Key0, Sub0, ConsumerId, Permits, ExpectedRegistration, St) of
        {ok, St1} -> {reply, ok, St1};
        {error, Code} -> {reply, {error, Code}, St}
    end;
handle_call({ack, Tenant, Topic, Sub, ConsumerId, AckType, Offsets,
             ExpectedRegistration}, _From, St) ->
    Key = {Tenant, Topic, Sub},
    case maps:find(Key, St#st.subs) of
        error ->
            {reply, {error, 12}, St};
        {ok, S} ->
            case current_consumer(S, ConsumerId, ExpectedRegistration) of
                error ->
                    {reply, {error, 13}, St};
                {ok, Info} ->
                    case consumer_allowed(Info) of
                        false -> {reply, {error, 4}, St};
                        true ->
                            S1 = do_ack(S, ConsumerId, AckType, Offsets),
                            {reply, ok, St#st{subs = ((St#st.subs)#{Key := S1})}}
                    end
            end
    end;
handle_call({negative_ack, Tenant, Topic, Sub, ConsumerId, Offsets,
             ExpectedRegistration}, _From, St) ->
    Key = {Tenant, Topic, Sub},
    case maps:find(Key, St#st.subs) of
        error ->
            {reply, {error, 12}, St};
        {ok, S} ->
            case current_consumer(S, ConsumerId, ExpectedRegistration) of
                error ->
                    {reply, {error, 13}, St};
                {ok, Info} ->
                    case consumer_allowed(Info) of
                        false -> {reply, {error, 4}, St};
                        true ->
                            S1 = do_negative_ack(S, ConsumerId, Offsets),
                            {reply, ok, St#st{subs = ((St#st.subs)#{Key := S1})}}
                    end
            end
    end;
handle_call({seek, Tenant, Topic, Sub, ConsumerId, EntryId,
             ExpectedRegistration, CallerPid}, From,
            #st{subs = Subs, seek_waits = Waits} = St) ->
    Key = {Tenant, Topic, Sub},
    case is_process_alive(element(1, From)) andalso is_process_alive(CallerPid) of
        false -> {reply, {error, 13}, St};
        true ->
            case maps:find(Key, Subs) of
                error ->
                    {reply, {error, 12}, St};
                {ok, S} ->
                    case current_consumer(S, ConsumerId, ExpectedRegistration) of
                        error ->
                            {reply, {error, 13}, St};
                        {ok, Info} ->
                            %% Reauthorize after any queueing delay and before resetting
                            %% scan/index/next, unacked or redelivery state.
                            case consumer_allowed(Info) of
                                false -> {reply, {error, 4}, St};
                                true ->
                                    case seek_position(EntryId, maps:get(destination, S)) of
                                        {ok, {Scan1, Index1, Next1}} ->
                                            Consumers = maps:get(consumers, S),
                                            %% The seeking consumer is detached instead of
                                            %% re-registered. The adapter answers SUCCESS and a
                                            %% CommandCloseConsumer; the client then drops the
                                            %% consumer and resubscribes from the cursor reset
                                            %% below. Every *other* consumer keeps its place and
                                            %% gets a fresh registration so deliveries already
                                            %% queued before the seek are fenced out.
                                            Others = maps:remove(ConsumerId, Consumers),
                                            Registrations = maps:map(
                                                              fun(_Id, _C) -> make_ref() end,
                                                              Others),
                                            Consumers1 = maps:map(
                                                           fun(Id, C) ->
                                                                   C#{registration :=
                                                                          maps:get(Id, Registrations)}
                                                           end, Others),
                                            Generation = maps:get(generation, S, 0) + 1,
                                            S1 = detach_consumer(
                                                   ConsumerId, Info,
                                                   S#{consumers := Consumers1,
                                                      generation => Generation,
                                                      scan := Scan1, index := Index1,
                                                      next := Next1,
                                                      unacked := #{}, redeliver := [],
                                                      deadlines := queue:new()}),
                                            Pids = lists:foldl(
                                                     fun(C, Acc) ->
                                                             Pid = maps:get(pid, C),
                                                             case Pid =:= CallerPid of
                                                                 true -> Acc;
                                                                 false ->
                                                                     maps:update_with(Pid,
                                                                                      fun(N) -> N + 1 end,
                                                                                      1, Acc)
                                                             end
                                                     end, #{}, maps:values(Consumers1)),
                                            Reply = {ok, Generation, Registrations},
                                            case map_size(Pids) of
                                                0 ->
                                                    {reply, Reply,
                                                     St#st{subs = (Subs#{Key := S1})}};
                                                _ ->
                                                    Barrier = make_ref(),
                                                    maps:foreach(
                                                      fun(Id, C) ->
                                                              maps:get(pid, C) !
                                                                {pulsar_registration, Id, Topic, Sub,
                                                                 maps:get(registration, C),
                                                                 maps:get(Id, Registrations), Barrier}
                                                      end, Others),
                                                    erlang:send_after(
                                                      2000, self(),
                                                      {seek_barrier_timeout, Barrier}),
                                                    Wait = #{from => From, pids => Pids,
                                                             reply => Reply, key => Key},
                                                    {noreply,
                                                     St#st{subs = (Subs#{Key := S1}),
                                                           seek_waits = (Waits#{Barrier => Wait})}}
                                            end;
                                        {error, _Reason} ->
                                            {reply, {error, 0}, St}
                                    end
                            end
                    end
            end
    end;
handle_call(sweep_now, _From, #st{subs = Subs, sweep_after = After} = St) ->
    {_Budget, Subs1, After1} =
        sweep_subs(sweep_order(Subs, After), max_deliveries_per_sweep(),
                   max_scanned_per_sweep(), max_expirations_per_sweep(), Subs, After),
    {reply, {Subs1, After1}, St#st{subs = Subs1, sweep_after = After1}};
handle_call(stats, _From, #st{subs = Subs} = St) ->
    Reply = [{Tenant, Topic, Sub,
              map_size(maps:get(consumers, S)),
              maps:get(next, S),
              maps:get(scan, S),
              map_size(maps:get(unacked, S)),
              length(maps:get(redeliver, S))}
             || {{Tenant, Topic, Sub}, S} <- maps:to_list(Subs)],
    {reply, Reply, St};
handle_call(_Req, _From, St) ->
    {reply, {error, unsupported}, St}.

handle_cast(_Msg, St) ->
    {noreply, St}.

cancel_seek_waits(Key, Waits) ->
    maps:fold(
      fun(_Barrier, #{key := WaitKey, from := From}, Acc) when WaitKey =:= Key ->
              gen_server:reply(From, {error, 12}),
              Acc;
         (Barrier, Wait, Acc) ->
              maps:put(Barrier, Wait, Acc)
      end, #{}, Waits).

prune_seek_pid(Pid, Waits, Count) ->
    maps:fold(
      fun(Barrier, #{pids := Pids} = Wait, Acc) ->
              case maps:find(Pid, Pids) of
                  error ->
                      Acc#{Barrier => Wait};
                  {ok, Pending} ->
                      Rest = case Count of
                                 all -> #{};
                                 _ when Pending =< Count -> #{};
                                 _ -> Pids#{Pid := Pending - Count}
                             end,
                      case map_size(Rest) of
                          0 ->
                              gen_server:reply(maps:get(from, Wait),
                                               maps:get(reply, Wait)),
                              Acc;
                          _ ->
                              Acc#{Barrier => Wait#{pids := Rest}}
                      end
              end
      end, #{}, Waits).

handle_info({pulsar_registration_applied, Barrier, Pid},
            #st{seek_waits = Waits} = St) ->
    case maps:find(Barrier, Waits) of
        {ok, #{pids := Pids} = Wait} ->
            Rest = maps:update_with(Pid, fun(N) -> N - 1 end, 0, Pids),
            Pids1 = case Rest of
                        #{Pid := 0} -> maps:remove(Pid, Rest);
                        _ -> Rest
                    end,
            Waits1 = case map_size(Pids1) of
                         0 ->
                             gen_server:reply(maps:get(from, Wait), maps:get(reply, Wait)),
                             maps:remove(Barrier, Waits);
                         _ -> Waits#{Barrier := Wait#{pids := Pids1}}
                     end,
            {noreply, St#st{seek_waits = Waits1}};
        error ->
            {noreply, St}
    end;
handle_info({seek_barrier_timeout, Barrier}, #st{seek_waits = Waits} = St) ->
    case maps:take(Barrier, Waits) of
        {#{from := From, reply := Reply}, Waits1} ->
            gen_server:reply(From, Reply),
            {noreply, St#st{seek_waits = Waits1}};
        error ->
            {noreply, St}
    end;
handle_info(sweep, #st{subs = Subs, sweep_after = After} = St) ->
    {_Budget, Subs1, After1} =
        sweep_subs(sweep_order(Subs, After), max_deliveries_per_sweep(),
                   max_scanned_per_sweep(), max_expirations_per_sweep(), Subs, After),
    schedule_sweep(),
    {noreply, St#st{subs = Subs1, sweep_after = After1}};
handle_info({'DOWN', Ref, process, Pid, _Reason},
            #st{subs = Subs, identity_bytes = IdentityBytes,
                seek_waits = Waits} = St) ->
    Subs1 = maps:fold(
              fun(Key, S0, Acc) ->
                      S1 = drop_orphan(Ref, drop_pid(S0, Pid)),
                      case map_size(maps:get(consumers, S1)) =:= 0 andalso
                           maps:get(durable, S1) =:= false of
                          true ->
                              %% Other detach monitors of this subscription
                              %% belong to connections that may outlive it.
                              demonitor_orphans(S1),
                              Acc;
                          false -> Acc#{Key => S1}
                      end
              end, #{}, Subs),
    RemovedBytes = lists:sum([subscription_identity_bytes(Topic, Sub) ||
                              {Key = {_Tenant, Topic, Sub}, _S} <- maps:to_list(Subs),
                              not maps:is_key(Key, Subs1)]),
    {noreply, St#st{subs = Subs1,
                    identity_bytes = IdentityBytes - RemovedBytes,
                    seek_waits = prune_seek_pid(Pid, Waits, all)}};
handle_info(_Other, St) ->
    {noreply, St}.

terminate(_Reason, _St) ->
    ok.

code_change(_OldVsn, St, _Extra) ->
    {ok, St}.

%%%_* Subscription state -------------------------------------------------

new_sub(Tenant, Topic, Sub, Type, Durable, InitialPosition) ->
    Destination = destination(Topic),
    case initial_scan(InitialPosition, Destination) of
        {ok, {Scan, Index}} ->
            {ok, #{tenant => Tenant,
                   topic => Topic,
                   subscription => Sub,
                   destination => Destination,
                   type => Type,
                   durable => Durable,
                   consumers => #{},
                   %% Monitor refs kept for consumers that a SEEK detached:
                   %% the subscription survives the detach, but the ref still
                   %% has to fire so a dead connection drops a non-durable
                   %% subscription. `{Ref, Pid, ConsumerId}'; pruned per consumer
                   %% on resubscribe, and by ref on DOWN.
                   orphans => [],
                   active => undefined,
                   unacked => #{},
                   deadlines => queue:new(),
                   redeliver => [],
                   scan => Scan,
                   index => Index,
                   next => Index}};
        {error, _} = Error -> Error
    end.

initial_scan(earliest, _Destination) ->
    case high_watermark() of
        {ok, High} ->
            case count_page(0, High, undefined, 0) of
                {ok, _} -> {ok, {0, 0}};
                Error -> Error
            end;
        Error -> Error
    end;
initial_scan(latest, Destination) ->
    case high_watermark() of
        {ok, High} ->
            case count_topic(Destination, High) of
                {ok, Index} -> {ok, {High, Index}};
                Error -> Error
            end;
        Error -> Error
    end.

can_join(#{type := Existing, consumers := Consumers}, Type) ->
    case Type =:= exclusive orelse Existing =:= exclusive of
        true -> Type =:= Existing andalso map_size(Consumers) =:= 0;
        false -> Type =:= Existing
    end.

add_consumer(S, ConsumerId, Pid, Authorize) ->
    S0 = prune_orphans(Pid, ConsumerId, S),
    Consumers = maps:get(consumers, S0),
    case maps:is_key(ConsumerId, Consumers) of
        true -> {error, 5};
        false ->
            Ref = erlang:monitor(process, Pid),
            Registration = make_ref(),
            Info = #{pid => Pid,
                     ref => Ref,
                     registration => Registration,
                     permits => 0,
                     authorize => Authorize},
            S1 = S0#{consumers := Consumers#{ConsumerId => Info}},
            {ok, Registration, elect_active(S1)}
    end.

elect_active(#{type := Type, consumers := Consumers} = S) ->
    case Type of
        failover ->
            case maps:keys(Consumers) of
                [] -> S#{active := undefined};
                Ids -> S#{active := lists:min(Ids)}
            end;
        _ -> S
    end.

drop_pid(S, Pid) ->
    Ids = lists:sort([Id || {Id, #{pid := P}} <- maps:to_list(maps:get(consumers, S)),
                            P =:= Pid]),
    lists:foldl(fun(Id, Acc) -> close_consumer_state(Acc, Id) end, S, Ids).

%%%_* Delivery ------------------------------------------------------------

sweep_order(Subs, After) ->
    Entries = lists:keysort(1, maps:to_list(Subs)),
    case After of
        undefined -> Entries;
        _ -> [E || E = {K, _} <- Entries, K > After] ++
             [E || E = {K, _} <- Entries, K =< After]
    end.

sweep_subs([], Budget, Scans, Expirations, Subs, After)
  when map_size(Subs) > 0, Budget > 0, Scans > 0, Expirations > 0 ->
    sweep_subs(sweep_order(Subs, After), Budget, Scans, Expirations, Subs, After);
sweep_subs([], Budget, _Scans, _Expirations, Subs, After) ->
    {Budget, Subs, After};
sweep_subs(_Entries, 0, _Scans, _Expirations, Subs, After) ->
    {0, Subs, After};
sweep_subs(_Entries, _Budget, 0, _Expirations, Subs, After) ->
    {0, Subs, After};
sweep_subs(_Entries, _Budget, _Scans, 0, Subs, After) ->
    {0, Subs, After};
sweep_subs([{Key, S} | Rest], Budget, Scans, Expirations, Subs, _After) ->
    {S1, Expirations1} = expire_unacked(S, Expirations),
    {S2, Scans1} = pump_sub(S1, 1, Scans),
    sweep_subs(Rest, Budget - 1, Scans1, Expirations1, Subs#{Key := S2}, Key).

pump_sub(S, Budget, _Scans) when Budget =< 0 ->
    {S, _Scans};
pump_sub(S, Budget, Scans) ->
    {S1, Budget1} = deliver_redelivery(S, Budget),
    case Budget1 > 0 of
        false -> {S1, Scans};
        true ->
            case next_consumer(S1) of
                none -> {S1, Scans};
                {ConsumerId, _Info, Rest} ->
                    case take_record(S1, Scans) of
                        {ok, EntryId, Msg, S2, Scans1} ->
                            case send_to(ConsumerId, EntryId, Msg, 0, S2) of
                                {ok, S3} -> pump_sub(S3, Budget1 - 1, Scans1);
                                denied -> pump_record(Rest, EntryId, Msg, 0,
                                                      S1, S2, Budget1, Scans1)
                            end;
                        {unavailable, S2, Scans1} ->
                            {S2, Scans1};
                        {empty, S2, Scans1} ->
                            {S2, Scans1}
                    end
            end
    end.

%% The first candidate passed its preflight but may be revoked at the delivery
%% recheck. Try the remaining candidates against the same scanned record; only
%% if all of them deny do we restore the state from before take_record/1.
pump_record([], _EntryId, _Msg, _RedeliveryCount, BeforeScan, _Scanned, _Budget, Scans) ->
    {BeforeScan, Scans};
pump_record(_Candidates, _EntryId, _Msg, _RedeliveryCount, BeforeScan, _Scanned, _Budget, Scans)
  when _Budget =< 0 ->
    {BeforeScan, Scans};
pump_record(Candidates, EntryId, Msg, RedeliveryCount, BeforeScan, Scanned, Budget, Scans) ->
    case next_consumer(Scanned, Candidates) of
        none -> {BeforeScan, Scans};
        {ConsumerId, _Info, Rest} ->
            case send_to(ConsumerId, EntryId, Msg, RedeliveryCount, Scanned) of
                {ok, S1} -> pump_sub(S1, Budget - 1, Scans);
                denied -> pump_record(Rest, EntryId, Msg, RedeliveryCount, BeforeScan,
                                      Scanned, Budget - 1, Scans)
            end
    end.

deliver_redelivery(S, Budget) ->
    deliver_redelivery(S, next_consumers(S), Budget).

%% Carry the candidate tail through this redelivery batch. A denied consumer is
%% skipped once per pump rather than restarting the sorted scan for every entry
%% (or every retry), while the next pump/sweep can observe newly granted ACLs.
deliver_redelivery(S, _Candidates, Budget) when Budget =< 0 ->
    {S, 0};
deliver_redelivery(S, Candidates, Budget) ->
    case maps:get(redeliver, S) of
        [] ->
            {S, Budget};
        [{EntryId, Msg, RedeliveryCount} | Rest] ->
            %% Redelivery is normally already tenant-local; keep the compound
            %% predicate explicit so no restored/forged state can bypass it.
            case Msg#broker_message.destination =:= maps:get(destination, S) andalso
                 Msg#broker_message.tenant_id =:= maps:get(tenant, S) of
                false -> deliver_redelivery(S#{redeliver := Rest}, Candidates,
                                            Budget - 1);
                true ->
                    Scanned = S#{redeliver := Rest},
                    case next_consumer(S, Candidates) of
                        none ->
                            {S, Budget};
                        {ConsumerId, _Info, Remaining} ->
                            case send_to(ConsumerId, EntryId, Msg, RedeliveryCount, Scanned) of
                                {ok, S1} ->
                                    Candidates1 = remaining_consumer(ConsumerId,
                                                                    Remaining, S1),
                                    deliver_redelivery(S1, Candidates1, Budget - 1);
                                denied ->
                                    {S2, Budget1} = deliver_redelivery_to(
                                                       Remaining, EntryId, Msg, RedeliveryCount,
                                                       S, Scanned, Budget - 1),
                                    {S2, Budget1}
                            end
                    end
            end
    end.

deliver_redelivery_to(_Candidates, _EntryId, _Msg, _RedeliveryCount, BeforeDelivery, _Scanned,
                      Budget) when Budget =< 0 ->
    {BeforeDelivery, 0};
deliver_redelivery_to([], _EntryId, _Msg, _RedeliveryCount, BeforeDelivery, _Scanned, Budget) ->
    {BeforeDelivery, Budget};
deliver_redelivery_to(Candidates, EntryId, Msg, RedeliveryCount, BeforeDelivery, Scanned, Budget) ->
    case next_consumer(Scanned, Candidates) of
        none -> {BeforeDelivery, Budget};
        {ConsumerId, _Info, Rest} ->
            case send_to(ConsumerId, EntryId, Msg, RedeliveryCount, Scanned) of
                {ok, S1} ->
                    Candidates1 = remaining_consumer(ConsumerId, Rest, S1),
                    deliver_redelivery(S1, Candidates1, Budget - 1);
                denied ->
                    deliver_redelivery_to(Rest, EntryId, Msg, RedeliveryCount, BeforeDelivery,
                                          Scanned, Budget - 1)
            end
    end.

remaining_consumer(ConsumerId, Candidates, S) ->
    Consumers = maps:get(consumers, S),
    case maps:find(ConsumerId, Consumers) of
        {ok, #{permits := N} = Info} when N > 0 -> [{ConsumerId, Info} | Candidates];
        _ -> Candidates
    end.

next_consumers(#{type := Type, active := Active, consumers := Consumers}) ->
    Candidates = lists:sort([{Id, C} || {Id, C} <- maps:to_list(Consumers),
                                        maps:get(permits, C) > 0]),
    case Type of
        failover ->
            case lists:keyfind(Active, 1, Candidates) of
                false -> [];
                Candidate -> [Candidate]
            end;
        exclusive ->
            case Candidates of
                [] -> [];
                [Candidate | _] -> [Candidate]
            end;
        _ ->
            Candidates
    end.

next_consumer(S) ->
    next_consumer(S, next_consumers(S)).

next_consumer(_S, []) ->
    none;
next_consumer(S, [{ConsumerId, _Cached} | Rest]) ->
    Consumers = maps:get(consumers, S),
    case maps:find(ConsumerId, Consumers) of
        {ok, #{permits := N} = Info} when N > 0 ->
            case consumer_allowed(Info) of
                true -> {ConsumerId, Info, Rest};
                false -> next_consumer(S, Rest)
            end;
        _ ->
            next_consumer(S, Rest)
    end.

current_consumer(#{consumers := Consumers}, ConsumerId, ExpectedRegistration) ->
    case maps:find(ConsumerId, Consumers) of
        {ok, #{registration := ExpectedRegistration} = Info} -> {ok, Info};
        _ -> error
    end.

current_consumer_for(Tenant, Topic, Sub, ConsumerId, ExpectedRegistration, Owner,
                     #st{subs = Subs}) ->
    case maps:find({Tenant, Topic, Sub}, Subs) of
        error -> error;
        {ok, S} ->
            case current_consumer(S, ConsumerId, ExpectedRegistration) of
                {ok, #{pid := Owner}} -> ok;
                _ -> error
            end
    end.

consumer_allowed(#{authorize := Authorize}) ->
    authorize_allowed(Authorize);
consumer_allowed(_) ->
    false.

authorize_allowed(Authorize) ->
    try Authorize() of
        true -> true;
        _ -> false
    catch
        _:_ -> false
    end.

send_to(ConsumerId, EntryId, Msg, RedeliveryCount, S) ->
    Consumers = maps:get(consumers, S),
    #{ConsumerId := Info} = Consumers,
    case consumer_allowed(Info) of
        false ->
            denied;
        true ->
            Pid = maps:get(pid, Info),
            Pid ! {pulsar_deliver, ConsumerId, maps:get(topic, S),
                   maps:get(subscription, S), maps:get(registration, Info),
                   EntryId, Msg, RedeliveryCount},
            Consumers1 = Consumers#{ConsumerId := Info#{permits := maps:get(permits, Info) - 1}},
            Deadline = case ack_timeout_ms() of
                           infinity -> infinity;
                           Timeout -> erlang:monotonic_time(millisecond) + Timeout
                       end,
            Unacked = maps:put(EntryId, {ConsumerId, Msg, Deadline, RedeliveryCount + 1}, maps:get(unacked, S)),
            Deadlines = case Deadline of
                            infinity -> maps:get(deadlines, S);
                            _ -> queue:in({EntryId, ConsumerId, Deadline},
                                          maps:get(deadlines, S))
                        end,
            Next = maps:get(next, S),
            {ok, S#{consumers := Consumers1,
                    unacked := Unacked,
                    deadlines := Deadlines,
                    next := erlang:max(Next, EntryId + 1)}}
    end.

%% Read one record for this topic, updating `scan'/`index' as it goes.
take_record(_S, Scans) when Scans =< 0 ->
    {empty, _S, 0};
take_record(#{scan := Scan, destination := Destination, tenant := Tenant} = S,
            Scans) ->
    case high_watermark() of
        {ok, High} when Scan >= High orelse (Scan =:= 0 andalso High =< 1) ->
            {empty, S, Scans};
        {ok, _High} ->
            try broker_queue:read_from(?PARTITION, Scan,
                                       min(?EMPTY_PAGE, Scans)) of
                {ok, [], _Next} ->
                    {unavailable, S, Scans};
                {ok, [{First, _} | _] = Page, _Next}
                  when First =:= Scan orelse (Scan =:= 0 andalso First =:= 1) ->
                    walk(Page, Destination, Tenant, S, Scans);
                {ok, _Page, _Next} ->
                    {unavailable, S, Scans};
                {error, _} ->
                    {unavailable, S, Scans}
            catch
                _:_ -> {unavailable, S, Scans}
            end;
        {error, _} ->
            {unavailable, S, Scans}
    end.

walk([], _Destination, _Tenant, S, Scans) ->
    {empty, S, Scans};
walk([{Abs, Msg} | Rest], Destination, Tenant, S, Scans) ->
    S1 = S#{scan := Abs + 1},
    case Msg#broker_message.destination =:= Destination of
        false ->
            walk(Rest, Destination, Tenant, S1, Scans - 1);
        true ->
            Index = maps:get(index, S1),
            S2 = S1#{index := Index + 1},
            case Msg#broker_message.tenant_id =:= Tenant andalso
                 Index >= maps:get(next, S2) of
                true -> {ok, Index, Msg, S2, Scans - 1};
                false -> walk(Rest, Destination, Tenant, S2, Scans - 1)
            end
    end.

pump(_Tenant, _Topic, _Sub, _ConsumerId, _Permits, _ExpectedRegistration, _St)
  when not (is_integer(_Permits) andalso _Permits >= 0) ->
    {error, 4};
pump(Tenant, Topic, Sub, ConsumerId, Permits, ExpectedRegistration, St) ->
    Key = {Tenant, Topic, Sub},
    case maps:find(Key, St#st.subs) of
        error ->
            {ok, St};
        {ok, S} ->
            case current_consumer(S, ConsumerId, ExpectedRegistration) of
                error ->
                    {error, 13};
                {ok, Info} ->
                    %% FLOW mutates permits and may immediately pump delivery.
                    %% Recheck the consumer's CONNECT identity here, after any
                    %% registry queueing delay, before either side effect.
                    case consumer_allowed(Info) of
                        false -> {error, 4};
                        true ->
                            Limit = max_flow_permits(),
                            Current = maps:get(permits, Info),
                            Info1 = Info#{permits := min(Limit, Current + Permits)},
                            Consumers = maps:get(consumers, S),
                            S1 = S#{consumers := Consumers#{ConsumerId := Info1}},
                            {S2, _Scans} = pump_sub(
                                              S1, delivery_budget(),
                                              max_scanned_per_pump()),
                            {ok, St#st{subs = ((St#st.subs)#{Key := S2})}}
                    end
            end
    end.

%%%_* Ack / close ---------------------------------------------------------

do_ack(S, ConsumerId, individual, Offsets) ->
    Unacked = maps:get(unacked, S),
    Unacked1 = lists:foldl(fun(EntryId, Acc) ->
                                   case maps:find(EntryId, Acc) of
                                       {ok, {ConsumerId, _Msg, _Deadline, _Count}} ->
                                           maps:remove(EntryId, Acc);
                                       _ -> Acc
                                   end
                           end, Unacked, Offsets),
    prune_deadlines(S#{unacked := Unacked1});
do_ack(S, ConsumerId, cumulative, Offsets) ->
    case Offsets of
        [] ->
            S;
        _ ->
            Max = lists:max(Offsets),
            Unacked = maps:get(unacked, S),
            Unacked1 = maps:filter(fun(EntryId, {Owner, _Msg, _Deadline, _Count}) ->
                                           not (Owner =:= ConsumerId andalso EntryId =< Max)
                                   end, Unacked),
            prune_deadlines(S#{unacked := Unacked1})
    end.

prune_deadlines(S) ->
    Unacked = maps:get(unacked, S),
    Deadlines = queue:from_list(
                  [D || D = {EntryId, Owner, Deadline} <- queue:to_list(maps:get(deadlines, S)),
                       case maps:get(EntryId, Unacked, undefined) of
                           {Owner, _Msg, Deadline, _Count} -> true;
                           _ -> false
                       end]),
    S#{deadlines := Deadlines}.

do_negative_ack(S, ConsumerId, Offsets) ->
    Requested = maps:from_keys(Offsets, true),
    {Requeued, Unacked1} =
        maps:fold(fun(EntryId, {Owner, _Msg, _Deadline, Count} = Pending, {Done, Acc}) ->
                          case Owner =:= ConsumerId andalso
                               (Offsets =:= [] orelse
                                maps:get(EntryId, Requested, false)) of
                              true -> {[{EntryId, element(2, Pending), Count} | Done],
                                       maps:remove(EntryId, Acc)};
                              false -> {Done, Acc}
                          end
                  end, {[], maps:get(unacked, S)}, maps:get(unacked, S)),
    prune_deadlines(S#{unacked := Unacked1,
                       redeliver := lists:sort(Requeued) ++ maps:get(redeliver, S)}).

expire_unacked(S, Budget) when Budget =< 0 ->
    {S, 0};
expire_unacked(S, Budget) ->
    case ack_timeout_ms() of
        infinity -> {S, Budget};
        _ ->
            Now = erlang:monotonic_time(millisecond),
            expire_deadlines(S, Now, Budget)
    end.

expire_deadlines(S, _Now, 0) ->
    {S, 0};
expire_deadlines(S, Now, Budget) ->
    Deadlines = maps:get(deadlines, S),
    case queue:peek(Deadlines) of
        empty -> {S, Budget};
        {value, {EntryId, Owner, Deadline}} ->
            Rest = queue:tail(Deadlines),
            S1 = S#{deadlines := Rest},
            case maps:find(EntryId, maps:get(unacked, S)) of
                {ok, {Owner, Msg, Deadline, Count}} when Deadline =< Now ->
                    S2 = S1#{unacked := maps:remove(EntryId, maps:get(unacked, S1)),
                             redeliver := [{EntryId, Msg, Count} |
                                           maps:get(redeliver, S1)]},
                    expire_deadlines(S2, Now, Budget - 1);
                {ok, {Owner, _Msg, _CurrentDeadline, _Count}} ->
                    expire_deadlines(S1, Now, Budget - 1);
                _ ->
                    expire_deadlines(S1, Now, Budget - 1)
            end
    end.

do_close_consumer(Tenant, Topic, Sub, ConsumerId, St) ->
    Key = {Tenant, Topic, Sub},
    case maps:find(Key, St#st.subs) of
        error ->
            St;
        {ok, S} ->
            S1 = close_consumer_state(S, ConsumerId),
            Waits1 = case maps:find(ConsumerId, maps:get(consumers, S)) of
                         {ok, Info} ->
                             prune_seek_pid(maps:get(pid, Info),
                                            St#st.seek_waits, 1);
                         error ->
                             St#st.seek_waits
                     end,
            Subs = St#st.subs,
            case map_size(maps:get(consumers, S1)) =:= 0 andalso
                 maps:get(durable, S1) =:= false of
                true -> demonitor_orphans(S1),
                        St#st{subs = (maps:remove(Key, Subs)),
                               identity_bytes = St#st.identity_bytes -
                                                 subscription_identity_bytes(Topic, Sub),
                               seek_waits = Waits1};
                false -> St#st{subs = (Subs#{Key := S1}),
                                seek_waits = Waits1}
            end
    end.

close_consumer_state(S, ConsumerId) ->
    Consumers = maps:get(consumers, S),
    case maps:take(ConsumerId, Consumers) of
        error ->
            S;
        {Info, Consumers1} ->
            _ = erlang:demonitor(maps:get(ref, Info), [flush]),
            Pending = lists:sort([{EntryId, Msg, Count}
                                  || {EntryId, {Owner, Msg, _Deadline, Count}} <-
                                         maps:to_list(maps:get(unacked, S)),
                                     Owner =:= ConsumerId]),
            Unacked = maps:filter(fun(_EntryId, {Owner, _Msg, _Deadline, _Count}) ->
                                          Owner =/= ConsumerId
                                  end, maps:get(unacked, S)),
            Redeliver = Pending ++ maps:get(redeliver, S),
            elect_active(prune_deadlines(S#{consumers := Consumers1,
                                            unacked := Unacked,
                                            redeliver := Redeliver}))
    end.

%% A SEEK detaches its consumer: the record is gone from `consumers', but the
%% subscription (cursor and all) stays because the client is expected to
%% resubscribe. The monitor is kept in `orphans' so the DOWN of a connection
%% that never comes back still drops a non-durable subscription. Entries carry
%% the consumer id so a resubscribe prunes only its own monitor: another
%% consumer detached from the same connection must keep its orphan monitor.
detach_consumer(ConsumerId, #{ref := Ref, pid := Pid}, S) ->
    elect_active(prune_deadlines(
                   S#{orphans := [{Ref, Pid, ConsumerId} |
                                  maps:get(orphans, S, [])]})).

%% The connection resubscribed its consumer id: that detach monitor is no longer
%% needed. Monitors of other consumers on the same connection stay.
prune_orphans(Pid, ConsumerId, S) ->
    Orphans = maps:get(orphans, S, []),
    {Keep, Drop} = lists:partition(
                     fun({_Ref, Owner, Id}) ->
                             not (Owner =:= Pid andalso Id =:= ConsumerId)
                     end, Orphans),
    lists:foreach(fun({Ref, _Owner, _Id}) -> erlang:demonitor(Ref, [flush]) end,
                  Drop),
    S#{orphans := Keep}.

drop_orphan(Ref, S) ->
    Orphans = [O || O = {R, _Pid, _Id} <- maps:get(orphans, S, []), R =/= Ref],
    S#{orphans := Orphans}.

%% The subscription itself is going away: its orphan monitors have nothing
%% left to protect, so release them instead of holding refs on connections
%% that may live much longer than the subscription.
demonitor_orphans(S) ->
    lists:foreach(fun({Ref, _Pid, _Id}) -> erlang:demonitor(Ref, [flush]) end,
                  maps:get(orphans, S)),
    ok.

%%%_* Queue helpers -------------------------------------------------------

schedule_sweep() ->
    case sweep_interval_ms() of
        infinity -> ok;
        Interval -> erlang:send_after(Interval, self(), sweep)
    end.

sweep_interval_ms() ->
    case application:get_env(broker_proto_pulsar, sweep_interval_ms, ?SWEEP_MS) of
        Value when is_integer(Value), Value > 0 -> Value;
        infinity -> infinity;
        _ -> ?SWEEP_MS
    end.

max_subscriptions() ->
    case application:get_env(broker_proto_pulsar, max_subscriptions, 10000) of
        Value when is_integer(Value), Value > 0 -> Value;
        _ -> 10000
    end.

subscription_identity_bytes(Topic, Sub) ->
    byte_size(Topic) + byte_size(Sub).

max_subscription_identity_bytes() ->
    case application:get_env(broker_proto_pulsar, max_subscription_identity_bytes, 16777216) of
        Value when is_integer(Value), Value > 0 -> Value;
        _ -> 16777216
    end.

max_deliveries_per_sweep() ->
    case application:get_env(broker_proto_pulsar, max_deliveries_per_sweep, 1024) of
        Value when is_integer(Value), Value >= 0 -> Value;
        _ -> 1024
    end.

max_scanned_per_sweep() ->
    case application:get_env(broker_proto_pulsar, max_scanned_per_sweep, 1024) of
        Value when is_integer(Value), Value >= 0 -> Value;
        _ -> 1024
    end.

max_expirations_per_sweep() ->
    case application:get_env(broker_proto_pulsar, max_expirations_per_sweep, 1024) of
        Value when is_integer(Value), Value >= 0 -> Value;
        _ -> 1024
    end.

max_scanned_per_pump() ->
    delivery_budget() * ?EMPTY_PAGE.

max_flow_permits() ->
    case application:get_env(broker_proto_pulsar, max_flow_permits, 10000) of
        Value when is_integer(Value), Value >= 0 -> Value;
        _ -> 10000
    end.

delivery_budget() ->
    case application:get_env(broker_proto_pulsar, delivery_budget, 256) of
        Value when is_integer(Value), Value > 0 -> Value;
        _ -> 256
    end.

ack_timeout_ms() ->
    case application:get_env(broker_proto_pulsar, ack_timeout_ms, 30000) of
        infinity -> infinity;
        Value when is_integer(Value), Value > 0 -> Value;
        _ -> 30000
    end.

high_watermark() ->
    case broker_queue:watermarks(?PARTITION) of
        {ok, _Committed, High} -> {ok, High};
        {error, _} = Error -> Error
    end.

count_topic(Destination, High) ->
    count_page(0, High, Destination, 0).

count_page(0, High, _Destination, Acc) when High =< 1 ->
    {ok, Acc};
count_page(From, High, _Destination, Acc) when From >= High ->
    {ok, Acc};
count_page(From, High, Destination, Acc) ->
    try broker_queue:read_from(?PARTITION, From, 128) of
        {ok, [], _Next} ->
            {error, missing_offset};
        {ok, [{First, _} | _] = Page, Next}
          when First =:= From orelse (From =:= 0 andalso First =:= 1) ->
            Bounded = [{Abs, Msg} || {Abs, Msg} <- Page, Abs < High],
            Acc1 = case Destination of
                       undefined -> Acc;
                       _ -> Acc + length([ok || {_Abs, #broker_message{destination = D}} <- Bounded,
                                              D =:= Destination])
                   end,
            From1 = case min(Next, High) > From of
                        true -> min(Next, High);
                        false -> From + length(Bounded)
                    end,
            count_page(From1, High, Destination, Acc1);
        {ok, _Page, _Next} ->
            {error, missing_offset};
        {error, _} = Error -> Error
    catch
        Class:Reason -> {error, {read_crashed, Class, Reason}}
    end.

destination(Topic) ->
    <<"pulsar/", Topic/binary>>.


seek_position(-1, _Destination) -> {ok, {0, 0, 0}};
seek_position(9223372036854775807, Destination) ->
    case high_watermark() of
        {ok, Hedge} ->
            case count_topic(Destination, Hedge) of
                {ok, Index} -> {ok, {Hedge, Index, Index}};
                Error -> Error
            end;
        Error -> Error
    end;
seek_position(EntryId, _Destination) -> {ok, {0, 0, EntryId}}.
