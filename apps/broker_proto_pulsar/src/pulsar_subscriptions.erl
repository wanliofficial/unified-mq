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
         subscribe/9, unsubscribe/4, flow/5, ack/6, close_consumer/4,
         seek/5, close/0, stats/0]).

-export([init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2,
         code_change/3]).

-include_lib("broker_core/include/broker_message.hrl").

-define(SWEEP_MS, 20).
-define(PARTITION, 0).
-define(EMPTY_PAGE, 32).

-record(st, {subs = #{} :: map()}).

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

unsubscribe(Tenant, Topic, Sub, ConsumerId) ->
    gen_server:call(?MODULE, {unsubscribe, Tenant, Topic, Sub, ConsumerId}, 10000).

flow(Tenant, Topic, Sub, ConsumerId, Permits) ->
    gen_server:call(?MODULE, {flow, Tenant, Topic, Sub, ConsumerId, Permits}, 10000).

ack(Tenant, Topic, Sub, ConsumerId, AckType, Offsets) ->
    gen_server:call(?MODULE, {ack, Tenant, Topic, Sub, ConsumerId, AckType, Offsets},
                    10000).

close_consumer(Tenant, Topic, Sub, ConsumerId) ->
    gen_server:call(?MODULE, {close_consumer, Tenant, Topic, Sub, ConsumerId}, 10000).

seek(Tenant, Topic, Sub, ConsumerId, EntryId) ->
    gen_server:call(?MODULE, {seek, Tenant, Topic, Sub, ConsumerId, EntryId}, 10000).

close() ->
    gen_server:stop(?MODULE).

%% @doc Test/ops view of the registry.
stats() ->
    gen_server:call(?MODULE, stats, 10000).

%%%_* gen_server ---------------------------------------------------------

init([]) ->
    erlang:send_after(?SWEEP_MS, self(), sweep),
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
                    Consumers = maps:get(consumers, S),
                    case Type =:= exclusive andalso map_size(Consumers) > 0 of
                        true ->
                            {reply, {error, 5}, St};        % ConsumerBusy
                        false ->
                            case add_consumer(S, ConsumerId, Pid, Authorize) of
                                {ok, Registration, S1} ->
                                    {reply, {ok, Registration},
                                     St#st{subs = (Subs#{Key := S1})}};
                                {error, Code} -> {reply, {error, Code}, St}
                            end
                    end;
                error ->
                    S0 = new_sub(Tenant, Topic, Sub, Type, Durable, InitialPos),
                    case add_consumer(S0, ConsumerId, Pid, Authorize) of
                        {ok, Registration, S1} ->
                            {reply, {ok, Registration},
                             St#st{subs = (Subs#{Key => S1})}};
                        {error, Code} -> {reply, {error, Code}, St}
                    end
            end
    end;
handle_call({unsubscribe, Tenant, Topic, Sub, ConsumerId}, _From, St) ->
    {reply, ok, do_close_consumer(Tenant, Topic, Sub, ConsumerId, St)};
handle_call({close_consumer, Tenant, Topic, Sub, ConsumerId}, _From, St) ->
    {reply, ok, do_close_consumer(Tenant, Topic, Sub, ConsumerId, St)};
handle_call({flow, Tenant, Key0, Sub0, ConsumerId, Permits}, _From, St) ->
    case pump(Tenant, Key0, Sub0, ConsumerId, Permits, St) of
        {ok, St1} -> {reply, ok, St1};
        {error, 4} -> {reply, {error, 4}, St}
    end;
handle_call({ack, Tenant, Topic, Sub, ConsumerId, AckType, Offsets}, _From, St) ->
    Key = {Tenant, Topic, Sub},
    case maps:find(Key, St#st.subs) of
        error ->
            {reply, {error, 12}, St};               % SubscriptionNotFound
        {ok, S} ->
            case maps:find(ConsumerId, maps:get(consumers, S)) of
                error ->
                    {reply, {error, 13}, St};       % ConsumerNotFound
                {ok, Info} ->
                    case consumer_allowed(Info) of
                        false -> {reply, {error, 4}, St};
                        true ->
                            S1 = do_ack(S, ConsumerId, AckType, Offsets),
                            {reply, ok, St#st{subs = ((St#st.subs)#{Key := S1})}}
                    end
            end
    end;
handle_call({seek, Tenant, Topic, Sub, ConsumerId, EntryId}, _From, St) ->
    Key = {Tenant, Topic, Sub},
    case maps:find(Key, St#st.subs) of
        error ->
            {reply, {error, 12}, St};
        {ok, S} ->
            case maps:find(ConsumerId, maps:get(consumers, S)) of
                error ->
                    {reply, {error, 13}, St};
                {ok, Info} ->
                    %% Reauthorize after any queueing delay and before resetting
                    %% scan/index/next, unacked or redelivery state.
                    case consumer_allowed(Info) of
                        false -> {reply, {error, 4}, St};
                        true ->
                            S1 = S#{scan := 0, index := 0, next := EntryId,
                                    unacked := #{}, redeliver := []},
                            {reply, ok, St#st{subs = ((St#st.subs)#{Key := S1})}}
                    end
            end
    end;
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

handle_info(sweep, #st{subs = Subs} = St) ->
    Subs1 = maps:map(fun(_Key, S) -> sweep_sub(S) end, Subs),
    erlang:send_after(?SWEEP_MS, self(), sweep),
    {noreply, St#st{subs = Subs1}};
handle_info({'DOWN', _Ref, process, Pid, _Reason},
            #st{subs = Subs} = St) ->
    Subs1 = maps:map(fun(_Key, S) -> drop_pid(S, Pid) end, Subs),
    {noreply, St#st{subs = Subs1}};
handle_info(_Other, St) ->
    {noreply, St}.

terminate(_Reason, _St) ->
    ok.

code_change(_OldVsn, St, _Extra) ->
    {ok, St}.

%%%_* Subscription state -------------------------------------------------

new_sub(Tenant, Topic, Sub, Type, Durable, InitialPosition) ->
    Destination = destination(Topic),
    {Scan, Index} =
        case InitialPosition of
            earliest ->
                {0, 0};
            latest ->
                Hedge = high_watermark(),
                {Hedge, count_topic(Destination, Hedge)}
        end,
    #{tenant => Tenant,
      topic => Topic,
      subscription => Sub,
      destination => Destination,
      type => Type,
      durable => Durable,
      consumers => #{},
      unacked => #{},
      redeliver => [],
      scan => Scan,
      index => Index,
      next => Index}.

add_consumer(S, ConsumerId, Pid, Authorize) ->
    Consumers = maps:get(consumers, S),
    case maps:is_key(ConsumerId, Consumers) of
        true -> {error, 5};
        false ->
            Ref = erlang:monitor(process, Pid),
            S1 = S#{consumers := Consumers#{ConsumerId => #{pid => Pid,
                                                            ref => Ref,
                                                            permits => 0,
                                                            authorize => Authorize}}},
            {ok, Ref, S1}
    end.

drop_pid(S, Pid) ->
    case [Id || {Id, #{pid := P}} <- maps:to_list(maps:get(consumers, S)), P =:= Pid] of
        [] -> S;
        [Id | _] -> close_consumer_state(S, Id)
    end.

%%%_* Delivery ------------------------------------------------------------

sweep_sub(S) ->
    case map_size(maps:get(consumers, S)) of
        0 -> S;
        _ -> pump_sub(S)
    end.

pump_sub(S) ->
    S1 = deliver_redelivery(S),
    case next_consumer(S1) of
        none -> S1;
        {ConsumerId, _Info, Rest} ->
            case take_record(S1) of
                {ok, EntryId, Msg, S2} ->
                    case send_to(ConsumerId, EntryId, Msg, S2) of
                        {ok, S3} -> pump_sub(S3);
                        denied -> pump_record(Rest, EntryId, Msg, S1, S2)
                    end;
                {empty, S2} ->
                    S2
            end
    end.

%% The first candidate passed its preflight but may be revoked at the delivery
%% recheck. Try the remaining candidates against the same scanned record; only
%% if all of them deny do we restore the state from before take_record/1.
pump_record([], _EntryId, _Msg, BeforeScan, _Scanned) ->
    BeforeScan;
pump_record(Candidates, EntryId, Msg, BeforeScan, Scanned) ->
    case next_consumer(Scanned, Candidates) of
        none -> BeforeScan;
        {ConsumerId, _Info, Rest} ->
            case send_to(ConsumerId, EntryId, Msg, Scanned) of
                {ok, S1} -> pump_sub(S1);
                denied -> pump_record(Rest, EntryId, Msg, BeforeScan, Scanned)
            end
    end.

deliver_redelivery(S) ->
    deliver_redelivery(S, next_consumers(S)).

%% Carry the candidate tail through this redelivery batch. A denied consumer is
%% skipped once per pump rather than restarting the sorted scan for every entry
%% (or every retry), while the next pump/sweep can observe newly granted ACLs.
deliver_redelivery(S, Candidates) ->
    case maps:get(redeliver, S) of
        [] ->
            S;
        [{EntryId, Msg} | Rest] ->
            %% Redelivery is normally already tenant-local; keep the compound
            %% predicate explicit so no restored/forged state can bypass it.
            case Msg#broker_message.destination =:= maps:get(destination, S) andalso
                 Msg#broker_message.tenant_id =:= maps:get(tenant, S) of
                false -> deliver_redelivery(S#{redeliver := Rest}, Candidates);
                true ->
                    Scanned = S#{redeliver := Rest},
                    case next_consumer(S, Candidates) of
                        none ->
                            S;
                        {ConsumerId, _Info, Remaining} ->
                            case send_to(ConsumerId, EntryId, Msg, Scanned) of
                                {ok, S1} ->
                                    Candidates1 = remaining_consumer(ConsumerId,
                                                                    Remaining, S1),
                                    deliver_redelivery(S1, Candidates1);
                                denied ->
                                    deliver_redelivery_to(Remaining, EntryId, Msg,
                                                          S, Scanned)
                            end
                    end
            end
    end.

deliver_redelivery_to([], _EntryId, _Msg, BeforeDelivery, _Scanned) ->
    BeforeDelivery;
deliver_redelivery_to(Candidates, EntryId, Msg, BeforeDelivery, Scanned) ->
    case next_consumer(Scanned, Candidates) of
        none -> BeforeDelivery;
        {ConsumerId, _Info, Rest} ->
            case send_to(ConsumerId, EntryId, Msg, Scanned) of
                {ok, S1} ->
                    Candidates1 = remaining_consumer(ConsumerId, Rest, S1),
                    deliver_redelivery(S1, Candidates1);
                denied ->
                    deliver_redelivery_to(Rest, EntryId, Msg, BeforeDelivery, Scanned)
            end
    end.

remaining_consumer(ConsumerId, Candidates, S) ->
    Consumers = maps:get(consumers, S),
    case maps:find(ConsumerId, Consumers) of
        {ok, #{permits := N} = Info} when N > 0 -> [{ConsumerId, Info} | Candidates];
        _ -> Candidates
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

next_consumers(S) ->
    Consumers = maps:get(consumers, S),
    lists:sort([{Id, C} || {Id, C} <- maps:to_list(Consumers),
                            maps:get(permits, C) > 0]).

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

send_to(ConsumerId, EntryId, Msg, S) ->
    Consumers = maps:get(consumers, S),
    #{ConsumerId := Info} = Consumers,
    case consumer_allowed(Info) of
        false ->
            denied;
        true ->
            Pid = maps:get(pid, Info),
            Pid ! {pulsar_deliver, ConsumerId, maps:get(topic, S),
                   maps:get(subscription, S), maps:get(ref, Info), EntryId, Msg},
            Consumers1 = Consumers#{ConsumerId := Info#{permits := maps:get(permits, Info) - 1}},
            Unacked = maps:put(EntryId, {ConsumerId, Msg}, maps:get(unacked, S)),
            Next = maps:get(next, S),
            {ok, S#{consumers := Consumers1, unacked := Unacked,
                    next := erlang:max(Next, EntryId + 1)}}
    end.

%% Read one record for this topic, updating `scan'/`index' as it goes.
take_record(#{scan := Scan, destination := Destination, tenant := Tenant} = S) ->
    case high_watermark() of
        High when Scan >= High ->
            {empty, S};
        _ ->
            try broker_queue:read_from(?PARTITION, Scan, ?EMPTY_PAGE) of
                {ok, [], _Next} ->
                    {empty, S};
                {ok, Page, _Next} ->
                    walk(Page, Destination, Tenant, S);
                {error, _} ->
                    {empty, S}
            catch
                _:_ -> {empty, S}
            end
    end.

%% `index' remains destination-wide B. Foreign tenants advance it without
%% becoming deliverable; `scan' independently tracks physical Abs.
walk([], _Destination, _Tenant, S) ->
    {empty, S};
walk([{Abs, Msg} | Rest], Destination, Tenant, S) ->
    S1 = S#{scan := Abs + 1},
    case Msg#broker_message.destination =:= Destination of
        false ->
            walk(Rest, Destination, Tenant, S1);
        true ->
            Index = maps:get(index, S1),
            S2 = S1#{index := Index + 1},
            case Msg#broker_message.tenant_id =:= Tenant andalso
                 Index >= maps:get(next, S2) of
                true -> {ok, Index, Msg, S2};
                false -> walk(Rest, Destination, Tenant, S2)
            end
    end.

pump(Tenant, Topic, Sub, ConsumerId, Permits, St) ->
    Key = {Tenant, Topic, Sub},
    case maps:find(Key, St#st.subs) of
        error ->
            {ok, St};
        {ok, S} ->
            Consumers = maps:get(consumers, S),
            case maps:find(ConsumerId, Consumers) of
                error ->
                    {ok, St};
                {ok, Info} ->
                    %% FLOW mutates permits and may immediately pump delivery.
                    %% Recheck the consumer's CONNECT identity here, after any
                    %% registry queueing delay, before either side effect.
                    case consumer_allowed(Info) of
                        false -> {error, 4};
                        true ->
                            Info1 = Info#{permits := maps:get(permits, Info) + Permits},
                            S1 = S#{consumers := Consumers#{ConsumerId := Info1}},
                            S2 = pump_sub(S1),
                            {ok, St#st{subs = ((St#st.subs)#{Key := S2})}}
                    end
            end
    end.

%%%_* Ack / close ---------------------------------------------------------

do_ack(S, ConsumerId, individual, Offsets) ->
    Unacked = maps:get(unacked, S),
    Unacked1 = lists:foldl(fun(EntryId, Acc) ->
                                   case maps:find(EntryId, Acc) of
                                       {ok, {ConsumerId, _}} -> maps:remove(EntryId, Acc);
                                       _ -> Acc
                                   end
                           end, Unacked, Offsets),
    S#{unacked := Unacked1};
do_ack(S, ConsumerId, cumulative, Offsets) ->
    case Offsets of
        [] ->
            S;
        _ ->
            Max = lists:max(Offsets),
            Unacked = maps:get(unacked, S),
            Unacked1 = maps:filter(fun(EntryId, {Owner, _Msg}) ->
                                           not (Owner =:= ConsumerId andalso EntryId =< Max)
                                   end, Unacked),
            S#{unacked := Unacked1}
    end.

do_close_consumer(Tenant, Topic, Sub, ConsumerId, St) ->
    Key = {Tenant, Topic, Sub},
    case maps:find(Key, St#st.subs) of
        error ->
            St;
        {ok, S} ->
            S1 = close_consumer_state(S, ConsumerId),
            Subs = St#st.subs,
            case map_size(maps:get(consumers, S1)) =:= 0 andalso
                 maps:get(durable, S1) =:= false of
                true -> St#st{subs = (maps:remove(Key, Subs))};
                false -> St#st{subs = (Subs#{Key := S1})}
            end
    end.

close_consumer_state(S, ConsumerId) ->
    Consumers = maps:get(consumers, S),
    case maps:take(ConsumerId, Consumers) of
        error ->
            S;
        {Info, Consumers1} ->
            _ = erlang:demonitor(maps:get(ref, Info), [flush]),
            Pending = lists:sort([{EntryId, Msg}
                                  || {EntryId, {Owner, Msg}} <- maps:to_list(maps:get(unacked, S)),
                                     Owner =:= ConsumerId]),
            Unacked = maps:filter(fun(_EntryId, {Owner, _Msg}) -> Owner =/= ConsumerId end,
                                  maps:get(unacked, S)),
            Redeliver = Pending ++ maps:get(redeliver, S),
            S#{consumers := Consumers1,
               unacked := Unacked,
               redeliver := Redeliver}
    end.

%%%_* Queue helpers -------------------------------------------------------

high_watermark() ->
    case broker_queue:watermarks(?PARTITION) of
        {ok, _Committed, High} -> High;
        {error, _} -> 0
    end.

count_topic(Destination, High) ->
    count_page(0, High, Destination, 0).

count_page(From, High, _Destination, Acc) when From >= High ->
    Acc;
count_page(From, High, Destination, Acc) ->
    try broker_queue:read_from(?PARTITION, From, 128) of
        {ok, [], _Next} ->
            Acc;
        {ok, Page, Next} ->
            Bounded = [{Abs, Msg} || {Abs, Msg} <- Page, Abs < High],
            Acc1 = Acc + length([ok || {_Abs, #broker_message{destination = D}} <- Bounded,
                                        D =:= Destination]),
            From1 = case min(Next, High) > From of
                        true -> min(Next, High);
                        false -> From + length(Bounded)
                    end,
            count_page(From1, High, Destination, Acc1);
        {error, _} ->
            Acc
    catch
        _:_ -> Acc
    end.

destination(Topic) ->
    <<"pulsar/", Topic/binary>>.
