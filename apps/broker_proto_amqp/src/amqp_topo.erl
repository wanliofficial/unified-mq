%% @doc AMQP 0-9-1 topology (S5): exchanges, queues and bindings.
%%
%% The adapter keeps topology in ETS owned by this gen_server. v1 is
%% deliberately **transient**: exchanges/queues/bindings do not survive a
%% broker restart (documented in `docs/protocol-compatibility.md' §4.7).
%% Message bodies are still stored durably by `broker_queue' (fsync).
-module(amqp_topo).
-behaviour(gen_server).

-export([start_link/0]).
-export([declare_exchange/3, delete_exchange/1, declare_queue/3,
         declare_queue/4, delete_queue/1, delete_queue/2, bind/4, unbind/4, queues_for/2,
         queues_for/3, exchange_type/1, queue_exists/1, queue_tenant/1, queue_names/0]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2,
         code_change/3]).

-define(TAB, amqp_topo_tab).

start_link() ->
    gen_server:start_link({local, ?MODULE}, ?MODULE, [], []).

declare_exchange(Name, Type, Durable) ->
    gen_server:call(?MODULE, {declare_exchange, Name, Type, Durable}).
delete_exchange(Name) ->
    gen_server:call(?MODULE, {delete_exchange, Name}).
declare_queue(Name, Durable, Exclusive) ->
    declare_queue(Name, Durable, Exclusive, undefined).
declare_queue(Name, Durable, Exclusive, Tenant) ->
    gen_server:call(?MODULE, {declare_queue, Name, Durable, Exclusive, Tenant}).
delete_queue(Name) ->
    gen_server:call(?MODULE, {delete_queue, Name}).
delete_queue(Name, Tenant) ->
    gen_server:call(?MODULE, {delete_queue, Name, Tenant}).
bind(Exchange, Queue, RoutingKey, Args) ->
    gen_server:call(?MODULE, {bind, Exchange, Queue, RoutingKey, Args}).
unbind(Exchange, Queue, RoutingKey, Args) ->
    gen_server:call(?MODULE, {unbind, Exchange, Queue, RoutingKey, Args}).
queues_for(Exchange, RoutingKey) ->
    queues_for(Exchange, RoutingKey, #{}).
queues_for(Exchange, RoutingKey, Headers) ->
    gen_server:call(?MODULE, {queues_for, Exchange, RoutingKey, Headers}).
exchange_type(Name) ->
    gen_server:call(?MODULE, {exchange_type, Name}).
queue_exists(Name) ->
    gen_server:call(?MODULE, {queue_exists, Name}).
queue_tenant(Name) ->
    gen_server:call(?MODULE, {queue_tenant, Name}).
queue_names() ->
    gen_server:call(?MODULE, queue_names).

%%%_* gen_server -----------------------------------------------------------

init([]) ->
    _ = ets:new(?TAB, [named_table, public, set, {read_concurrency, true}]),
    %% The default exchange is always present and routes by queue name.
    true = ets:insert(?TAB, {{exchange, <<>>}, #{type => direct, durable => true}}),
    {ok, #{}}.

handle_call({declare_exchange, Name, Type0, Durable}, _From, St) ->
    Type = normalize_type(Type0),
    case ets:lookup(?TAB, {exchange, Name}) of
        [{_, #{type := Existing}}] when Type =:= Existing ->
            {reply, {ok, Existing}, St};
        [{_, #{type := Existing}}] ->
            {reply, {error, {type_mismatch, Existing, Type}}, St};
        [] ->
            true = ets:insert(?TAB, {{exchange, Name},
                                     #{type => Type, durable => Durable}}),
            {reply, ok, St}
    end;
handle_call({delete_exchange, Name}, _From, St) ->
    _ = ets:delete(?TAB, {exchange, Name}),
    _ = [ets:delete(?TAB, K) || {{binding, E, _, _}, _} = K <- ets:tab2list(?TAB), E =:= Name],
    {reply, ok, St};
handle_call({declare_queue, Name0, Durable, Exclusive, Tenant}, _From, St) ->
    Name = case Name0 of
               <<>> -> generated_name();
               _ -> Name0
           end,
    case ets:lookup(?TAB, {queue, Name}) of
        [{_, #{durable := D, tenant_id := _Existing}}] when D =/= Durable ->
            {reply, {error, {precondition_failed, durable_mismatch}}, St};
        [{_, #{tenant_id := undefined} = Info}] when Tenant =/= undefined ->
            true = ets:insert(?TAB, {{queue, Name}, Info#{tenant_id => Tenant}}),
            {reply, {ok, Name}, St};
        [{_, #{tenant_id := Existing}}] when Existing =/= Tenant ->
            {reply, {error, {tenant_conflict, Existing}}, St};
        [_] ->
            {reply, {ok, Name}, St};
        [] ->
            true = ets:insert(?TAB, {{queue, Name},
                                     #{durable => Durable, exclusive => Exclusive,
                                       tenant_id => Tenant}}),
            {reply, {ok, Name}, St}
    end;
handle_call({delete_queue, Name}, _From, St) ->
    _ = ets:delete(?TAB, {queue, Name}),
    _ = [ets:delete(?TAB, Key) || {{binding, _, Q, _} = Key, _V}
                                     <- ets:tab2list(?TAB), Q =:= Name],
    {reply, ok, St};
handle_call({delete_queue, Name, Tenant}, _From, St) ->
    case ets:lookup(?TAB, {queue, Name}) of
        [{_, #{tenant_id := Existing}}] when Existing =/= Tenant ->
            {reply, {error, {tenant_conflict, Existing}}, St};
        _ ->
            _ = ets:delete(?TAB, {queue, Name}),
            _ = [ets:delete(?TAB, Key) || {{binding, _, Q, _} = Key, _V}
                                             <- ets:tab2list(?TAB), Q =:= Name],
            {reply, ok, St}
    end;
handle_call({bind, Exchange, Queue, RK, Args}, _From, St) ->
    case {ets:member(?TAB, {queue, Queue}), ets:member(?TAB, {exchange, Exchange})} of
        {true, true} ->
            [{_, #{type := Type}}] = ets:lookup(?TAB, {exchange, Exchange}),
            case validate_binding_args(Type, Args) of
                ok ->
                    Key = {binding, Exchange, Queue, RK},
                    Bindings = case ets:lookup(?TAB, Key) of
                                   [{_, Existing}] -> Existing;
                                   [] -> []
                               end,
                    true = ets:insert(?TAB, {Key, [Args | lists:delete(Args, Bindings)]}),
                    {reply, ok, St};
                {error, _} = Error ->
                    {reply, Error, St}
            end;
        {false, _} ->
            {reply, {error, no_queue}, St};
        _ ->
            {reply, {error, no_exchange}, St}
    end;
handle_call({unbind, Exchange, Queue, RK, Args}, _From, St) ->
    Key = {binding, Exchange, Queue, RK},
    case ets:lookup(?TAB, Key) of
        [{_, Bindings}] ->
            Remaining = lists:delete(Args, Bindings),
            case Remaining of
                [] -> ets:delete(?TAB, Key);
                _ -> true = ets:insert(?TAB, {Key, Remaining})
            end;
        [] -> ok
    end,
    {reply, ok, St};
handle_call({queues_for, <<>>, RK, _Headers}, _From, St) ->
    {reply, case ets:member(?TAB, {queue, RK}) of true -> [RK]; false -> [] end, St};
handle_call({queues_for, Exchange, RoutingKey, Headers}, _From, St) ->
    case ets:lookup(?TAB, {exchange, Exchange}) of
        [] ->
            {reply, [], St};
        [{_, #{type := Type}}] ->
            Queues = [Q || {{binding, E, Q, Key}, Bindings} <- ets:tab2list(?TAB),
                           E =:= Exchange,
                           binding_matches(Type, Bindings, Key, RoutingKey, Headers)],
            {reply, lists:usort(Queues), St}
    end;
handle_call({exchange_type, Name}, _From, St) ->
    Reply = case ets:lookup(?TAB, {exchange, Name}) of
                [{_, #{type := T}}] -> {ok, T};
                [] -> {error, no_exchange}
            end,
    {reply, Reply, St};
handle_call({queue_exists, Name}, _From, St) ->
    {reply, ets:member(?TAB, {queue, Name}), St};
handle_call({queue_tenant, Name}, _From, St) ->
    Reply = case ets:lookup(?TAB, {queue, Name}) of
                [{_, #{tenant_id := Tenant}}] -> {ok, Tenant};
                [] -> {error, not_found}
            end,
    {reply, Reply, St};
handle_call(queue_names, _From, St) ->
    {reply, [N || {{queue, N}, _} <- ets:tab2list(?TAB)], St};
handle_call(_Req, _From, St) ->
    {reply, {error, unsupported}, St}.

handle_cast(_Msg, St) -> {noreply, St}.
handle_info(_Msg, St) -> {noreply, St}.
terminate(_Reason, _St) -> ok.
code_change(_OldVsn, St, _Extra) -> {ok, St}.

%%%_* Helpers --------------------------------------------------------------

normalize_type(<<>>) -> direct;
normalize_type(<<"direct">>) -> direct;
normalize_type(<<"fanout">>) -> fanout;
normalize_type(<<"topic">>) -> topic;
normalize_type(<<"headers">>) -> headers;
normalize_type(_) -> direct.

generated_name() ->
    <<"amq.gen-", (base64:encode(crypto:strong_rand_bytes(9)))/binary>>.

validate_binding_args(headers, Args) when is_map(Args) ->
    case maps:get(<<"x-match">>, Args, <<"all">>) of
        <<"all">> -> ok;
        <<"any">> -> ok;
        Other -> {error, {invalid_x_match, Other}}
    end;
validate_binding_args(_Type, _Args) ->
    ok.

binding_matches(headers, [Binding | Rest], _Key, _RoutingKey, Headers) ->
    headers_match(Binding, Headers) orelse binding_matches(headers, Rest, _Key, _RoutingKey, Headers);
binding_matches(headers, [], _Key, _RoutingKey, _Headers) ->
    false;
binding_matches(Type, _Bindings, Key, RoutingKey, _Headers) ->
    key_matches(Type, Key, RoutingKey).

headers_match(Binding, Headers) ->
    Match = maps:get(<<"x-match">>, Binding, <<"all">>),
    Predicate = case Match of
                    <<"all">> -> fun matches_all/2;
                    <<"any">> -> fun matches_any/2
                end,
    Predicate(maps:remove(<<"x-match">>, Binding), Headers).

matches_all(Binding, Headers) ->
    lists:all(fun({Key, Value}) -> header_matches(Key, Value, Headers) end,
              maps:to_list(Binding)).

matches_any(Binding, Headers) ->
    lists:any(fun({Key, Value}) -> header_matches(Key, Value, Headers) end,
              maps:to_list(Binding)).

header_matches(Key, Value, Headers) ->
    case maps:find(Key, Headers) of
        {ok, Value} -> true;
        _ -> false
    end.

key_matches(direct, Binding, Routing) ->
    Binding =:= Routing;
key_matches(fanout, _Binding, _Routing) ->
    true;
%% AMQP topic matching: `*' is exactly one word, `#' is zero or more words.
key_matches(topic, Binding, Routing) ->
    topic_match(words(Binding), words(Routing)).

words(Bin) -> binary:split(Bin, <<".">>, [global]).

topic_match([], []) -> true;
topic_match([<<"#">>], _Rest) -> true;
topic_match([<<"#">> | B], R) -> topic_match(B, R) orelse (R =/= [] andalso topic_match([<<"#">> | B], tl(R)));
topic_match([<<"*">> | B], [_ | R]) -> topic_match(B, R);
topic_match([W | B], [W | R]) -> topic_match(B, R);
topic_match(_, _) -> false.
